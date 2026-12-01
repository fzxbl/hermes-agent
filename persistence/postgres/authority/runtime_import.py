"""The ``import`` command of the receipted mutation: the payload's sessions and messages written inside the receipt's transaction.

The payload is validated whole before anything is written (``session_rules.imports``). A session whose id already exists is skipped; a
deleted (retired) id refuses the whole import by name. A parent outside the payload is linked only when its history-control binding
names the child's owner, and a link that would close a cycle is dropped.
"""

from __future__ import annotations

import time
from typing import Any, Mapping, Optional

import psycopg

from hermes_cli.timefmt import coerce_epoch
from persistence import RowVisibility
from persistence.authority.vocabulary import OwnerRule
from persistence.conversation.messages import NewMessage
from persistence.core.errors import AuthorityRefusal
from persistence.housekeeping.maintenance import IMPORT_MAX_SESSIONS
from session_rules.imports import IMPORT_FLOAT_FIELDS, IMPORT_INT_FIELDS, IMPORT_MESSAGE_JSON_FIELDS, validate_import_payload
from session_rules.legacy_local import bindings_agree
from utils import safe_json_loads

from ..conversation import _message_rows as message_rows
from ..conversation._common import lock_ids, store_prompt
from ..conversation._retirement import is_retired
from . import runtime_local as local

__all__ = ["import_sessions"]

Handled = tuple[set[str], dict[str, Any]]

# Columns copied verbatim from the payload; typed columns are converted below.
_PASSTHROUGH = ("user_id", "model", "model_config", "end_reason", "cwd", "git_branch", "git_repo_root", "billing_provider", "billing_base_url",
                "billing_mode", "cost_status", "cost_source", "pricing_version", "title")
# Flags a restore must keep: pinned, hidden and auto_archived drive the prune, listings and resume-unarchive.
_FLAGS = ("archived", "auto_archived", "pinned", "hidden")
_COLUMNS = ("id", "source", "system_prompt_hash", "started_at", *_FLAGS, *_PASSTHROUGH, *IMPORT_FLOAT_FIELDS, *IMPORT_INT_FIELDS)
_INSERT_SQL = f"INSERT INTO sessions ({', '.join(_COLUMNS)}) VALUES ({', '.join(['%s'] * len(_COLUMNS))})"


def _coerce(value: Any, cast: Any, default: Any) -> Any:
    try:
        return cast(value) if value is not None else default
    except (TypeError, ValueError, OverflowError):
        return default


def _finite_float(value: Any) -> Optional[float]:
    number = _coerce(value, float, None)
    return number if number is not None and number == number and number not in (float("inf"), float("-inf")) else None


def _json_value(value: Any) -> Any:
    return safe_json_loads(value, default=value) if isinstance(value, str) else value


def _insert_session(conn: psycopg.Connection, raw: Mapping[str, Any], messages: list[dict[str, Any]], sid: str) -> None:
    """One normalized session and its messages; the counters count live rows only."""
    started = coerce_epoch(raw.get("started_at"), session_id=sid, field="started_at")
    flags = {name: 1 if _coerce(raw.get(name), int, 0) else 0 for name in _FLAGS}
    flags["auto_archived"] &= flags["archived"]  # only the sweep sets it, and only on rows it archives
    values = {"id": sid, "source": str(raw.get("source") or "import"), "system_prompt_hash": store_prompt(conn, raw.get("system_prompt")),
              "started_at": time.time() if started is None else started, **flags, **{name: raw.get(name) for name in _PASSTHROUGH},
              **{name: _finite_float(raw.get(name)) for name in IMPORT_FLOAT_FIELDS},
              **{name: _coerce(raw.get(name), int, 0) for name in IMPORT_INT_FIELDS}}
    conn.execute(_INSERT_SQL, [values[name] for name in _COLUMNS])
    decoded = [{**message, **{key: _json_value(message.get(key)) for key in IMPORT_MESSAGE_JSON_FIELDS}} for message in messages]
    # A row exported archived must stay archived: inserted live, compacted or rewound turns would re-enter model context. Flags are coerced
    # like the int session columns, so a hand-edited "0" archives and a missing, null or unparsable flag imports live.
    inserted = message_rows.insert_rows(conn, sid, [NewMessage.from_live(message) for message in decoded])
    archived = [row for row, message in zip(inserted, decoded) if not _coerce(message.get("active"), int, 1)]
    for row, message in ((r, m) for r, m in zip(inserted, decoded) if r in archived):
        row.visibility = RowVisibility.COMPACTION_ARCHIVED if _coerce(message.get("compacted"), int, 0) else RowVisibility.REWOUND
    if archived:
        message_rows.set_visibility(conn, archived)
        message_rows.sync_display(conn, sid)
        message_rows.recount(conn, sid)


def _attach_parents(conn: psycopg.Connection, parent_updates: list[tuple[str, str]]) -> int:
    """Re-attach imported children whose parent exists (in the store or the same payload) without creating a cycle; returns the detached
    count. Only the closing edge of a cycle is dropped, so later entries can still attach to the now-root session."""
    parent_by_child = dict(parent_updates)

    def closes_cycle(session_id: str, parent_id: str) -> bool:
        seen, current = {session_id}, parent_id
        while current:
            if current in seen:
                return True
            seen.add(current)
            if current in parent_by_child:
                current = parent_by_child[current]
                continue
            row = conn.execute("SELECT parent_session_id FROM sessions WHERE id = %s", (current,)).fetchone()
            if row is None:
                return False
            current = row[0]
        return False

    detached = 0
    for session_id, parent_id in parent_updates:
        if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (parent_id,)).fetchone() and not closes_cycle(session_id, parent_id):
            conn.execute("UPDATE sessions SET parent_session_id = %s WHERE id = %s", (parent_id, session_id))
        else:
            parent_by_child.pop(session_id, None)
            detached += 1
    return detached


def import_sessions(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], owner: Optional[OwnerRule]) -> Handled:
    rows = payload["sessions"]
    if len(rows) > IMPORT_MAX_SESSIONS:
        raise AuthorityRefusal("invalid_params")
    normalized, errors = validate_import_payload(rows)
    if errors or not normalized or session_id != normalized[0]["session"]["id"]:
        raise AuthorityRefusal("invalid_params")
    lock_ids(conn, [item["session"]["id"] for item in normalized])
    imported: list[str] = []
    skipped: list[str] = []
    parents: list[tuple[str, str]] = []
    for item in normalized:
        raw, sid = item["session"], item["session"]["id"]
        if is_retired(conn, sid):
            # Refused by name at import time: a row restored beside the fence would refuse every turn.
            raise AuthorityRefusal("admission_conflict", field="sessions", detail=f"session {sid} was deleted here; a deleted session is not restored")
        if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (sid,)).fetchone():
            skipped.append(sid)
            continue
        _insert_session(conn, raw, item["messages"], sid)
        if raw.get("parent_session_id"):
            parents.append((sid, raw["parent_session_id"]))
        imported.append(sid)
    # A parent outside this payload is kept only when it is history this importer already controls: its import binding names the child's
    # owner (written by the history-control write in this transaction). Linking under any other row would graft the import onto a foreign
    # chain, which a later chain-aware delete of the import would then remove. Rows imported now count, not payload ids.
    fresh = set(imported)
    foreign = [(sid, parent) for sid, parent in parents if parent not in fresh and (
        local.history_binding(conn, parent) is None
        or not bindings_agree(local.history_binding(conn, parent), local.history_binding(conn, sid), owner))]
    detached = _attach_parents(conn, [link for link in parents if link not in foreign]) + len(foreign)
    return set(imported), {"ok": True, "imported": len(imported), "skipped": len(skipped), "imported_ids": imported, "skipped_ids": skipped,
                           "detached": detached, "errors": []}
