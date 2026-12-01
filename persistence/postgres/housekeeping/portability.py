"""Logical export and import of sessions on Postgres: the ``SessionMaintenance`` verbs over whole session rows and their messages.

An export reads on one ``REPEATABLE READ`` snapshot, so a lineage or a whole-profile export is one generation. An import is
one transaction under the advisory locks of every id it names: a duplicate id is skipped, a deleted (retired) id refuses the
whole payload, and a second contender for the same id waits for the first and then skips it. The message rows are written by
the conversation store's own row writer, so counters and display order obey the same rules as ordinary transcript writes.
"""

from __future__ import annotations

import dataclasses
import json
import time
from typing import Any, Mapping, Optional, Sequence

import psycopg

from hermes_cli.timefmt import coerce_epoch
from persistence import Conflict, SessionId
from persistence.conversation.messages import NewMessage
from persistence.housekeeping.maintenance import (
    IMPORT_MAX_SESSIONS, ForeignImportResult, ForeignOrigin, ForeignTurn, ImportResult, SessionExport, SessionExportRow,
    SessionLineageExport,
)
from session_rules.session_ids import new_session_id
from utils import safe_json_loads

from .._backend import PostgresStore
from .._errors import translated
from ..conversation import _message_rows as message_rows
from ..conversation import _retirement
from ..conversation._common import GET_SQL, ids_of, lock_ids, one, rows, store_prompt
from ..conversation._message_snapshot import reader, snapshot
from ..conversation.lineage_walks import _lineage
from ._import_validation import (
    IMPORT_FLAG_COLS, IMPORT_FLOAT_COLS, IMPORT_INT_COLS, IMPORT_MESSAGE_JSON_FIELDS, IMPORT_PASSTHROUGH_COLS, coerce_or,
    import_float_or_finite, import_int_or_bounded, validate_import_payload,
)
from ._prune_filters import LAST_ACTIVE_SQL

__all__ = ["Portability"]

_EXPORT_COLUMNS = tuple(field.name for field in dataclasses.fields(SessionExportRow)[:-3])
_EXPORT_ALL_LIMIT = 100000
_SESSION_INSERT_SQL = """INSERT INTO sessions (
        id, source, user_id, model, model_config, system_prompt_hash, started_at, ended_at, end_reason, message_count,
        tool_call_count, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, reasoning_tokens, cwd, git_branch,
        git_repo_root, billing_provider, billing_base_url, billing_mode, estimated_cost_usd, actual_cost_usd, cost_status,
        cost_source, pricing_version, title, api_call_count, archived, auto_archived, pinned, hidden)
    VALUES (
        %(id)s, %(source)s, %(user_id)s, %(model)s, %(model_config)s, %(system_prompt_hash)s, %(started_at)s, %(ended_at)s,
        %(end_reason)s, 0, 0, %(input_tokens)s, %(output_tokens)s, %(cache_read_tokens)s, %(cache_write_tokens)s,
        %(reasoning_tokens)s, %(cwd)s, %(git_branch)s, %(git_repo_root)s, %(billing_provider)s, %(billing_base_url)s,
        %(billing_mode)s, %(estimated_cost_usd)s, %(actual_cost_usd)s, %(cost_status)s, %(cost_source)s, %(pricing_version)s,
        %(title)s, %(api_call_count)s, %(archived)s, %(auto_archived)s, %(pinned)s, %(hidden)s)"""
_BY_RECENCY_SQL = (
    "SELECT s.*, COALESCE(sp.prompt, s.system_prompt) AS _system_prompt_resolved, {last_active} AS last_active "
    "FROM sessions s LEFT JOIN system_prompts sp ON sp.hash = s.system_prompt_hash {where}"
    "ORDER BY last_active DESC NULLS LAST, s.started_at DESC, s.id DESC LIMIT %s")


def _message_clause(include_inactive: bool, include_compacted: bool) -> str:
    """Audit: every row; display: live plus compaction-archived (never Undo/Rewind rows); default: live."""
    return "" if include_inactive else (" AND (active = 1 OR compacted = 1)" if include_compacted else " AND active = 1")


def _marker(config_text: Any, key: str) -> Optional[str]:
    """A ``model_config`` fork marker lifted out as the export row carries it (stripped, absent unless a non-empty string)."""
    try:
        config = json.loads(config_text) if isinstance(config_text, str) and config_text else None
    except ValueError:
        return None
    value = config.get(key) if isinstance(config, dict) else None
    return value.strip() if isinstance(value, str) and value.strip() else None


def _export_row(data: Mapping[str, Any], *, resolve_tools: bool) -> SessionExportRow:
    cells = {column: data[column] for column in _EXPORT_COLUMNS}
    cells["system_prompt"] = data["_system_prompt_resolved"]
    if resolve_tools:
        cells["tool_names"] = data["_tool_names_resolved"]
    return SessionExportRow(**cells, last_active=data.get("last_active"), reset_from=_marker(data["model_config"], "_reset_from"),
                            branched_from=_marker(data["model_config"], "_branched_from"))


def _attach_parents(conn: psycopg.Connection, parent_updates: list[tuple[str, str]]) -> int:
    """Re-attach imported children whose parent exists (in the store or the same payload) without creating a cycle; returns
    the detached count. Only the closing edge of a cycle is dropped, so later entries can still attach to the now-root session."""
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


def _write_session(conn: psycopg.Connection, raw: dict[str, Any], messages: list[dict[str, Any]], session_id: str) -> None:
    """Insert one normalized session and its messages; the counters count the live rows."""
    started_at = coerce_epoch(raw.get("started_at"), session_id=session_id, field="started_at")
    params = {
        "id": session_id, "source": str(raw.get("source") or "import"), "system_prompt_hash": store_prompt(conn, raw.get("system_prompt")),
        "started_at": time.time() if started_at is None else started_at,
        **{col: 1 if coerce_or(raw.get(col), int, 0) else 0 for col in IMPORT_FLAG_COLS},
        **{col: raw.get(col) for col in IMPORT_PASSTHROUGH_COLS},
        **{col: import_float_or_finite(raw.get(col)) for col in IMPORT_FLOAT_COLS},
        **{col: import_int_or_bounded(raw.get(col), 0) for col in IMPORT_INT_COLS},
    }
    params["auto_archived"] &= params["archived"]  # only the sweep sets it, and only on rows it archives
    conn.execute(_SESSION_INSERT_SQL, params)

    def decoded(value: Any) -> Any:
        return safe_json_loads(value, default=value) if isinstance(value, str) else value
    inserted = message_rows.insert_rows(
        conn, session_id, [NewMessage.from_live({**msg, **{key: decoded(msg.get(key)) for key in IMPORT_MESSAGE_JSON_FIELDS}}) for msg in messages])
    # A row exported archived (``include_inactive``) must stay archived: inserted live, compacted or rewound turns would
    # re-enter model context. A hand-edited "0" archives and a missing, null or unparsable flag imports live.
    archived = [(row.id, 1 if coerce_or(msg.get("compacted"), int, 0) else 0)
                for row, msg in zip(inserted, messages) if not coerce_or(msg.get("active"), int, 1)]
    for row_id, compacted in archived:
        conn.execute("UPDATE messages SET active = 0, compacted = %s WHERE id = %s", (compacted, row_id))
    if archived:
        message_rows.sync_display(conn, session_id)
    message_rows.recount(conn, session_id)


def _find_foreign(conn: psycopg.Connection, origin: Mapping[str, Any]) -> Optional[str]:
    # A tool that is not text (a caller's mistake) names no stored source, and no stored ``imported_from.tool`` equals it.
    for session_id, origin_json in conn.execute("SELECT id, origin_json FROM sessions WHERE source = %s AND origin_json IS NOT NULL",
                                                (str(origin["tool"]),)).fetchall():
        imported = (safe_json_loads(origin_json, default={}) or {}).get("imported_from", {})
        if imported.get("tool") != origin["tool"]:
            continue
        foreign_id = origin.get("foreign_session_id")
        if (foreign_id and foreign_id == imported.get("foreign_session_id")) or (not foreign_id and imported.get("path") == origin["path"]):
            return session_id
    return None


class Portability:
    """Export, import and foreign-import verbs of the bound profile."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # ── export ──

    @staticmethod
    def _export(conn: psycopg.Connection, session_id: str, include_compacted: bool, include_inactive: bool) -> Optional[SessionExport]:
        data = one(conn, GET_SQL + " WHERE s.id = %s", (session_id,))
        if data is None:
            return None
        found = message_rows.load(conn, [session_id], _message_clause(include_inactive, include_compacted))
        return SessionExport(session=_export_row(data, resolve_tools=True), messages=tuple(row.as_transcript_row(sid) for sid, row in found))

    def export_session(self, session_id: SessionId, include_compacted: bool = False, include_inactive: bool = False) -> Optional[SessionExport]:
        with translated(), snapshot(self._store), reader(self._store) as conn:
            return self._export(conn, session_id, include_compacted, include_inactive)

    def export_session_lineage(self, session_id: SessionId, include_compacted: bool = False,
                               include_inactive: bool = False) -> Optional[SessionLineageExport]:
        with translated(), snapshot(self._store), reader(self._store) as conn:
            segments = tuple(seg for sid in _lineage(conn, session_id) if (seg := self._export(conn, sid, include_compacted, include_inactive)))
        if not segments:
            return None
        messages = tuple(msg for seg in segments for msg in seg.messages)
        return SessionLineageExport(segments=segments, lineage_session_ids=tuple(seg.session.id for seg in segments),
                                    message_count=len(messages), messages=messages)

    def export_all(self, source: Optional[str] = None, include_compacted: bool = False,
                   include_inactive: bool = False) -> tuple[SessionExport, ...]:
        where, params = ("WHERE s.source = %s ", [source]) if source else ("", [])
        with translated(), snapshot(self._store), reader(self._store) as conn:
            sessions = rows(conn, _BY_RECENCY_SQL.format(last_active=LAST_ACTIVE_SQL, where=where), [*params, _EXPORT_ALL_LIMIT])
            by_session: dict[str, list] = {session["id"]: [] for session in sessions}
            for sid, row in message_rows.load(conn, list(by_session), _message_clause(include_inactive, include_compacted)):
                by_session[sid].append(row.as_transcript_row(sid))
        return tuple(SessionExport(session=_export_row(session, resolve_tools=False), messages=tuple(by_session[session["id"]])) for session in sessions)

    # ── import ──

    def import_sessions(self, sessions: Sequence[Mapping[str, Any]]) -> ImportResult:
        if not isinstance(sessions, (list, tuple)):
            raise ValueError("sessions must be a list")
        if len(sessions) > IMPORT_MAX_SESSIONS:
            raise ValueError(f"sessions must contain at most {IMPORT_MAX_SESSIONS} entries")
        normalized, errors = validate_import_payload(list(sessions))
        if errors:
            return ImportResult(ok=False, imported=0, skipped=0, detached=0, errors=tuple(errors))
        ids = [str(item["session"].get("id") or "").strip() for item in normalized]
        with translated(), self._store.connection() as conn:
            lock_ids(conn, ids)
            # A user-deleted id stays fenced for good: its row restored beside the fence would list fine and refuse every
            # turn, so the import is refused by name and writes nothing.
            if deleted := [sid for sid in ids if _retirement.is_retired(conn, sid)]:
                return ImportResult(ok=False, imported=0, skipped=0, detached=0,
                                    errors=tuple(f"session {sid} was deleted here; a deleted session is not restored" for sid in deleted))
            imported: list[str] = []
            skipped: list[str] = []
            parent_updates: list[tuple[str, str]] = []
            for item, session_id in zip(normalized, ids):
                if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,)).fetchone():
                    skipped.append(session_id)
                    continue
                _write_session(conn, item["session"], item["messages"], session_id)
                if parent_id := str(item["session"].get("parent_session_id") or "").strip():
                    parent_updates.append((session_id, parent_id))
                imported.append(session_id)
            detached = _attach_parents(conn, parent_updates)
        return ImportResult(ok=True, imported=len(imported), skipped=len(skipped), detached=detached,
                            imported_ids=ids_of(imported), skipped_ids=ids_of(skipped))

    def find_foreign_import(self, origin: ForeignOrigin) -> Optional[SessionId]:
        with translated(), self._store.connection() as conn:
            found = _find_foreign(conn, origin.as_dict())
        return None if found is None else SessionId(found)

    def import_foreign_history(self, origin: ForeignOrigin, messages: Sequence[ForeignTurn], *, title: str,
                               cwd: Optional[str], profile: str) -> ForeignImportResult:
        """Adopt or mint a foreign snapshot in one transaction, with its provenance. The advisory locks of the origin's
        identities serialize duplicate clicks across connections and processes."""
        origin_dict = origin.as_dict()
        session_id = new_session_id(hex_len=12)
        normalized, errors = validate_import_payload([{
            "id": session_id, "source": origin_dict["tool"], "title": title, "cwd": cwd,
            "messages": [{"role": turn.role, "content": turn.content} for turn in messages]}])
        if errors:
            raise ValueError(errors[0]["error"])
        identities = [f"foreign-import:{origin.tool}:{key}:{value}" for key, value in (("path", origin.path), ("id", origin.foreign_session_id)) if value]
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [*identities, session_id])
            if existing := _find_foreign(conn, origin_dict):
                return ForeignImportResult(session_id=SessionId(existing), already_imported=True)
            if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,)).fetchone():
                raise Conflict("session", session_id)  # the minted id is the primary key: a taken one writes nothing
            item = normalized[0]
            # Titles are globally unique within a profile: keep a readable title while giving unrelated conversations with
            # the same text room.
            if conn.execute("SELECT 1 FROM sessions WHERE title = %s", (title,)).fetchone():
                item["session"]["title"] = f"{title} ({session_id[-12:]})"
            _write_session(conn, item["session"], item["messages"], session_id)
            conn.execute("UPDATE sessions SET origin_json = %s, profile_name = %s WHERE id = %s",
                         (json.dumps({"imported_from": origin_dict}), profile, session_id))
        return ForeignImportResult(session_id=SessionId(session_id), already_imported=False)
