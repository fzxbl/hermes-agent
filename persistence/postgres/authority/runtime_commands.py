"""The command handlers ``mutate`` runs inside its write.

Each handler takes the transaction's connection and returns ``(affected ids, projection)``: the ids whose revision the commit
advances and the fields the receipt adds. Limits of this backend: ``reset``, ``branch``, ``compress`` and ``import`` run their
fences (the local receipt, its lineage, the idle and advanceable guards, the prepared snapshot) and then refuse
``CapabilityUnsupported``: their publication builds gateway routing entries, compression bodies and import projections that
this backend does not serve yet.
"""

from __future__ import annotations

import json
import time
from typing import Any, Callable, Mapping, Optional

import psycopg

from persistence import RowVisibility
from persistence.authority.runtime import COMPACTED_TARGET_DETAIL, MutationCommand, PreparedMutation
from persistence.authority.vocabulary import OwnerRule
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal, CapabilityUnsupported
from persistence.core.identity import MessageId
from persistence.conversation.messages import RewindTargetUnavailable
from persistence.conversation.sessions import TitleSource, sanitize_title
from session_rules import turns
from session_rules.turns import typed_prompt_content

from .._backend import PostgresStore
from ..conversation import _message_rows as message_rows
from ..conversation._common import CHAIN_CAP, LINEAGE_CTE, compression_tip, lock_ids, one, touch_prompts
from ..conversation._message_display import _replay_dict
from ..conversation._retirement import VIEWER_CLOSE_PREFIX, local_conversation_ids, retire_sessions
from ..conversation.messages_turns import MessageTurns
from ..conversation.sessions import _BUMP_GENERATION_SQL
from ..conversation.sessions_delete import _remove_rows
from ..conversation.sessions_titles_config import TitlesConfig, _retire_bot_chat, _set_lineage
from . import runtime_guards as guards
from . import runtime_local as local
from .runtime_picks import DEFERRED_PICK_PREFIX

__all__ = ["apply_command"]

Handled = tuple[set[str], dict[str, Any]]
_META = "SELECT value FROM state_meta WHERE key = %s"


def _metadata(store: PostgresStore, conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any]) -> Handled:
    titles = TitlesConfig(store)
    affected: set[str] = set()
    result: dict[str, Any] = {}
    for key, value in payload.items():
        if key == "title":
            # The listing shows a compressed conversation under its live tip's title, so the rename lands there; every segment
            # can rename that tip, so a committed write advances the whole lineage's revision.
            tip = compression_tip(conn, session_id)
            written = titles.write_title_in(conn, tip, value, TitleSource.USER.value)
            affected.update(written)
            if written:
                lineage = [row[0] for row in conn.execute(LINEAGE_CTE + "SELECT id FROM lineage", (session_id, session_id)).fetchall()]
                affected.update(lineage)
                if not sanitize_title(value):
                    # An untitled tip lists under an ancestor's title, so a clear clears the lineage, each row through the same rules.
                    for sid in lineage:
                        affected.update(titles.write_title_in(conn, sid, value, TitleSource.USER.value))
            result[key] = conn.execute("SELECT title FROM sessions WHERE id = %s", (tip,)).fetchone()[0]
            continue
        column = "last_read_at" if key == "unread" else key
        stored = (0.0 if value else time.time()) if key == "unread" else int(value)
        affected.update(_set_lineage(conn, column, session_id, stored, ", auto_archived = 0" if key == "archived" else ""))
        if key == "archived" and value:
            _retire_bot_chat(conn, session_id)
        result[key] = value
    return affected, result


def _delete(conn: psycopg.Connection, session_id: str, media_root: Optional[str], owner: Optional[OwnerRule]) -> Handled:
    """Retire and remove the delete walk's rows; the retired admissions' hosted documents are those under ``media_root``."""
    targets = guards.delete_targets(conn, session_id, owner)
    lock_ids(conn, targets)
    guards.require_idle(conn, targets)
    retire_sessions(conn, targets, media_root=media_root)  # type: ignore[arg-type]  # None means no hosted-document root
    for sid in targets:
        peer = conn.execute("SELECT source, session_key FROM sessions WHERE id = %s", (sid,)).fetchone()
        source, session_key = (str(value or "").strip() for value in peer) if peer else ("", "")
        if source and session_key:
            conn.execute(_BUMP_GENERATION_SQL, (source, session_key))
        conn.execute("DELETE FROM state_meta WHERE key = %s", (VIEWER_CLOSE_PREFIX + sid,))
    conn.execute("UPDATE sessions SET runtime_revision = runtime_revision + 1 WHERE parent_session_id = ANY(%s) AND NOT (id = ANY(%s))",
                 (targets, targets))
    _remove_rows(conn, targets)
    touch_prompts(conn)
    return set(), {"deleted_ids": targets}


def _summarized_by_compaction(conn: psycopg.Connection, physical: str, message_id: int) -> bool:
    """Whether ``message_id`` is a user row compaction summarized: archived on the physical target, or active or archived on another
    session of its compression lineage."""
    row = one(conn, "SELECT session_id, role, active, compacted FROM messages WHERE id = %s", (message_id,))
    if row is None or row["role"] != "user":
        return False
    if row["session_id"] == physical:
        return row["active"] == 0 and row["compacted"] == 1
    if not (row["active"] == 1 or row["compacted"] == 1):
        return False
    lineage = conn.execute(LINEAGE_CTE + "SELECT 1 FROM lineage WHERE id = %s", (physical, physical, row["session_id"])).fetchone()
    return lineage is not None


def _rewind(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any]) -> Handled:
    physical = local.physical_target(conn, session_id)
    guards.require_idle(conn, list(dict.fromkeys([session_id, physical])))
    target_id = payload["target_message_id"]
    lock_ids(conn, [physical])
    row = message_rows.load_row(conn, physical, target_id)
    if row is None or row.visibility is not RowVisibility.ACTIVE or row.message.role != "user":
        if _summarized_by_compaction(conn, physical, target_id):
            raise AuthorityRefusal("invalid_params", field="target_message_id", detail=COMPACTED_TARGET_DETAIL)
        raise AuthorityRefusal("invalid_params", field="target_message_id", detail="target user message is no longer in session history")
    message = row.message
    handoff, live = turns.split_user_originated_turn({"role": message.role, "content": message.content, "display_kind": message.display_kind,
                                                      "display_metadata": message.display_metadata, "_compressed_summary": message.compressed_summary})
    carrier = live if handoff is not None else None
    preserve = carrier is not None or payload.get("preserve_compaction_handoff", False)
    if preserve and handoff is None:
        raise RewindTargetUnavailable("preserve_compaction_handoff requires an active composite carrier")
    target = _replay_dict(row, include_row_ids=True, include_summary_markers=True, stamp_snapshot=False)
    active = tuple(MessageId(r.id) for r in message_rows.load_session(conn, physical) if r.visibility is RowVisibility.ACTIVE)
    rewound, scaffold, _target = MessageTurns._rewind_rows(conn, physical, target_id, active, preserve_handoff=preserve)
    if carrier is not None:
        target["content"] = carrier.get("content")
    target["content"] = typed_prompt_content(target.get("content"), target)
    conn.execute("UPDATE sessions SET runtime_generation = runtime_generation + 1 WHERE id = %s", (session_id,))
    head = max((r.id for r in message_rows.load_session(conn, physical) if r.visibility is RowVisibility.ACTIVE), default=None)
    return {session_id, physical}, {"rewound_count": rewound, "target_message": target, "new_head_id": head,
                                    "replacement_message_id": scaffold.id if scaffold is not None else None}


def _commit_policy(conn: psycopg.Connection, session_id: str, prepared: Optional[PreparedMutation]) -> tuple[Any, int]:
    """Validate the prepared snapshot, store the prepared policy on the local receipt and advance the execution generation."""
    snapshot = guards.validate_prepared(conn, session_id, prepared)
    saved = {**snapshot.receipt, "policy": json.loads(canonical_json(dict(prepared.values["policy"])))}
    conn.execute("UPDATE state_meta SET value = %s WHERE key = %s", (canonical_json(saved), local.POLICY_PREFIX + session_id))
    generation = conn.execute("UPDATE sessions SET runtime_generation = runtime_generation + 1 WHERE id = %s RETURNING runtime_generation",
                              (session_id,)).fetchone()[0]
    return snapshot, int(generation)


def _model(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    """The target row takes the chosen model and provider; a deferred pick keeps only its reasoning level, dropped when the payload sets one."""
    snapshot, generation = _commit_policy(conn, session_id, prepared)
    chosen = prepared.values["policy"]
    model, config = chosen["model"], json.loads(chosen["config_json"])["model"]
    row = conn.execute("SELECT model_config FROM sessions WHERE id = %s", (snapshot.target,)).fetchone()
    model_config = {**json.loads(row[0] or "{}"), "provider": config["provider"]}
    conn.execute("UPDATE sessions SET model = %s, model_config = %s WHERE id = %s", (model, canonical_json(model_config), snapshot.target))
    key = DEFERRED_PICK_PREFIX + session_id
    slot = conn.execute(_META, (key,)).fetchone()
    level = json.loads(slot[0]).get("reasoning") if slot is not None and "reasoning" not in payload else None
    if level is None:
        conn.execute("DELETE FROM state_meta WHERE key = %s", (key,))
    else:
        conn.execute("UPDATE state_meta SET value = %s WHERE key = %s", (canonical_json({"reasoning": level}), key))
    return {session_id, snapshot.target}, {"model": model, "provider": config["provider"], "execution_generation": generation,
                                           **({"effort": payload["reasoning"]} if "reasoning" in payload else {})}


def _reasoning(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    snapshot, generation = _commit_policy(conn, session_id, prepared)
    key = DEFERRED_PICK_PREFIX + session_id
    slot = conn.execute(_META, (key,)).fetchone()
    if slot is not None:
        pick = json.loads(slot[0])
        pick.pop("reasoning", None)
        pick.get("payload", {}).pop("reasoning", None)
        if "application_id" in pick:
            conn.execute("UPDATE state_meta SET value = %s WHERE key = %s", (canonical_json(pick), key))
        else:
            conn.execute("DELETE FROM state_meta WHERE key = %s", (key,))
    return {session_id, snapshot.target}, {"effort": payload["effort"], "execution_generation": generation}


def _workspace(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    """Every row of the local conversation and the target take the cwd and git metadata, which a move replaces, never merges."""
    snapshot, generation = _commit_policy(conn, session_id, prepared)
    cwd, git = prepared.values["policy"]["cwd"], prepared.values["git"]
    ids = list(dict.fromkeys([*local_conversation_ids(conn, session_id), snapshot.target]))
    conn.execute("UPDATE sessions SET cwd = %s, git_branch = %s, git_repo_root = %s, "
                 "git_metadata_generation = COALESCE(git_metadata_generation, 0) + 1 WHERE id = ANY(%s)",
                 (cwd, git["branch"] or None, git["root"] or None, ids))
    return {session_id, snapshot.target}, {"cwd": cwd, "branch": git["branch"] or None, "git_repo_root": git["root"] or None,
                                           "execution_generation": generation}


def _editor_mcp(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    snapshot, generation = _commit_policy(conn, session_id, prepared)
    return {session_id, snapshot.target}, {"tools_changed": prepared.values["tools_changed"], "mcp_servers": prepared.values["mcp_servers"],
                                           "execution_generation": generation}


def _edit_policy(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    snapshot, generation = _commit_policy(conn, session_id, prepared)
    return {session_id, snapshot.target}, {"edit_approval_policy": payload["policy"], "execution_generation": generation}


def _receipt_target(conn: psycopg.Connection, session_id: str) -> tuple[dict[str, Any], str]:
    saved = local.receipt(conn, session_id)
    if saved is None:
        raise AuthorityRefusal("runtime_coordination_required")
    return saved, local.validate_lineage(conn, saved)


def _reset(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    """The reset fences; the publication is a limit of this backend."""
    _saved, target = _receipt_target(conn, session_id)
    guards.require_target_advanceable(conn, list(dict.fromkeys([session_id, target])))
    raise CapabilityUnsupported("mutation.reset")


def _branch(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    """The branch fences; the publication is a limit of this backend."""
    saved, target = _receipt_target(conn, session_id)
    guards.require_idle(conn, list(dict.fromkeys([session_id, target])))
    parent_policy = saved["policy"]
    if prepared is None:
        if parent_policy.get("editor_mcp_json"):
            raise AuthorityRefusal("runtime_coordination_required")
    elif parent_policy.get("editor_mcp_json") != prepared.values["parent_editor_mcp_json"]:
        raise guards.revision_conflict(session_id)
    through = payload.get("through_message_id")
    if through is not None:
        row = message_rows.load_row(conn, target, through)
        if row is None or row.visibility is not RowVisibility.ACTIVE:
            raise AuthorityRefusal("invalid_params")
    raise CapabilityUnsupported("mutation.branch")


def _compress(conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    guards.validate_prepared(conn, session_id, prepared)
    raise CapabilityUnsupported("mutation.compress")


_PREPARED: dict[str, Callable[..., Handled]] = {
    "model": _model, "reasoning": _reasoning, "workspace": _workspace, "editor_mcp": _editor_mcp, "edit_policy": _edit_policy,
    "reset": _reset, "branch": _branch, "compress": _compress,
}


def apply_command(store: PostgresStore, conn: psycopg.Connection, session_id: str, command: MutationCommand, payload: Mapping[str, Any],
                  prepared: Optional[PreparedMutation], media_root: Optional[str], owner: Optional[OwnerRule]) -> Handled:
    """The handler of ``command``'s operation; only a delete reads ``media_root``, a delete walk ``owner``."""
    operation = command.operation
    if operation in _PREPARED:
        return _PREPARED[operation](conn, session_id, payload, prepared)
    if operation == "delete":
        return _delete(conn, session_id, media_root, owner)
    if operation == "import":
        raise CapabilityUnsupported("mutation.import")
    if operation == "rewind":
        return _rewind(conn, session_id, payload)
    return _metadata(store, conn, session_id, payload)
