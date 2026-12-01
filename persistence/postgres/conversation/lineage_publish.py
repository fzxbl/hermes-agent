"""The compression write side of the Postgres lineage repository: publishing a continuation, reopening an orphaned parent,
finalizing stale continuations and stamping legacy chains. Each verb is one transaction under the session's advisory lock."""

from __future__ import annotations

import json
import time
from dataclasses import replace
from typing import Any, Mapping, Optional, Sequence

import psycopg

from persistence import RowVisibility, CompressionBusy, CompressionPublishRefused, Conflict, SessionId
from persistence.conversation.lineage import CompressionChild
from persistence.conversation.messages import NewMessage, RowStamp
from persistence.conversation.sessions import (
    END_REASON_COMPRESSION, END_REASON_ORPHANED_COMPRESSION, is_automatic_end_reason, parse_model_config,
)
from persistence.core.identity import MessageId
from session_rules.surfaces import created_surface

from .._backend import PostgresStore
from .._errors import translated
from . import _message_rows as store
from ._common import CHAIN_CAP, CHAIN_STEP_SQL, CONTINUATION_EDGE, lock_ids, one, own_profile, store_prompt
from ._message_codec import StoredRow, payload, row_stamp
from .sessions_titles_config import unarchive_auto_lineage

__all__ = ["LineagePublish", "publish_on"]

# created_source values that are no creation provenance.
_UNSET = (None, "", "unknown", "local")
_UNSET_SQL = "COALESCE({col}, '') IN ('', 'unknown', 'local')"
# model_config keys that belong to the whole conversation: a rotation carries them onto the child.
_CONVERSATION_KEYS = ("onboarding_run", "prompt_refresh_epoch")
_ORPHAN_AGE_SECONDS = 7 * 86400.0
_PARENT_SQL = ("SELECT ended_at, end_reason, cwd, git_branch, git_repo_root, user_id, session_key, chat_id, chat_type, thread_id, "
               "display_name, origin_json, profile_name, tool_names, archived, auto_archived, pinned, model_config, created_source "
               "FROM sessions WHERE id = %s FOR UPDATE")
_INSERT_SQL = (
    "INSERT INTO sessions (id, source, created_source, model, model_config, system_prompt_hash, tool_names, parent_session_id, cwd, "
    "git_branch, git_repo_root, profile_name, user_id, session_key, chat_id, chat_type, thread_id, display_name, origin_json, pinned, "
    "started_at, archived, auto_archived) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)")
_CREATED_SQL = "SELECT created_source, parent_session_id FROM sessions WHERE id = %s"
_UNSTAMPED_EDGES_SQL = (
    "SELECT child.id FROM sessions parent JOIN sessions child ON child.parent_session_id = parent.id "
    "WHERE parent.end_reason = 'compression' AND " + _UNSET_SQL.format(col="parent.created_source")
    + " AND NOT " + _UNSET_SQL.format(col="child.created_source") + " AND " + CONTINUATION_EDGE.format(c="child"))


def _carry_timestamps(parent_rows: Sequence[StoredRow], handoff: Sequence[NewMessage]) -> list[NewMessage]:
    """Handoff rows without a timestamp take the matching parent row's, so the child copy keeps the original's display identity:
    donors are the parent's active rows by role, content, tool call id, tool calls and tool name, first match wins."""
    def key(message: NewMessage) -> str:
        return json.dumps([message.role, message.content, message.tool_call_id, list(message.tool_calls), message.tool_name],
                          sort_keys=True, default=str)

    donors: dict[str, list[float]] = {}
    for row in parent_rows:
        donors.setdefault(key(row.message), []).append(row.epoch)
    carried = []
    for message in handoff:
        queue = donors.get(key(payload(message)))
        carried.append(message if message.timestamp is not None or not queue else replace(message, timestamp=queue.pop(0)))
    return carried


def _child_values(conn: psycopg.Connection, store_: PostgresStore, parent: Mapping[str, Any], parent_id: str, child: CompressionChild) -> tuple[Any, ...]:
    """The continuation's session row copied from the parent: routing, user, git metadata, display name, origin and the tools pin;
    the conversation-wide config keys, pin and archive state too unless the child is a branch or reset copy."""
    continuation = not any(key in (child.model_config or {}) for key in ("_branched_from", "_reset_from"))
    carried = {key: value for key, value in parse_model_config(parent["model_config"]).items() if continuation and key in _CONVERSATION_KEYS}
    config = {**carried, **(child.model_config or {})}
    surface = created_surface(parent["created_source"]) or created_surface(child.source)
    owner = child.profile_name or parent["profile_name"] or own_profile(store_.scope)
    return (child.session_id, child.source, surface, child.model, json.dumps(config) if config else None,
            store_prompt(conn, child.system_prompt), parent["tool_names"], parent_id, child.cwd or parent["cwd"], parent["git_branch"],
            parent["git_repo_root"], owner, parent["user_id"], parent["session_key"], parent["chat_id"], parent["chat_type"],
            parent["thread_id"], parent["display_name"], parent["origin_json"], int(parent["pinned"] or 0) if continuation else 0,
            time.time(), int(parent["archived"] or 0) if continuation else 0, int(parent["auto_archived"] or 0) if continuation else 0)


def stamp_ancestors(conn: psycopg.Connection, session_id: str) -> int:
    """Copy the session's creating surface onto compression ancestors without one, each hop the parent's preferred continuation;
    returns the rows stamped."""
    row = one(conn, _CREATED_SQL, (session_id,))
    surface = row["created_source"] if row is not None else None
    if row is None or surface in _UNSET:
        return 0
    stamped, current, parent_id = 0, session_id, row["parent_session_id"]
    for _ in range(CHAIN_CAP):
        parent = one(conn, _CREATED_SQL, (parent_id,)) if parent_id else None
        if parent is None or parent["created_source"] not in (*_UNSET, surface):
            break
        step = conn.execute(CHAIN_STEP_SQL, (parent_id,)).fetchone()
        if step is None or step[0] != current:
            break
        if parent["created_source"] != surface:
            conn.execute("UPDATE sessions SET created_source = %s WHERE id = %s", (surface, parent_id))
            stamped += 1
        current, parent_id = parent_id, parent["parent_session_id"]
    return stamped


def _admit(conn: psycopg.Connection, parent_session_id: SessionId, parent: Optional[Mapping[str, Any]], handoff: Sequence[NewMessage],
           child: CompressionChild) -> None:
    if parent is None:
        raise CompressionPublishRefused(parent_session_id, f"Compression parent not found: {parent_session_id}")
    if parent["ended_at"] is not None and not is_automatic_end_reason(parent["end_reason"]):
        raise CompressionPublishRefused(parent_session_id, f"Compression parent already ended: {parent_session_id}")
    if not handoff:
        raise CompressionPublishRefused(parent_session_id, "Compression child handoff must not be empty")
    if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (child.session_id,)).fetchone() is not None:
        raise Conflict("session", str(child.session_id))


def publish_on(conn: psycopg.Connection, store_: PostgresStore, parent_session_id: SessionId, child: CompressionChild,
               handoff: Sequence[NewMessage], *, compression_lock_holder: Optional[str] = None, require_compression_lease: bool = True,
               require_lease_refresh: bool = False, lease_ttl_seconds: float = 300.0, watermark: Optional[MessageId] = None,
               watermark_ceiling: Optional[MessageId] = None) -> tuple[RowStamp, ...]:
    """Publish a compression continuation inside the caller's transaction: lock parent and child, take the lease, close the parent,
    insert the child with its handoff rows and the tail past the watermark, stamp the ancestors and lift an automatic archive."""
    parent_id = str(parent_session_id)
    lock_ids(conn, [parent_id, child.session_id])
    # A refresh by the holder lands first, so a lease that just expired still admits it; it commits only with the publish.
    if require_lease_refresh and compression_lock_holder:
        conn.execute("UPDATE compression_locks SET expires_at = %s WHERE session_id = %s AND holder = %s",
                     (time.time() + lease_ttl_seconds, parent_id, compression_lock_holder))
    lock = conn.execute("SELECT holder, expires_at FROM compression_locks WHERE session_id = %s", (parent_id,)).fetchone()
    if require_compression_lease and (lock is None or not compression_lock_holder or lock[0] != compression_lock_holder
                                      or float(lock[1]) <= time.time()):
        raise CompressionBusy(parent_session_id)
    parent = one(conn, _PARENT_SQL, (parent_id,))
    _admit(conn, parent_session_id, parent, handoff, child)
    if parent["ended_at"] is not None:
        conn.execute("UPDATE sessions SET ended_at = NULL, end_reason = NULL WHERE id = %s", (parent_id,))
    parent_rows = store.load_session(conn, parent_id)
    conn.execute(_INSERT_SQL, _child_values(conn, store_, parent, parent_id, child))
    published = store.insert_rows(conn, child.session_id, _carry_timestamps(
        [row for row in parent_rows if row.visibility is RowVisibility.ACTIVE], handoff))
    if watermark is not None:
        store.clone_rows(conn, child.session_id, [
            row for row in parent_rows if row.visibility is RowVisibility.ACTIVE and row.id > int(watermark)
            and (watermark_ceiling is None or row.id <= int(watermark_ceiling))])
    conn.execute("UPDATE sessions SET ended_at = %s, end_reason = %s WHERE id = %s", (time.time(), END_REASON_COMPRESSION, parent_id))
    stamp_ancestors(conn, child.session_id)
    if parent["archived"]:
        unarchive_auto_lineage(conn, child.session_id)
    return tuple(row_stamp(row) for row in published)


class LineagePublish:
    """Publish, reopen, finalize and stamp over the bound profile's sessions."""

    def __init__(self, store_: PostgresStore) -> None:
        self._store = store_

    def publish_compression_child(self, parent_session_id: SessionId, child: CompressionChild, handoff: Sequence[NewMessage], *,
                                  compression_lock_holder: Optional[str] = None, require_compression_lease: bool = True,
                                  require_lease_refresh: bool = False, lease_ttl_seconds: float = 300.0, watermark: Optional[MessageId] = None,
                                  watermark_ceiling: Optional[MessageId] = None) -> tuple[RowStamp, ...]:
        with translated(), self._store.connection() as conn:
            return publish_on(conn, self._store, parent_session_id, child, handoff, compression_lock_holder=compression_lock_holder,
                              require_compression_lease=require_compression_lease, require_lease_refresh=require_lease_refresh,
                              lease_ttl_seconds=lease_ttl_seconds, watermark=watermark, watermark_ceiling=watermark_ceiling)

    def reopen_orphaned_compression(self, session_id: SessionId) -> bool:
        if not session_id:
            return False
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            row = one(conn, "SELECT ended_at, end_reason FROM sessions WHERE id = %s FOR UPDATE", (session_id,))
            if row is None or row["ended_at"] is None or row["end_reason"] != END_REASON_COMPRESSION:
                return False
            claimed = conn.execute("SELECT 1 FROM sessions child WHERE child.parent_session_id = %s AND "
                                   + CONTINUATION_EDGE.format(c="child") + " LIMIT 1", (session_id,)).fetchone()
            if claimed is not None:
                return False
            # FOR UPDATE row-locks the lock before the expiry test, so a concurrent refresh_compression_lock (which
            # row-locks the same row on its UPDATE) cannot revive an expired row between this read and the delete: the
            # two serialize on this row and exactly one wins (§7.9 row-lock coordination), never both.
            lock = conn.execute("SELECT holder, expires_at FROM compression_locks WHERE session_id = %s FOR UPDATE", (session_id,)).fetchone()
            if lock is not None:
                if float(lock[1]) >= time.time():
                    return False
                conn.execute("DELETE FROM compression_locks WHERE session_id = %s", (session_id,))
            conn.execute("UPDATE sessions SET ended_at = NULL, end_reason = NULL WHERE id = %s", (session_id,))
            return True

    def finalize_orphaned_compression_children(self) -> int:
        now = time.time()
        with translated(), self._store.connection() as conn:
            return conn.execute(
                "UPDATE sessions SET ended_at = %s, end_reason = %s WHERE api_call_count = 0 AND end_reason IS NULL AND ended_at IS NULL "
                "AND started_at < %s AND parent_session_id IS NOT NULL AND EXISTS (SELECT 1 FROM sessions p WHERE p.id = sessions.parent_session_id "
                "AND p.end_reason = 'compression' AND p.ended_at IS NOT NULL) "
                "AND EXISTS (SELECT 1 FROM messages m WHERE m.session_id = sessions.id)",
                (now, END_REASON_ORPHANED_COMPRESSION, now - _ORPHAN_AGE_SECONDS)).rowcount

    def stamp_legacy_compression_chains(self) -> int:
        with translated(), self._store.connection() as conn:
            edges = [row[0] for row in conn.execute(_UNSTAMPED_EDGES_SQL).fetchall()]
            return sum(stamp_ancestors(conn, sid) for sid in edges)

