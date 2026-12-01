"""The routing peer of the Postgres ``RoutingRepository``: the stamp on a ``sessions`` row, peer recovery and the origin lookup."""

from __future__ import annotations

import time
from typing import Any, Mapping, Optional

import psycopg
from psycopg.rows import dict_row

from persistence.gateway.routing import RecoveredPeerSession

from .._backend import PostgresStore
from .._errors import translated
from ..authority.bindings_resets import hand_off_conversations, moved_receipts
from ..conversation._common import (
    RECOVERABLE_SQL, RESET_CHILD, RESET_END_REASONS, ascii_lower_sql, lock_ids, marker, own_profile, rows, session_record,
)

__all__ = ["Peers", "named_row"]

_RESET_SQL = ", ".join(f"'{reason}'" for reason in RESET_END_REASONS)

# A gateway recovery must never land on a delegate child (a row that predates the create guard, an import, or a writer that
# set the routing columns explicitly would hand the user's thread to the subagent). A ``/branch`` child is not excluded: it
# owns its route. A row also carrying ``_reset_from`` is a ``/new`` continuation, one carrying ``_chat_adopted`` a delegate row
# the user switched the chat onto: both are the conversation and keep their route.
_NOT_DELEGATE = (
    f"AND (COALESCE({marker('s.model_config', '_delegate_from')}, '') = '' "
    f"OR {marker('s.model_config', '_reset_from')} IS NOT NULL OR {marker('s.model_config', '_chat_adopted')} IS NOT NULL)")
_HAS_MESSAGES = "(COALESCE(s.message_count, 0) > 0 OR EXISTS (SELECT 1 FROM messages WHERE messages.session_id = s.id))"
# A row a completed handoff owns stays recoverable whatever end reason its source interface's teardown stamped; a later
# deliberate close is still fenced by the reset-boundary row below.
_OPEN_OR_RECOVERABLE = (
    f"AND (s.ended_at IS NULL OR s.end_reason IN ({RECOVERABLE_SQL}) OR s.handoff_state = 'completed')")
_PEER_HEAD = (
    f"SELECT s.*, COALESCE(sp.prompt, s.system_prompt) AS _system_prompt_resolved, COALESCE(tp.prompt, s.tool_names) "
    f"AS _tool_names_resolved, {_HAS_MESSAGES} AS _has_messages FROM sessions s "
    "LEFT JOIN system_prompts sp ON sp.hash = s.system_prompt_hash LEFT JOIN system_prompts tp ON tp.hash = s.tool_names "
    "WHERE TRUE ")
_PEER_BY_KEY_SQL = (
    f"{_PEER_HEAD} AND s.session_key = %(key)s AND s.source = %(source)s {_NOT_DELEGATE} {_OPEN_OR_RECOVERABLE} "
    f"AND NOT EXISTS (SELECT 1 FROM sessions b WHERE b.session_key = s.session_key AND b.source = s.source "
    f"AND b.ended_at IS NOT NULL AND b.end_reason IN ({_RESET_SQL}) AND b.ended_at > COALESCE(s.last_activity_at, s.started_at)) "
    "ORDER BY _has_messages DESC, COALESCE(s.last_activity_at, s.started_at) DESC LIMIT 1")
_SAME_PEER = (
    "{a}.source = s.source AND COALESCE({a}.user_id, '') = COALESCE(s.user_id, '') AND COALESCE({a}.chat_id, '') = "
    "COALESCE(s.chat_id, '') AND COALESCE({a}.chat_type, '') = COALESCE(s.chat_type, '') AND COALESCE({a}.thread_id, '') "
    "= COALESCE(s.thread_id, '')")
_OWNED = "(%(owner)s::text IS NULL OR COALESCE({a}.profile_name, %(owner)s::text) = %(owner)s::text)"
_PEER_BY_TUPLE_SQL = (
    f"{_PEER_HEAD} AND s.source = %(source)s AND COALESCE(s.user_id, '') = COALESCE(%(user)s::text, '') "
    "AND COALESCE(s.chat_id, '') = COALESCE(%(chat)s::text, '') AND COALESCE(s.chat_type, '') = COALESCE(%(chat_type)s::text, '') "
    f"AND COALESCE(s.thread_id, '') = COALESCE(%(thread)s::text, '') {_NOT_DELEGATE} AND {_OWNED.format(a='s')} "
    f"{_OPEN_OR_RECOVERABLE} AND {_HAS_MESSAGES} "
    f"AND NOT EXISTS (SELECT 1 FROM sessions b WHERE {_SAME_PEER.format(a='b')} AND {_OWNED.format(a='b')} "
    f"AND b.ended_at IS NOT NULL AND b.end_reason IN ({_RESET_SQL}) AND b.ended_at > COALESCE(s.last_activity_at, s.started_at)) "
    "ORDER BY COALESCE(s.last_activity_at, s.started_at) DESC LIMIT 1")

_PEER_COLUMNS = (
    "session_key = %(key)s, source = %(source)s, user_id = %(user)s, chat_id = %(chat)s, chat_type = %(chat_type)s, "
    "thread_id = %(thread)s, display_name = COALESCE(%(display)s, display_name), origin_json = COALESCE(%(origin)s, origin_json), "
    "transport_profile = COALESCE(%(transport)s, transport_profile)")
# The session plus its compression ancestors (rows a resume must keep on one routing peer); branch, delegate, tool and reset
# rows stop the walk (the membership rule of the compression chain walks).
_COMPRESSION_LINEAGE = (
    "WITH RECURSIVE compression_lineage(id) AS (SELECT %(id)s::text UNION SELECT parent.id FROM compression_lineage lineage "
    "JOIN sessions child ON child.id = lineage.id JOIN sessions parent ON parent.id = child.parent_session_id "
    f"WHERE parent.end_reason = 'compression' AND {marker('child.model_config', '_branched_from')} IS NULL "
    f"AND {marker('child.model_config', '_delegate_from')} IS NULL AND NOT {RESET_CHILD.format(a='child')} "
    "AND COALESCE(child.source, '') <> 'tool') ")
_STAMP_SQL = f"UPDATE sessions SET {_PEER_COLUMNS} WHERE id = %(id)s"
_STAMP_LINEAGE_SQL = f"{_COMPRESSION_LINEAGE}UPDATE sessions SET {_PEER_COLUMNS} WHERE id IN (SELECT id FROM compression_lineage)"
# The UPDATE silently no-ops on a missing row: insert it with the full identity (no retirement check).
_INSERT_PEER_SQL = (
    "INSERT INTO sessions (id, source, created_source, user_id, session_key, chat_id, chat_type, thread_id, display_name, "
    "origin_json, profile_name, transport_profile, started_at) VALUES (%(id)s, %(source)s, %(source)s, %(user)s, %(key)s, "
    "%(chat)s, %(chat_type)s, %(thread)s, %(display)s, %(origin)s, %(owner)s, %(transport)s, %(now)s) "
    "ON CONFLICT (id) DO UPDATE SET session_key = COALESCE(sessions.session_key, EXCLUDED.session_key), "
    "chat_id = COALESCE(sessions.chat_id, EXCLUDED.chat_id), chat_type = COALESCE(sessions.chat_type, EXCLUDED.chat_type), "
    "thread_id = COALESCE(sessions.thread_id, EXCLUDED.thread_id), display_name = COALESCE(sessions.display_name, "
    "EXCLUDED.display_name), origin_json = COALESCE(sessions.origin_json, EXCLUDED.origin_json), transport_profile = "
    "COALESCE(sessions.transport_profile, EXCLUDED.transport_profile), created_source = COALESCE(sessions.created_source, "
    "EXCLUDED.created_source)")


def named_row(conn: psycopg.Connection, sql: str, params: Mapping[str, Any]) -> Optional[dict[str, Any]]:
    """The first row of ``sql`` (bound by ``%(name)s`` parameters) as a column dict."""
    with conn.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(sql, params).fetchone()


def _recovered(row: dict[str, Any]) -> RecoveredPeerSession:
    has_messages = bool(row.pop("_has_messages"))
    return RecoveredPeerSession(session=session_record(row), has_messages=has_messages)


class Peers:
    """Peer stamps and recovery on the bound profile's ``sessions`` rows."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def record_session_peer(
        self, session_id: str, *, source: str, user_id: str | None = None, session_key: str | None = None,
        chat_id: str | None = None, chat_type: str | None = None, thread_id: str | None = None,
        display_name: str | None = None, origin_json: str | None = None, include_compression_ancestors: bool = False,
        messaging_lane: bool = False, transport_profile: str | None = None,
    ) -> None:
        if not session_id or not session_key:
            return
        params = {
            "id": session_id, "key": session_key, "source": source, "user": user_id, "chat": chat_id, "chat_type": chat_type,
            "thread": thread_id, "display": display_name, "origin": origin_json, "transport": transport_profile}
        with translated(), self._store.connection() as conn:
            if include_compression_ancestors:
                self._stamp_lineage(conn, params, messaging_lane)
                return
            lock_ids(conn, [session_id])
            if conn.execute(_STAMP_SQL, params).rowcount == 0:
                conn.execute(_INSERT_PEER_SQL, {**params, "owner": own_profile(self._store.scope), "now": time.time()})

    @staticmethod
    def _stamp_lineage(conn: psycopg.Connection, params: dict[str, Any], messaging_lane: bool) -> None:
        chain = [row[0] for row in conn.execute(f"{_COMPRESSION_LINEAGE}SELECT id FROM compression_lineage", params).fetchall()]
        lock_ids(conn, chain)
        conn.execute(_STAMP_LINEAGE_SQL, params)
        if messaging_lane:
            # An explicit repoint to a messaging lane moved these rows: the local conversation whose receipt names one of them
            # goes with it in the same write, or it would match neither lane.
            moved = set(chain)
            hand_off_conversations(conn, {owner: pair for owner, pair in moved_receipts(conn).items() if pair[0] in moved})

    def latest_session_for_peer(
        self, *, source: str, user_id: str | None = None, session_key: str | None = None, chat_id: str | None = None,
        chat_type: str | None = None, thread_id: str | None = None,
    ) -> RecoveredPeerSession | None:
        if not session_key:
            return None
        with translated(), self._store.connection() as conn:
            row = named_row(conn, _PEER_BY_KEY_SQL, {"key": session_key, "source": source})
            if row is None and chat_id is not None and chat_type is not None:
                # Profile fence: a Telegram DM's peer tuple is identical for every bot (chat_id == user_id, no thread), so a
                # sibling profile's legacy row would otherwise be adopted. A row is ours when its profile_name is the owner or
                # NULL; a store outside the profile tree derives no owner and keeps the unfenced behavior.
                row = named_row(conn, _PEER_BY_TUPLE_SQL, {
                    "source": source, "user": user_id, "chat": chat_id, "chat_type": chat_type, "thread": thread_id,
                    "owner": own_profile(self._store.scope)})
        return _recovered(row) if row else None

    def session_for_origin(self, *, platform: str, chat_id: str, thread_id: str | None = None, user_id: str | None = None) -> str | None:
        if not platform or chat_id in (None, ""):
            return None
        query = (f"SELECT id, user_id FROM sessions WHERE {ascii_lower_sql('source')} = {ascii_lower_sql('%s')} "
                 "AND session_key IS NOT NULL AND chat_id = %s AND ended_at IS NULL")
        params: list[Any] = [platform, str(chat_id)]
        if thread_id is not None:
            query += " AND COALESCE(thread_id, '') = %s"
            params.append(str(thread_id))
        with translated(), self._store.connection() as conn:
            found = rows(conn, query + " ORDER BY started_at DESC, id DESC", params)
        if not found:
            return None
        if user_id:
            exact = [r for r in found if str(r["user_id"] or "") == str(user_id)]
            if exact:
                return str(exact[0]["id"])
            if len(found) > 1:
                return None
        elif len({u for u in (str(r["user_id"] or "").strip() for r in found) if u}) > 1:
            return None
        return str(found[0]["id"])
