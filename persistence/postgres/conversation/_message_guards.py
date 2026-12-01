"""The admission checks every transcript write runs first, inside its transaction: the turn-lease fence, the compression lock,
the closed-by-compression refusal and the session-row requirement. Refusals come before any change."""

from __future__ import annotations

import time
from typing import Any, Mapping, Optional

import psycopg

from persistence import CompressionClosed, CompressionInProgress, SessionRowMissing, TurnLeaseLost
from persistence.conversation.sessions import END_REASON_COMPRESSION, parse_model_config
from persistence.core.identity import JsonValue, SessionId

from ._common import compression_tip
from ._guards import _lease_key, _stale
from .sessions_titles_config import _merge

__all__ = [
    "merge_model_config",
    "refuse_compression_closed",
    "refuse_live_leases",
    "require_session",
    "verify_lease",
    "verify_turn_lease",
    "write_guards",
]

# The lease tables in check order: the compression lock of the session, then the turn lease of its conversation.
_LEASES = (
    ("compaction", "compression_locks", "session_id"),
    ("turn", "session_turn_leases", "conversation_id"),
)


def verify_lease(conn: psycopg.Connection, session_id: str, holder: Optional[str]) -> None:
    """Raise ``CompressionInProgress`` unless ``holder`` is ``None`` or names the live compression lock on this session."""
    if holder is None:
        return
    live = conn.execute("SELECT holder, expires_at FROM compression_locks WHERE session_id = %s", (session_id,)).fetchone()
    if live is None or live[1] <= time.time() or live[0] != holder:
        raise CompressionInProgress(SessionId(session_id))


def verify_turn_lease(conn: psycopg.Connection, session_id: str, holder: Optional[str], ttl_seconds: float, *, renew: bool = True) -> None:
    """The turn-lease fence: raise ``TurnLeaseLost`` unless ``holder`` is ``None`` or empty or the stored turn lease on this session's
    conversation still names it, even if expired; with ``renew``, extend an expired row that still names the holder (the
    starved-refresher rule). A caller that must refuse for another reason afterwards verifies with ``renew=False`` first."""
    if not holder:
        return
    key = _lease_key(conn, session_id)
    live = conn.execute("SELECT holder, expires_at FROM session_turn_leases WHERE conversation_id = %s FOR UPDATE", (key,)).fetchone()
    if live is None or live[0] != holder:
        raise TurnLeaseLost(SessionId(session_id))
    now = time.time()
    if renew and live[1] <= now:
        conn.execute("UPDATE session_turn_leases SET expires_at = %s WHERE conversation_id = %s AND holder = %s",
                     (now + max(0.1, float(ttl_seconds)), key, holder))


def _lease_rows(conn: psycopg.Connection, session_id: str) -> list[tuple[str, str, str, str, bool]]:
    """``(kind, table, key column, key, live)`` for the compaction lock on the session and the turn lease on its conversation, in
    that check order; absent rows are omitted. Stale (not live) is expired or a provably dead local holder."""
    now = time.time()
    found = []
    for kind, table, column in _LEASES:
        key = session_id if kind == "compaction" else _lease_key(conn, session_id)
        row = conn.execute(f"SELECT holder, expires_at FROM {table} WHERE {column} = %s", (key,)).fetchone()
        if row is not None:
            found.append((kind, table, column, key, not _stale(row[1], row[0], now)))
    return found


def refuse_live_leases(conn: psycopg.Connection, session_id: str, kinds: tuple[str, ...]) -> list[tuple[str, str, str]]:
    """Refuse on a live lease of ``kinds`` held by anyone (compaction first, then turn) and return the stale ``(table, column,
    key)`` rows to reclaim once every refusal has passed."""
    stale = []
    for kind, table, column, key, live in _lease_rows(conn, session_id):
        if kind not in kinds:
            continue
        if live and kind == "compaction":
            raise CompressionInProgress(SessionId(session_id))
        if live:
            raise TurnLeaseLost(SessionId(session_id), f"Session has an active turn lease; refusing transcript mutation for {session_id!r}")
        stale.append((table, column, key))
    return stale


def drop_stale(conn: psycopg.Connection, stale: list[tuple[str, str, str]]) -> None:
    for table, column, key in stale:
        conn.execute(f"DELETE FROM {table} WHERE {column} = %s", (key,))


def refuse_compression_closed(conn: psycopg.Connection, session_id: str) -> None:
    """A session ended by compression takes no new rows; the refusal names the live continuation resolved in the same step."""
    row = conn.execute("SELECT end_reason FROM sessions WHERE id = %s", (session_id,)).fetchone()
    if row is not None and row[0] == END_REASON_COMPRESSION:
        raise CompressionClosed(SessionId(session_id), SessionId(compression_tip(conn, session_id)))


def require_session(conn: psycopg.Connection, session_id: str) -> None:
    """A row insert needs its session row (the store's foreign key)."""
    if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,)).fetchone() is None:
        raise SessionRowMissing(SessionId(session_id))


def write_guards(conn: psycopg.Connection, session_id: str, *, turn_lease_holder: Optional[str] = None, ttl: float = 300.0,
                 reject_live: tuple[str, ...] = (), insert: bool = True) -> None:
    """The transcript-write admission, refusals before any change: live leases of ``reject_live`` kinds, the caller's own turn
    lease, a session closed by compression, a missing session row for an insert; then the stale-lease reclaim and the caller's
    lease renewal."""
    stale = refuse_live_leases(conn, session_id, reject_live) if reject_live else []
    verify_turn_lease(conn, session_id, turn_lease_holder, ttl, renew=False)
    refuse_compression_closed(conn, session_id)
    if insert:
        require_session(conn, session_id)
    drop_stale(conn, stale)
    verify_turn_lease(conn, session_id, turn_lease_holder, ttl)


def merge_model_config(conn: psycopg.Connection, session_id: str, patch: Mapping[str, JsonValue]) -> None:
    """Merge ``patch`` into the session config (``None`` removes a key); a missing session row is a ``ValueError``."""
    row = conn.execute("SELECT model_config FROM sessions WHERE id = %s FOR UPDATE", (session_id,)).fetchone()
    if row is None:
        raise ValueError(f"Session not found: {session_id}")
    conn.execute("UPDATE sessions SET model_config = %s WHERE id = %s", (_merge(parse_model_config(row[0]), dict(patch)), session_id))


def session_exists(conn: psycopg.Connection, session_id: Any) -> bool:
    return conn.execute("SELECT 1 FROM sessions WHERE id = %s", (str(session_id),)).fetchone() is not None
