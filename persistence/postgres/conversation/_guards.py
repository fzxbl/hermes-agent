"""The turn-lease and compression-lock guards on session rows, as the delete verbs read them."""

from __future__ import annotations

import time
from typing import Iterable

import psycopg

from process_identity import holder_process_is_dead

from ._common import explicit_fork, one

__all__ = ["guarded_ids", "lease_key"]


def _stale(expires_at: float, holder: str, now: float) -> bool:
    """A lock or lease whose holder is expired or a provably dead local process."""
    return float(expires_at) <= now or holder_process_is_dead(holder)


def lease_key(conn: psycopg.Connection, session_id: str) -> str:
    """The conversation a session's turn lease is keyed by: its compression chain's root."""
    sql = "SELECT id, parent_session_id, source, model_config, end_reason FROM sessions WHERE id = %s"
    current = one(conn, sql, (session_id,))
    seen = {session_id}
    while current:
        parent_id = current["parent_session_id"]
        if not parent_id or parent_id in seen or explicit_fork(current, include_reset=True):
            break
        parent = one(conn, sql, (parent_id,))
        if not parent or parent["end_reason"] != "compression":
            break
        seen.add(parent_id)
        current = parent
    return str(current["id"]) if current else session_id


def _guarded(conn: psycopg.Connection, session_id: str, now: float) -> bool:
    """Whether a live compression lock or turn lease protects the session. A stale one is reclaimed on the way."""
    lock = conn.execute("SELECT holder, expires_at FROM compression_locks WHERE session_id = %s", (session_id,)).fetchone()
    if lock is not None:
        if _stale(lock[1], lock[0], now):
            conn.execute("DELETE FROM compression_locks WHERE session_id = %s AND holder = %s", (session_id, lock[0]))
        else:
            return True
    key = lease_key(conn, session_id)
    lease = conn.execute("SELECT holder, expires_at FROM session_turn_leases WHERE conversation_id = %s", (key,)).fetchone()
    if lease is None:
        return False
    if _stale(lease[1], lease[0], now):
        conn.execute("DELETE FROM session_turn_leases WHERE conversation_id = %s AND holder = %s", (key, lease[0]))
        return False
    return True


def guarded_ids(conn: psycopg.Connection, ids: Iterable[str]) -> set[str]:
    """The ids protected by a live turn lease or compression lock. Idle compression-ended parents are closed, not live,
    so they are not guarded."""
    now = time.time()
    return {sid for sid in ids if _guarded(conn, sid, now)}
