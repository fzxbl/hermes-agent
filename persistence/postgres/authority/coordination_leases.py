"""The compression lock, the turn lease and the hygiene streak of the coordination repository.

A lease claim is one transaction: the stale row of a dead or expired holder is deleted under its row lock, then the claim
is ``INSERT ... ON CONFLICT DO NOTHING RETURNING``. A contender that loses the insert reads the row and answers whether it
is its own, so two racers on one key partition into one winner and typed losers whatever the interleaving. The compression
lock's verbs never raise a store failure (a failed acquire or refresh reads as False, a failed release is logged); a store
replaced under the handle still raises ``StoreReplaced`` so the caller re-acquires the store.
"""

from __future__ import annotations

import logging
import time
from typing import Callable, Optional

import psycopg

from persistence import PersistenceError, SessionId, StoreReplaced
from persistence.authority.coordination import TURN_LEASE_SWEEP_GRACE_SECONDS
from process_identity import holder_process_is_dead

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._guards import lease_key

__all__ = ["Leases"]

# The log records keep main's logger name: the conversation store's.
logger = logging.getLogger("hermes_state")

# What the compression-lock verbs log and answer as their empty value: a store failure (translated) or a torn-down backend.
_LOCK_FAILURES = (PersistenceError, RuntimeError)

_CLAIM_SQL = "INSERT INTO {table} ({key_col}, holder, acquired_at, expires_at) VALUES (%s, %s, %s, %s) ON CONFLICT ({key_col}) DO NOTHING RETURNING 1"


def _claim_lease_row(conn: psycopg.Connection, table: str, key_col: str, key: str, holder: str, now: float, expires_at: float,
                     stale: Callable[[str, float], bool]) -> tuple[bool, Optional[str]]:
    """Reclaim a stale holder's row, then claim the key; ``(acquired, reclaimed holder)``. The row is read ``FOR UPDATE``, so two
    reclaimers of one stale row serialize and the second finds it gone; a holder re-acquiring its live row is True without the
    expiry moving."""
    reclaimed = None
    row = conn.execute(f"SELECT holder, expires_at FROM {table} WHERE {key_col} = %s FOR UPDATE", (key,)).fetchone()
    if row is not None and stale(row[0], row[1]):
        conn.execute(f"DELETE FROM {table} WHERE {key_col} = %s AND holder = %s", (key, row[0]))
        reclaimed = row[0]
    if conn.execute(_CLAIM_SQL.format(table=table, key_col=key_col), (key, holder, now, expires_at)).fetchone() is not None:
        return True, reclaimed
    owner = conn.execute(f"SELECT holder FROM {table} WHERE {key_col} = %s", (key,)).fetchone()
    return owner is not None and owner[0] == holder, reclaimed


def _patience(conn: psycopg.Connection, patience_s: Optional[float]) -> None:
    """Bound this transaction's lock wait to ``patience_s``; an expiry is ``StoreContention``."""
    if patience_s is not None:
        conn.execute("SELECT set_config('lock_timeout', %s, true)", (f"{max(1, int(patience_s * 1000))}ms",))


class Leases:
    """The compression lock, turn lease and hygiene streak of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # ── compression lock ────────────────────────────────────────────────────

    def try_acquire_compression_lock(self, *, session_id: SessionId, holder: str, ttl_seconds: float = 300.0) -> bool:
        if not session_id:
            return False
        now = time.time()
        try:
            self._store.require_current()
            with translated(), self._store.connection() as conn:
                acquired, reclaimed = _claim_lease_row(conn, "compression_locks", "session_id", session_id, holder, now, now + ttl_seconds,
                                                       lambda h, e: e < now or holder_process_is_dead(h))
        except StoreReplaced:
            raise
        except _LOCK_FAILURES as exc:
            # False makes the caller skip compression: safe when the lock subsystem is broken.
            logger.warning("try_acquire_compression_lock(%s) failed: %s", session_id, exc)
            return False
        if reclaimed:
            logger.warning("Reclaimed stale compression lock for session=%s (holder=%s)", session_id, reclaimed)
        return acquired

    def refresh_compression_lock(self, *, session_id: SessionId, holder: str, ttl_seconds: float = 300.0) -> bool:
        """Ownership is decided by ``holder`` alone, not ``expires_at``: a live owner whose refresher stalled past its TTL revives its
        still-unclaimed row; a reclaim cannot interleave because the claim holds the row lock."""
        if not session_id or not holder:
            return False
        try:
            self._store.require_current()
            with translated(), self._store.connection() as conn:
                return conn.execute("UPDATE compression_locks SET expires_at = %s WHERE session_id = %s AND holder = %s",
                                    (time.time() + ttl_seconds, session_id, holder)).rowcount > 0
        except StoreReplaced:
            raise
        except _LOCK_FAILURES as exc:
            logger.warning("refresh_compression_lock(%s) failed: %s", session_id, exc)
            return False

    def release_compression_lock(self, *, session_id: SessionId, holder: str) -> None:
        if not session_id:
            return
        try:
            self._store.require_current()
            with translated(), self._store.connection() as conn:
                conn.execute("DELETE FROM compression_locks WHERE session_id = %s AND holder = %s", (session_id, holder))
        except StoreReplaced:
            raise
        except _LOCK_FAILURES as exc:
            logger.warning("release_compression_lock(%s) failed: %s", session_id, exc)

    def get_compression_lock_holder(self, *, session_id: SessionId) -> Optional[str]:
        if not session_id:
            return None
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT holder FROM compression_locks WHERE session_id = %s AND expires_at >= %s",
                               (session_id, time.time())).fetchone()
        return None if row is None else row[0]

    # ── turn lease ──────────────────────────────────────────────────────────

    def try_acquire_turn_lease(self, *, session_id: SessionId, holder: str, ttl_seconds: float = 300.0,
                               patience_s: Optional[float] = None) -> bool:
        if not session_id or not holder:
            return False
        now = time.time()
        with translated(), self._store.connection() as conn:
            _patience(conn, patience_s)
            # Sweep rows that expired long ago: a holder that died without releasing leaves its row behind, and nothing else
            # revisits a conversation nobody resumes. The grace keeps the recent expiries a live owner can renew.
            conn.execute("DELETE FROM session_turn_leases WHERE expires_at < %s", (now - TURN_LEASE_SWEEP_GRACE_SECONDS,))
            return _claim_lease_row(conn, "session_turn_leases", "conversation_id", lease_key(conn, session_id), holder, now,
                                    now + max(0.1, float(ttl_seconds)), lambda h, e: float(e) <= now or holder_process_is_dead(h))[0]

    def refresh_turn_lease(self, *, session_id: SessionId, holder: str, ttl_seconds: float = 300.0,
                           patience_s: Optional[float] = None) -> bool:
        """``expires_at`` is stamped before the lock wait, so a caller timestamp taken before this call never exceeds it."""
        if not session_id or not holder:
            return False
        expires_at = time.time() + max(0.1, float(ttl_seconds))
        with translated(), self._store.connection() as conn:
            _patience(conn, patience_s)
            return conn.execute("UPDATE session_turn_leases SET expires_at = %s WHERE conversation_id = %s AND holder = %s",
                                (expires_at, lease_key(conn, session_id), holder)).rowcount > 0

    def release_turn_lease(self, *, session_id: SessionId, holder: str) -> None:
        if not session_id or not holder:
            return
        with translated(), self._store.connection() as conn:
            conn.execute("DELETE FROM session_turn_leases WHERE conversation_id = %s AND holder = %s", (lease_key(conn, session_id), holder))

    def turn_lease_expires_at(self, *, session_id: SessionId, holder: str) -> Optional[float]:
        if not session_id or not holder:
            return None
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT expires_at FROM session_turn_leases WHERE conversation_id = %s AND holder = %s",
                               (lease_key(conn, session_id), holder)).fetchone()
        return float(row[0]) if row else None

    # ── hygiene streak ──────────────────────────────────────────────────────

    def increment_hygiene_failure_streak(self, *, session_key: str) -> int:
        if not session_key:
            return 1
        with translated(), self._store.connection() as conn:
            row = conn.execute("INSERT INTO gateway_hygiene_state (session_key, failure_streak) VALUES (%s, 1) ON CONFLICT (session_key) "
                               "DO UPDATE SET failure_streak = gateway_hygiene_state.failure_streak + 1 RETURNING failure_streak",
                               (session_key,)).fetchone()
        return int(row[0])

    def reset_hygiene_failure_streak(self, *, session_key: str) -> None:
        if not session_key:
            return
        with translated(), self._store.connection() as conn:
            conn.execute("DELETE FROM gateway_hygiene_state WHERE session_key = %s", (session_key,))
