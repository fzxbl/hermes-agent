"""The handoff verbs of the coordination repository: the ``handoff_*`` columns of the session row.

Each transition is one conditional ``UPDATE``, so two claimants of one pending row partition into one winner (the second
re-evaluates the row after the first commits). A request with ``require_settled`` takes the lineage's advisory locks first,
so the settled check and the arm share one serialization point with the admissions that would make the session busy.
"""

from __future__ import annotations

import logging
from typing import Optional

import psycopg

from persistence import AuthorityRefusal, CompressionInProgress, PersistenceError, SessionId, TurnLeaseLost
from persistence.authority.coordination import HandoffState, HandoffStatus, PendingHandoff
from persistence.core.errors import HandoffUnsettled

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import lock_ids
from . import runtime_guards as guards

__all__ = ["Handoffs"]

logger = logging.getLogger("hermes_state")

_FAIL_SQL = "UPDATE sessions SET handoff_state = 'failed', handoff_error = %s WHERE "


def _require_settled(conn: psycopg.Connection, session_id: str) -> None:
    """Refuse a handoff while durable work owns ``session_id``'s runtime lineage: a queued, started or unknown admission, or a live
    turn lease or compression lock, checked on the caller's transaction."""
    lineage = sorted(guards.runtime_lineage(conn, session_id))
    lock_ids(conn, lineage)
    try:
        guards.require_idle(conn, lineage)
    except (TurnLeaseLost, CompressionInProgress):
        raise HandoffUnsettled("session_busy") from None
    except AuthorityRefusal as exc:
        if exc.reason not in ("session_busy", "unknown_execution"):
            raise
        raise HandoffUnsettled(exc.reason) from None


class Handoffs:
    """Session handoffs of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def request_handoff(self, *, session_id: SessionId, platform: str, require_settled: bool = False) -> bool:
        with translated(), self._store.connection() as conn:
            if require_settled:
                _require_settled(conn, session_id)
            return conn.execute("UPDATE sessions SET handoff_state = 'pending', handoff_platform = %s, handoff_error = NULL "
                                "WHERE id = %s AND (handoff_state IS NULL OR handoff_state IN ('completed', 'failed'))",
                                (platform, session_id)).rowcount > 0

    def check_handoff_settled(self, *, session_id: SessionId) -> None:
        with translated(), self._store.connection() as conn:
            _require_settled(conn, session_id)

    def claim_handoff(self, *, session_id: SessionId) -> bool:
        with translated(), self._store.connection() as conn:
            return conn.execute("UPDATE sessions SET handoff_state = 'running' WHERE id = %s AND handoff_state = 'pending'",
                                (session_id,)).rowcount > 0

    def complete_handoff(self, *, session_id: SessionId) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("UPDATE sessions SET handoff_state = 'completed', handoff_error = NULL WHERE id = %s", (session_id,))

    def fail_handoff(self, *, session_id: SessionId, error: str, only_states: Optional[tuple[HandoffStatus, ...]] = None) -> bool:
        """``only_states`` makes the write a compare-and-swap on ``handoff_state``: a waiter that gives up passes ``(pending,)``, since
        the watcher owns the terminal state of a row it claimed."""
        states = [str(state.value) for state in only_states] if only_states else []
        sql = _FAIL_SQL + "id = %s" + (" AND handoff_state = ANY(%s)" if states else "")
        with translated(), self._store.connection() as conn:
            return conn.execute(sql, (error[:500], session_id, *([states] if states else []))).rowcount > 0

    def reclaim_stale_running_handoffs(self, *, error: str) -> tuple[SessionId, ...]:
        """A ``running`` row at watcher startup belongs to a previous gateway that died mid-dispatch; it is failed, not re-queued,
        because the dead gateway may already have dispatched the turn."""
        try:
            with translated(), self._store.connection() as conn:
                rows = conn.execute(_FAIL_SQL + "handoff_state = 'running' RETURNING id", (error[:500],)).fetchall()
        except (PersistenceError, RuntimeError):
            # Swallow but never silently: a persistently failing reclaim leaves poisonous 'running' rows.
            logger.warning("reclaim_stale_running_handoffs failed; stranded 'running' handoff rows (if any) were left in place", exc_info=True)
            return ()
        return tuple(SessionId(row[0]) for row in rows)

    def get_handoff(self, *, session_id: SessionId) -> Optional[HandoffState]:
        try:
            with translated(), self._store.connection() as conn:
                row = conn.execute("SELECT handoff_state, handoff_platform, handoff_error FROM sessions WHERE id = %s", (session_id,)).fetchone()
        except (PersistenceError, RuntimeError):  # handoff state is advisory; a failed read answers no handoff
            return None
        if not row or row[0] is None:
            return None
        return HandoffState(state=HandoffStatus(row[0]), platform=row[1], error=row[2])

    def list_pending_handoffs(self) -> tuple[PendingHandoff, ...]:
        try:
            with translated(), self._store.connection() as conn:
                rows = conn.execute("SELECT id, handoff_platform, title, started_at FROM sessions WHERE handoff_state = 'pending' "
                                    "ORDER BY started_at ASC, id ASC").fetchall()
        except (PersistenceError, RuntimeError):  # the watcher polls again; a failed read answers none pending
            return ()
        return tuple(PendingHandoff(session_id=SessionId(r[0]), platform=r[1], title=r[2], started_at=float(r[3])) for r in rows)

    def has_pending_handoffs(self) -> bool:
        with translated(), self._store.connection() as conn:
            return conn.execute("SELECT 1 FROM sessions WHERE handoff_state = 'pending' LIMIT 1").fetchone() is not None
