"""``UsageRepository`` on Postgres: token and cost accounting over ``sessions`` and ``session_model_usage``.

The writes live in ``_usage_write``. This backend has no writer thread: ``queue_usage`` applies the delta at once in its own
transaction, so every read barrier is already met and ``flush_usage`` returns ``True``. An apply failure is logged and the delta
dropped, as the queue's writer does. Every verb runs on a pooled connection with ``search_path`` pinned to the profile
schema, inside ``translated``.
"""

from __future__ import annotations

import logging
from typing import Mapping, Optional

import psycopg

from persistence import SessionId
from persistence.conversation.sessions import parse_model_config
from persistence.conversation.usage import (
    AuxiliaryTaskUsage, BillingRoute, PromptCacheClockRecord, RouteUsage, TokenCounts, UsageDelta, UsageTotals, UsageTotalsQuery,
)

from .._backend import PostgresStore, register_repository
from .._errors import translated
from . import _usage_write as write
from ._common import own_profile, rows

__all__ = ["PostgresUsageRepository"]

logger = logging.getLogger(__name__)

_CHAIN_CAP = 100
_ARCHIVED_ROWS_SQL = "SELECT COUNT(*) FROM messages WHERE session_id = %s AND active = 0 AND compacted = 1"
_CLOCK_SQL = (
    "SELECT s.prompt_cache_clock, CASE WHEN COALESCE(s.cache_read_tokens, 0) + COALESCE(s.cache_write_tokens, 0) > 0 "
    "THEN (SELECT MAX(m.timestamp) FROM messages m WHERE m.session_id = s.id AND m.role = 'assistant' AND m.active = 1) END, "
    f"({_ARCHIVED_ROWS_SQL.replace('%s', 's.id')}) FROM sessions s WHERE s.id = %s")
_RECENT_SQL = (
    "SELECT model, billing_provider, billing_base_url, billing_mode, api_call_count FROM session_model_usage "
    "WHERE session_id = %s AND task = '' AND model <> 'unknown' AND billing_provider <> '' "
    "ORDER BY last_seen DESC, first_seen DESC LIMIT 1")
_TASK_SQL = (
    "SELECT task, COALESCE(SUM(api_call_count), 0), COALESCE(SUM(input_tokens), 0), COALESCE(SUM(output_tokens), 0), "
    "COALESCE(SUM(cache_read_tokens), 0), COALESCE(SUM(cache_write_tokens), 0), COALESCE(SUM(reasoning_tokens), 0), "
    "COALESCE(SUM(estimated_cost_usd), 0) FROM session_model_usage WHERE session_id = ANY(%s) AND task <> '' GROUP BY task")


def _lineage_chain(conn: psycopg.Connection, session_id: str) -> list[str]:
    """The session and its ancestors over ``parent_session_id`` (capped, cycle-safe), cut at the nearest explicit branch inclusive."""
    chain: list[str] = []
    current: Optional[str] = session_id
    while current and current not in chain and len(chain) < _CHAIN_CAP:
        chain.append(current)
        row = conn.execute("SELECT parent_session_id, model_config FROM sessions WHERE id = %s", (current,)).fetchone()
        if row is None or parse_model_config(row[1]).get("_branched_from"):
            break
        current = row[0]
    return chain


class PostgresUsageRepository:
    """Token and cost accounting of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # ── writes ────────────────────────────────────────────────────────────────

    def record_auxiliary_usage(
        self, session_id: SessionId, task: str, *, model: Optional[str] = None, billing_provider: Optional[str] = None,
        billing_base_url: Optional[str] = None, tokens: TokenCounts = TokenCounts(),
        estimated_cost_usd: Optional[float] = None, api_call_count: int = 1,
    ) -> None:
        if not session_id or not task:
            return
        route = BillingRoute(model=model or "unknown", billing_provider=billing_provider or None, billing_base_url=billing_base_url or None)
        delta = UsageDelta(tokens=tokens, api_call_count=1 if api_call_count is None else int(api_call_count),
                           estimated_cost_usd=estimated_cost_usd, route=route)
        with translated(), self._store.connection() as conn:
            write.record_auxiliary(conn, session_id, task, delta, own_profile(self._store.scope))

    def set_billing_route(self, session_id: SessionId, *, provider: str, base_url: str, billing_mode: Optional[str] = None) -> None:
        with translated(), self._store.connection() as conn:
            write.set_route(conn, session_id, provider, base_url, billing_mode)

    # ── reads ─────────────────────────────────────────────────────────────────

    def recent_route(self, session_id: SessionId) -> Optional[RouteUsage]:
        with translated(), self._store.connection() as conn:
            found = rows(conn, _RECENT_SQL, (session_id,))
        if not found:
            return None
        row = found[0]
        route = BillingRoute(model=row["model"], billing_provider=row["billing_provider"] or None,
                             billing_base_url=row["billing_base_url"] or None, billing_mode=row["billing_mode"] or None)
        return RouteUsage(route=route, api_call_count=int(row["api_call_count"] or 0))

    def usage_totals(self, query: UsageTotalsQuery = UsageTotalsQuery()) -> UsageTotals:
        archived = "" if query.include_archived else " AND COALESCE(archived, 0) = 0"
        with translated(), self._store.connection() as conn:
            row = conn.execute(
                "SELECT COALESCE(SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0)), 0), "
                "COALESCE(SUM(COALESCE(actual_cost_usd, estimated_cost_usd, 0)), 0) FROM sessions "
                f"WHERE parent_session_id IS NULL AND message_count >= %s{archived}", (query.min_message_count,)).fetchone()
        return UsageTotals(tokens=int(row[0] or 0), cost_usd=float(row[1] or 0.0))

    def auxiliary_usage_by_task(self, session_id: SessionId) -> Mapping[str, AuxiliaryTaskUsage]:
        if not session_id:
            return {}
        with translated(), self._store.connection() as conn:
            found = conn.execute(_TASK_SQL, (_lineage_chain(conn, session_id),)).fetchall()
        return {
            row[0]: AuxiliaryTaskUsage(task=row[0], api_call_count=int(row[1]), tokens=TokenCounts(*(int(v) for v in row[2:7])),
                                       estimated_cost_usd=float(row[7]))
            for row in found
        }

    def prompt_cache_clock(self, session_id: SessionId) -> Optional[PromptCacheClockRecord]:
        with translated(), self._store.connection() as conn:
            row = conn.execute(_CLOCK_SQL, (session_id,)).fetchone()
        if row is None:
            return None
        return PromptCacheClockRecord(clock=row[0], last_assistant_at=row[1], generation=int(row[2]))

    def prompt_cache_generation(self, session_id: SessionId) -> int:
        with translated(), self._store.connection() as conn:
            return int(conn.execute(_ARCHIVED_ROWS_SQL, (session_id,)).fetchone()[0])

    # ── queue and barrier ─────────────────────────────────────────────────────

    def queue_usage(self, session_id: SessionId, delta: UsageDelta) -> None:
        try:
            with translated(), self._store.connection() as conn:
                write.apply_delta(conn, session_id, delta, own_profile(self._store.scope))
        except Exception:
            # The writer logs an apply failure and drops the delta; accounting loss never reaches the turn.
            logger.warning("async token accounting: apply failed (session=%s)", session_id, exc_info=True)

    def flush_usage(self, timeout: float = 5.0) -> bool:
        return True


register_repository("usage", PostgresUsageRepository)
