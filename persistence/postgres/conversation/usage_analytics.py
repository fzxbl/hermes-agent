"""``UsageAnalytics`` on Postgres: the dashboard's usage and model reads and the insights reads, one statement each, rows as
fresh dicts.

Aggregates follow SQL, as the contract states. ``SUM`` of a ``bigint`` column is cast back to ``bigint`` and ``AVG`` to
``double precision``, so a count or a sum reads as an ``int`` and an average as a ``float`` (a bare ``SUM`` is ``numeric``).
The daily grouping runs in Python: the calendar day is the process timezone's, which the server cannot know.
"""

from __future__ import annotations

import time
from typing import Any, Optional

from persistence.core.identity import JsonValue

from .._backend import PostgresStore, register_repository
from .._errors import translated
from ._common import rows

__all__ = ["PostgresUsageAnalytics"]

_Row = dict[str, JsonValue]


def _sum(column: str, alias: str) -> str:
    return f"SUM({column})::bigint AS {alias}"



_VOLUME = "SUM({a}input_tokens)::bigint + SUM({a}output_tokens)::bigint DESC NULLS LAST"
_TOKEN_SUMS = ", ".join(_sum("{a}" + name, name) for name in ("input_tokens", "output_tokens", "cache_read_tokens", "reasoning_tokens"))
_COSTS = ("COALESCE(SUM({a}estimated_cost_usd), 0)::double precision AS estimated_cost, "
          "COALESCE(SUM({a}actual_cost_usd), 0)::double precision AS actual_cost")
_CALLS = "SUM(COALESCE({a}api_call_count, 0))::bigint AS api_calls"
_AVG = "AVG({a}input_tokens + {a}output_tokens)::double precision AS avg_tokens_per_session"
_MODEL_ROUTE = "model IS NOT NULL AND model <> ''"
_SESSION_COLUMNS = (
    "id, source, model, started_at, ended_at, message_count, tool_call_count, input_tokens, output_tokens, cache_read_tokens, "
    "cache_write_tokens, billing_provider, billing_base_url, billing_mode, estimated_cost_usd, actual_cost_usd, cost_status, "
    "cost_source, api_call_count")
_TOTALS_COLUMNS = (
    "SUM(input_tokens)::bigint AS total_input, SUM(output_tokens)::bigint AS total_output, "
    "SUM(cache_read_tokens)::bigint AS total_cache_read, SUM(reasoning_tokens)::bigint AS total_reasoning, "
    "COALESCE(SUM(estimated_cost_usd), 0)::double precision AS total_estimated_cost, "
    "COALESCE(SUM(actual_cost_usd), 0)::double precision AS total_actual_cost, COUNT(*) AS total_sessions, "
    "SUM(COALESCE(api_call_count, 0))::bigint AS total_api_calls")
_USAGE_ROW = ", ".join(("u.session_id", "u.model", "u.billing_provider", "u.billing_base_url", "u.api_call_count", "u.input_tokens",
                        "u.output_tokens", "u.cache_read_tokens", "u.cache_write_tokens", "u.reasoning_tokens",
                        "u.estimated_cost_usd", "u.actual_cost_usd", "u.cost_status", "u.cost_source", "u.billing_mode"))
_DAILY_FIELDS = ("input_tokens", "output_tokens", "cache_read_tokens", "reasoning_tokens")


def _of(template: str, a: str = "") -> str:
    return template.format(a=a)


def _present_sum(values: list[Any]) -> Any:
    present = [value for value in values if value is not None]
    return sum(present) if present else None


class PostgresUsageAnalytics:
    """Usage analytics of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def _read(self, sql: str, params: tuple[Any, ...]) -> list[_Row]:
        with translated(), self._store.connection() as conn:
            return rows(conn, sql, params)

    @staticmethod
    def _window(source: Optional[str], *, alias: str = "s") -> tuple[str, tuple[Any, ...]]:
        """The insights window: sessions started at or after the cutoff, with a source that source or a ``local`` row it created."""
        if not source:
            return f"{alias}.started_at >= %s", ()
        return (f"{alias}.started_at >= %s AND ({alias}.source = %s OR ({alias}.source = 'local' AND {alias}.created_source = %s))",
                (source, source))

    def _windowed(self, select: str, tail: str, started_since: float, source: Optional[str]) -> list[_Row]:
        clause, extra = self._window(source)
        return self._read(f"{select} WHERE {clause}{tail}", (started_since, *extra))

    # ── dashboard reads ───────────────────────────────────────────────────────

    def daily_usage(self, *, started_after: float) -> list[_Row]:
        found = self._read(
            "SELECT started_at, input_tokens, output_tokens, cache_read_tokens, reasoning_tokens, estimated_cost_usd, "
            "actual_cost_usd, COALESCE(api_call_count, 0) AS api_call_count FROM sessions WHERE started_at > %s", (started_after,))
        days: dict[str, list[_Row]] = {}
        for row in found:
            days.setdefault(time.strftime("%Y-%m-%d", time.localtime(row["started_at"])), []).append(row)
        return [
            {"day": day, **{name: _present_sum([r[name] for r in group]) for name in _DAILY_FIELDS},
             "estimated_cost": _present_sum([r["estimated_cost_usd"] for r in group]) or 0,
             "actual_cost": _present_sum([r["actual_cost_usd"] for r in group]) or 0,
             "sessions": len(group), "api_calls": _present_sum([r["api_call_count"] for r in group])}
            for day, group in sorted(days.items())
        ]

    def session_usage_by_model(self, *, started_after: float) -> list[_Row]:
        return self._read(
            f"SELECT model, {_sum('input_tokens', 'input_tokens')}, {_sum('output_tokens', 'output_tokens')}, "
            "COALESCE(SUM(estimated_cost_usd), 0)::double precision AS estimated_cost, COUNT(*) AS sessions, "
            f"{_of(_CALLS)} FROM sessions WHERE started_at > %s AND model IS NOT NULL GROUP BY model ORDER BY {_of(_VOLUME)}",
            (started_after,))

    def session_usage_totals(self, *, started_after: float, model_rows_only: bool = False) -> _Row:
        extra = f" AND {_MODEL_ROUTE}" if model_rows_only else ""
        return self._read(f"SELECT {_TOTALS_COLUMNS} FROM sessions WHERE started_at > %s{extra}", (started_after,))[0]

    def session_usage_by_route(self, *, started_after: float) -> list[_Row]:
        return self._read(
            f"SELECT model, billing_provider, {_of(_TOKEN_SUMS)}, {_of(_COSTS)}, COUNT(*) AS sessions, {_of(_CALLS)}, "
            f"SUM(tool_call_count)::bigint AS tool_calls, MAX(started_at) AS last_used_at, {_of(_AVG)} FROM sessions "
            f"WHERE started_at > %s AND {_MODEL_ROUTE} GROUP BY model, billing_provider ORDER BY {_of(_VOLUME)}", (started_after,))

    def session_tool_calls_by_route(self, *, started_after: float) -> list[_Row]:
        return self._read(
            "SELECT model, billing_provider, SUM(COALESCE(tool_call_count, 0))::bigint AS tool_calls FROM sessions "
            f"WHERE started_at > %s AND {_MODEL_ROUTE} GROUP BY model, billing_provider", (started_after,))

    def call_usage_by_route(self, *, started_after: float) -> list[_Row]:
        return self._read(
            f"SELECT u.model, u.billing_provider, {_of(_TOKEN_SUMS, 'u.')}, {_of(_COSTS, 'u.')}, "
            f"COUNT(DISTINCT u.session_id) AS sessions, {_of(_CALLS, 'u.')}, MAX(u.last_seen) AS last_used_at, {_of(_AVG, 'u.')} "
            "FROM session_model_usage u JOIN sessions s ON s.id = u.session_id WHERE s.started_at > %s AND u.model IS NOT NULL "
            f"AND u.model <> '' AND u.task = '' GROUP BY u.model, u.billing_provider ORDER BY {_of(_VOLUME, 'u.')}", (started_after,))

    def auxiliary_usage_by_model_task(self, *, started_after: float) -> list[_Row]:
        return self._read(
            f"SELECT u.model, u.task, u.billing_provider, {_of(_TOKEN_SUMS, 'u.')}, "
            "COALESCE(SUM(u.estimated_cost_usd), 0)::double precision AS estimated_cost, "
            f"COUNT(DISTINCT u.session_id) AS sessions, {_of(_CALLS, 'u.')}, MAX(u.last_seen) AS last_used_at "
            "FROM session_model_usage u JOIN sessions s ON s.id = u.session_id WHERE s.started_at > %s AND u.task <> '' "
            f"GROUP BY u.model, u.task, u.billing_provider ORDER BY {_of(_VOLUME, 'u.')}", (started_after,))

    # ── insights reads ────────────────────────────────────────────────────────

    def insight_sessions(self, *, started_since: float, source: Optional[str] = None) -> list[_Row]:
        return self._windowed(f"SELECT {_SESSION_COLUMNS} FROM sessions s", " ORDER BY s.started_at DESC", started_since, source)

    def insight_tool_result_counts(self, *, started_since: float, source: Optional[str] = None) -> list[_Row]:
        return self._windowed(
            "SELECT m.session_id, m.tool_name, COUNT(*) AS count FROM messages m JOIN sessions s ON s.id = m.session_id",
            " AND m.role = 'tool' AND m.tool_name IS NOT NULL GROUP BY m.session_id, m.tool_name", started_since, source)

    def insight_tool_call_payloads(self, *, started_since: float, source: Optional[str] = None) -> list[_Row]:
        return self._windowed("SELECT m.session_id, m.tool_calls FROM messages m JOIN sessions s ON s.id = m.session_id",
                              " AND m.role = 'assistant' AND m.tool_calls IS NOT NULL", started_since, source)

    def insight_skill_call_payloads(self, *, started_since: float, source: Optional[str] = None) -> list[_Row]:
        return self._windowed(
            "SELECT m.tool_calls, m.timestamp FROM messages m JOIN sessions s ON s.id = m.session_id",
            " AND m.role = 'assistant' AND m.tool_calls IS NOT NULL "
            "AND (strpos(m.tool_calls, 'skill_view') > 0 OR strpos(m.tool_calls, 'skill_manage') > 0)", started_since, source)

    def insight_message_stats(self, *, started_since: float, source: Optional[str] = None) -> _Row:
        return self._windowed(
            "SELECT COUNT(*) AS total_messages, "
            + ", ".join(f"SUM(CASE WHEN m.role = '{role}' THEN 1 ELSE 0 END)::bigint AS {role}_messages"
                        for role in ("user", "assistant", "tool"))
            + " FROM messages m JOIN sessions s ON s.id = m.session_id", "", started_since, source)[0]

    def insight_model_usage(self, *, started_since: float, source: Optional[str] = None) -> list[_Row]:
        return self._windowed(f"SELECT {_USAGE_ROW} FROM session_model_usage u JOIN sessions s ON s.id = u.session_id", "",
                              started_since, source)


register_repository("usage_analytics", PostgresUsageAnalytics)
