"""The usage writes of the Postgres backend: one delta's row guard, session counters and attribution row, auxiliary
usage and the stored billing route. Each function runs on the caller's connection inside its transaction.

Integer columns are bound as ``int``; costs are ``double precision``.
"""

from __future__ import annotations

import time
from typing import Optional

import psycopg

from persistence import RetiredSessionError, SessionId
from persistence.conversation.usage import TokenCounts, UsageDelta

from . import _retirement
from ._common import lock_ids

__all__ = ["apply_delta", "ensure_session_row", "record_auxiliary", "set_route"]

_COUNTERS = ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "reasoning_tokens")
_UPSERT_SQL = (
    "INSERT INTO session_model_usage (session_id, model, billing_provider, billing_base_url, billing_mode, task, "
    "api_call_count, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, reasoning_tokens, "
    "estimated_cost_usd, actual_cost_usd, cost_status, cost_source, first_seen, last_seen) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
    "ON CONFLICT (session_id, model, billing_provider, billing_base_url, billing_mode, task) DO UPDATE SET "
    "api_call_count = session_model_usage.api_call_count + EXCLUDED.api_call_count, "
    + ", ".join(f"{c} = session_model_usage.{c} + EXCLUDED.{c}" for c in _COUNTERS)
    + ", estimated_cost_usd = session_model_usage.estimated_cost_usd + EXCLUDED.estimated_cost_usd, "
    "actual_cost_usd = session_model_usage.actual_cost_usd + EXCLUDED.actual_cost_usd, "
    "cost_status = COALESCE(EXCLUDED.cost_status, session_model_usage.cost_status), "
    "cost_source = COALESCE(EXCLUDED.cost_source, session_model_usage.cost_source), last_seen = EXCLUDED.last_seen")
_SESSION_UPDATE_SQL = (
    "UPDATE sessions SET "
    + ", ".join(f"{c} = COALESCE({c}, 0) + %s" for c in _COUNTERS)
    + ", estimated_cost_usd = COALESCE(estimated_cost_usd, 0) + COALESCE(%s::double precision, 0), "
    "actual_cost_usd = CASE WHEN %s::double precision IS NULL THEN actual_cost_usd "
    "ELSE COALESCE(actual_cost_usd, 0) + %s::double precision END, "
    "cost_status = COALESCE(%s::text, cost_status), cost_source = COALESCE(%s::text, cost_source), "
    "pricing_version = COALESCE(%s::text, pricing_version), "
    "billing_provider = COALESCE(billing_provider, %s::text), billing_base_url = COALESCE(billing_base_url, %s::text), "
    "billing_mode = COALESCE(billing_mode, %s::text), model = COALESCE(model, %s::text), "
    "api_call_count = COALESCE(api_call_count, 0) + %s WHERE id = %s")


def _counts(tokens: TokenCounts) -> tuple[int, ...]:
    return tuple(getattr(tokens, name) for name in _COUNTERS)


def ensure_session_row(conn: psycopg.Connection, session_id: str, source: Optional[str], model: Optional[str], owner: Optional[str]) -> None:
    """The row guard: a missing row is inserted with ``source`` (``unknown`` without one) and the store owner's profile, a
    deleted id is refused, an ``unknown`` placeholder takes a real source, and an unset profile or model is filled."""
    lock_ids(conn, [session_id])
    if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,)).fetchone() is None:
        if _retirement.is_retired(conn, session_id):
            raise RetiredSessionError(SessionId(session_id), "not_found")
        conn.execute("INSERT INTO sessions (id, source, created_source, model, profile_name, started_at) "
                     "VALUES (%s, %s, %s, %s, %s, %s)", (session_id, source or "unknown", source or "unknown", model, owner, time.time()))
        return
    conn.execute(
        "UPDATE sessions SET created_source = CASE WHEN source = 'unknown' AND %s::text IS NOT NULL THEN %s::text "
        "ELSE created_source END, source = CASE WHEN source = 'unknown' THEN COALESCE(%s::text, 'unknown') ELSE source END, "
        "model = COALESCE(model, %s::text), profile_name = COALESCE(profile_name, %s::text) WHERE id = %s",
        (source, source, source, model, owner, session_id))


def _attribute(conn: psycopg.Connection, session_id: str, task: str, delta: UsageDelta) -> None:
    """The attribution row of one delta; a main-loop row's missing route fields come from the session row, a task row's stay unknown."""
    route = delta.route
    stored = None if task else conn.execute(
        "SELECT model, billing_provider, billing_base_url, billing_mode FROM sessions WHERE id = %s", (session_id,)).fetchone()
    inherited = stored or (None, None, None, None)
    fields = (route.model, route.billing_provider, route.billing_base_url, route.billing_mode) if route else (None,) * 4
    model, provider, base_url, mode = (given or kept for given, kept in zip(fields, inherited, strict=True))
    now = time.time()
    conn.execute(_UPSERT_SQL, (
        session_id, model or "unknown", provider or "", base_url or "", mode or "", task, delta.api_call_count, *_counts(delta.tokens),
        float(delta.estimated_cost_usd or 0.0), float(delta.actual_cost_usd or 0.0), delta.cost_status, delta.cost_source, now, now))


def _has_usage(delta: UsageDelta) -> bool:
    return delta.api_call_count > 0 or delta.tokens != TokenCounts() or bool(delta.estimated_cost_usd)


def apply_delta(conn: psycopg.Connection, session_id: str, delta: UsageDelta, owner: Optional[str]) -> None:
    """One delta: the row guard, the session counters and route fill, the prompt-cache clock and the attribution row."""
    route = delta.route
    ensure_session_row(conn, session_id, delta.source, route.model if route else None, owner)
    has_usage = _has_usage(delta)
    accounted = has_usage or bool(delta.actual_cost_usd)
    current = conn.execute("SELECT model, billing_provider, api_call_count FROM sessions WHERE id = %s FOR UPDATE", (session_id,)).fetchone()
    # The first accounted main-loop delta is the authoritative route: it replaces the one the session was created with.
    if (accounted and route is not None and not delta.task and not (current[2] or 0) and route.model and route.billing_provider
            and (current[0] != route.model or current[1] != route.billing_provider)):
        conn.execute("UPDATE sessions SET model = %s, billing_provider = %s, billing_base_url = %s, billing_mode = %s WHERE id = %s",
                     (route.model, route.billing_provider, route.billing_base_url, route.billing_mode, session_id))
    fill = (route.billing_provider, route.billing_base_url, route.billing_mode, route.model) if route and accounted else (None,) * 4
    conn.execute(_SESSION_UPDATE_SQL, (
        *_counts(delta.tokens), delta.estimated_cost_usd, delta.actual_cost_usd, delta.actual_cost_usd, delta.cost_status,
        delta.cost_source, delta.pricing_version, *fill, delta.api_call_count, session_id))
    if delta.prompt_cache_clock is not None:
        conn.execute("UPDATE sessions SET prompt_cache_clock = %s WHERE id = %s", (delta.prompt_cache_clock, session_id))
    if has_usage:
        _attribute(conn, session_id, delta.task, delta)


def record_auxiliary(conn: psycopg.Connection, session_id: str, task: str, delta: UsageDelta, owner: Optional[str]) -> None:
    """An auxiliary call's attribution row only; the session counters and route stay untouched."""
    ensure_session_row(conn, session_id, None, None, owner)
    _attribute(conn, session_id, task, delta)


def set_route(conn: psycopg.Connection, session_id: str, provider: str, base_url: str, billing_mode: Optional[str]) -> None:
    conn.execute("UPDATE sessions SET billing_provider = %s, billing_base_url = %s, billing_mode = COALESCE(%s::text, billing_mode) "
                 "WHERE id = %s", (provider, base_url, billing_mode, session_id))
