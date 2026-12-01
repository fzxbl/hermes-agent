"""The prune and archive selection SQL: the shared WHERE of every prune verb, over ``sessions s``.

Filters AND together in ``PRUNE_FILTERS`` order, only ended sessions are ever candidates, ``archived`` is tri-state, ``*_like``
are case-insensitive (ASCII-folded) substrings, ``provider`` is compared lower-cased and the rest exactly. Every bound value
is a ``%s`` parameter; no clause carries a literal ``%``.
"""

from __future__ import annotations

import time
from typing import Any, Callable, Optional

from persistence.conversation.sessions import CANONICAL_BOT_CHAT_TITLE

from ..conversation._common import ascii_lower_sql, escape_like, last_active_sql, not_forked_from
from ..conversation._listing_sql import cwd_clause

__all__ = ["LAST_ACTIVE_SQL", "not_pinned_sql", "prune_where"]

LAST_ACTIVE_SQL = last_active_sql("s")
_TOKENS_SQL = "(COALESCE(s.input_tokens, 0) + COALESCE(s.output_tokens, 0))"
_COST_SQL = "COALESCE(s.actual_cost_usd, s.estimated_cost_usd, 0)"
_ASCII_UPPER, _ASCII_LOWER = "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz"
_FOLD = str.maketrans(_ASCII_UPPER, _ASCII_LOWER)
_ORPHAN_REAP = "startup_orphan_reap"

Built = tuple[list[str], list[Any]]


def _one(clause: str, convert: Optional[Callable[[Any], Any]] = None) -> Callable[[Any], Built]:
    return lambda value: ([clause], [convert(value) if convert else value])


def _folded(column: str) -> str:
    """``column`` as ASCII-folded text, NULL read as empty."""
    return ascii_lower_sql(f"COALESCE({column}, '')")


def _like(column: str) -> Callable[[Any], Built]:
    clause = f"{_folded(column)} LIKE %s ESCAPE '\\'"
    return _one(clause, lambda value: f"%{escape_like(value.translate(_FOLD))}%")


def _cwd_prefix(value: str) -> Built:
    clause, params = cwd_clause(value)
    return [clause], params


def _last_active_before(value: float) -> Built:
    # Orphan-swept rows age from the sweep, not old activity, or the next prune deletes them before recovery.
    return ([LAST_ACTIVE_SQL + " < %s", f"(COALESCE(s.end_reason, '') <> '{_ORPHAN_REAP}' OR s.ended_at < %s)"], [value, value])


# (kwarg, applies-when, builder): "notnone" is a numeric or time bound (0 is a real bound), "truthy" an optional text ("" unset).
PRUNE_FILTERS: tuple[tuple[str, str, Callable[[Any], Built]], ...] = (
    ("last_active_before", "notnone", _last_active_before),
    ("last_active_after", "notnone", _one(LAST_ACTIVE_SQL + " >= %s")),
    ("started_before", "notnone", _one("s.started_at < %s")),
    ("started_after", "notnone", _one("s.started_at >= %s")),
    ("source", "truthy", _one("s.source = %s")),
    ("title_like", "truthy", _like("s.title")),
    ("end_reason", "truthy", _one("s.end_reason = %s")),
    ("cwd_prefix", "truthy", _cwd_prefix),
    ("min_messages", "notnone", _one("s.message_count >= %s")),
    ("max_messages", "notnone", _one("s.message_count <= %s")),
    ("model_like", "truthy", _like("s.model")),
    ("provider", "truthy", _one(f"{_folded('s.billing_provider')} = %s", lambda v: v.translate(_FOLD))),
    ("user_id", "truthy", _one("s.user_id = %s")),
    ("chat_id", "truthy", _one("s.chat_id = %s")),
    ("chat_type", "truthy", _one("s.chat_type = %s")),
    ("branch_like", "truthy", _like("s.git_branch")),
    ("min_tokens", "notnone", _one(_TOKENS_SQL + " >= %s")),
    ("max_tokens", "notnone", _one(_TOKENS_SQL + " <= %s")),
    ("min_cost", "notnone", _one(_COST_SQL + " >= %s")),
    ("max_cost", "notnone", _one(_COST_SQL + " <= %s")),
    ("min_tool_calls", "notnone", _one("COALESCE(s.tool_call_count, 0) >= %s")),
    ("max_tool_calls", "notnone", _one("COALESCE(s.tool_call_count, 0) <= %s")),
)
_FILTER_NAMES = frozenset(name for name, _, _ in PRUNE_FILTERS) | {"archived", "include_pinned", "lineage_tips_only", "include_open"}

# Child ``c`` continues compression-ended ``p`` (the compression's own child predicate).
_EDGE = "p.end_reason = 'compression'" + not_forked_from("c", "p.id")


def _continued_ancestors(candidates_where: str) -> str:
    """Compression ancestors of every row ``candidates_where`` (alias ``s``) does not select."""
    return ("WITH RECURSIVE kept(id) AS ("
            " SELECT p.id FROM sessions c JOIN sessions p ON p.id = c.parent_session_id"
            f" WHERE {_EDGE} AND NOT EXISTS (SELECT 1 FROM sessions s WHERE s.id = c.id AND {candidates_where})"
            " UNION"
            " SELECT p.id FROM kept k JOIN sessions c ON c.id = k.id JOIN sessions p ON p.id = c.parent_session_id"
            f" WHERE {_EDGE}) SELECT id FROM kept")


# A pin covers the whole conversation, but a store can hold a pinned segment whose later continuations were published
# unpinned; those still belong to the pinned chat.
_PINNED_TAIL = ("WITH RECURSIVE tail(id) AS ("
                " SELECT c.id FROM sessions c JOIN sessions p ON p.id = c.parent_session_id"
                f" WHERE COALESCE(p.pinned, 0) = 1 AND {_EDGE}"
                " UNION"
                " SELECT c.id FROM tail t JOIN sessions p ON p.id = t.id JOIN sessions c ON c.parent_session_id = p.id"
                f" WHERE {_EDGE}) SELECT id FROM tail")


def not_pinned_sql(alias: str = "s") -> str:
    """The predicate sparing pinned rows and the unpinned continuations a pinned segment covers."""
    return f"COALESCE({alias}.pinned, 0) = 0 AND {alias}.id NOT IN ({_PINNED_TAIL})"


def _filter_where(filters: dict[str, Any]) -> Built:
    if unknown := set(filters) - _FILTER_NAMES:
        raise TypeError(f"unexpected prune filter {min(unknown)!r}")
    clauses = [] if filters.get("include_open") else ["s.ended_at IS NOT NULL"]
    if filters.get("lineage_tips_only"):
        # Bulk archive never retires the canonical Bot Chat, matched by title alone: compression moves the title onto a
        # visible continuation tip. It archives a lineage with its tip, never an ancestor on its own age.
        clauses += ["COALESCE(s.end_reason, '') <> 'compression'", f"COALESCE(s.title, '') <> '{CANONICAL_BOT_CHAT_TITLE}'"]
    params: list[Any] = []
    for name, applies, build in PRUNE_FILTERS:
        value = filters.get(name)
        if (value is not None) if applies == "notnone" else bool(value):
            built_clauses, built_params = build(value)
            clauses += built_clauses
            params += built_params
    if isinstance(filters.get("archived"), bool):
        clauses.append(f"s.archived = {int(filters['archived'])}")
    if not filters.get("include_pinned"):
        clauses.append(not_pinned_sql())
    return " AND ".join(clauses), params


def prune_where(older_than_days: Optional[float], source: Optional[str], filters: dict[str, Any], *, whole_lineages: bool = False) -> Built:
    """The WHERE of a prune selection: the legacy age window becomes ``last_active_before`` unless the criteria set
    ``last_active_before`` or ``started_before``; ``whole_lineages`` keeps a compression ancestor while any continuation
    after it is unmatched (it ages with its conversation)."""
    filters = dict(filters)
    if older_than_days is not None and filters.get("last_active_before") is None and filters.get("started_before") is None:
        if older_than_days < 0:
            raise ValueError(f"older_than_days must be >= 0, got {older_than_days!r}: a negative retention builds a future cutoff that matches every ended session.")
        filters["last_active_before"] = time.time() - older_than_days * 86400
    where, params = _filter_where({**filters, "source": source})
    if not whole_lineages:
        return where, params
    return f"{where} AND s.id NOT IN ({_continued_ancestors(where)})", [*params, *params]
