"""The latency-bounded recent browse (``RecentBrowse``): the most recently active conversations, each projected to its
freshest live compression tip.

A small candidate set is preselected from the durable activity stamp, resolved across the compression ancestry and chains,
and only then hydrated. Both lineage walks stop at a total-row ceiling, so a corrupt cycle or a deep branching lineage cannot
defeat the bound; a lineage the ceiling cuts before a terminal root or tip is omitted, not expanded.
"""

from __future__ import annotations

import time
from typing import Any, Optional

import psycopg
from psycopg import errors

from persistence import SessionId
from persistence.conversation.sessions import RecentBrowseQuery, RecentSessionEntry, RecentBrowseTimeout

from .._backend import PostgresStore
from .._errors import translated
from ._common import LISTABLE_CHILD, last_active_sql, marker, rows
from ._previews import previews

__all__ = ["RecentBrowse"]

# A compression continuation is an implementation edge, unlike /new reset and /branch children, which are independent
# conversations; the same predicate runs in both directions.
_EDGE = (f"parent.end_reason = 'compression' AND child.parent_session_id = parent.id AND {marker('child.model_config', '_branched_from')} IS NULL "
         f"AND {marker('child.model_config', '_delegate_from')} IS NULL AND COALESCE(child.source, '') <> 'tool'")
_PARENTS_SQL = f"SELECT child.id AS child_id, parent.id AS parent_id FROM sessions child JOIN sessions parent ON {_EDGE} WHERE child.id = ANY(%s)"
_CHILDREN_SQL = f"SELECT parent.id AS parent_id, child.id AS child_id FROM sessions parent JOIN sessions child ON {_EDGE} WHERE parent.id = ANY(%s)"
_HAS_CHILD_SQL = f"SELECT DISTINCT parent.id FROM sessions parent JOIN sessions child ON {_EDGE} WHERE parent.id = ANY(%s)"


class RecentBrowse:
    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def browse(self, query: RecentBrowseQuery) -> tuple[RecentSessionEntry, ...]:
        deadline = time.monotonic() + query.timeout_seconds
        failure = RecentBrowseTimeout(f"recent-session browse exceeded {query.timeout_seconds:g}s deadline")

        def check() -> None:
            if time.monotonic() >= deadline:
                raise failure
        try:
            with translated(), self._store.connection() as conn:
                conn.execute("SELECT set_config('statement_timeout', %s, true)", (f"{max(1, int(query.timeout_seconds * 1000))}ms",))
                return self._browse(conn, query, check)
        except errors.QueryCanceled as exc:
            raise failure from exc

    def _browse(self, conn: psycopg.Connection, query: RecentBrowseQuery, check: Any) -> tuple[RecentSessionEntry, ...]:
        candidates = self._candidates(conn, query)
        check()
        roots = self._roots(conn, candidates, query.lineage_limit)
        check()
        tips = self._best_tips(conn, roots, query.lineage_limit)
        check()
        ranked = self._ranked(conn, tips, query.limit)
        check()
        shaped = previews(conn, [row["tip_id"] for row in ranked])
        return tuple(RecentSessionEntry(
            session_id=SessionId(row["tip_id"]), source=row["source"] or "", model=row["model"], title=row["title"],
            started_at=float(row["started_at"] or 0.0), ended_at=row["ended_at"], end_reason=row["end_reason"],
            message_count=row["message_count"], tool_call_count=row["tool_call_count"],
            last_active=None if row["activity"] is None else float(row["activity"]), preview=shaped[row["tip_id"]],
            lineage_root_id=SessionId(row["root_id"]) if row["root_id"] != row["tip_id"] else None, unread=False) for row in ranked)

    @staticmethod
    def _candidates(conn: psycopg.Connection, query: RecentBrowseQuery) -> list[str]:
        where = ["s.archived = 0", "s.hidden = 0", f"{marker('s.model_config', '_delegate_from')} IS NULL"]
        params: list[Any] = []
        if query.exclude_sources:
            where.append("s.source <> ALL(%s)")
            params.append(list(query.exclude_sources))
        if query.user_id is not None:  # an empty owner matches no row; the filter precedes the candidate bound
            where.append("s.user_id = %s AND s.user_id <> ''")
            params.append(query.user_id)
        return [r[0] for r in conn.execute(
            f"SELECT s.id FROM sessions s WHERE {' AND '.join(where)} ORDER BY COALESCE(s.last_activity_at, s.started_at) DESC, "
            "s.started_at DESC, s.id DESC LIMIT %s", (*params, query.candidate_limit)).fetchall()]

    @staticmethod
    def _roots(conn: psycopg.Connection, candidates: list[str], ceiling: int) -> list[str]:
        """The logical roots of the candidates: each walked up its compression parents within ``ceiling`` rows."""
        pairs = {(sid, sid) for sid in candidates}
        frontier = {(sid, sid) for sid in candidates}
        while frontier and len(pairs) < ceiling:
            parents = {r[0]: r[1] for r in conn.execute(_PARENTS_SQL, ([cur for _, cur in frontier],)).fetchall()}
            frontier = {(cand, parents[cur]) for cand, cur in frontier if cur in parents and (cand, parents[cur]) not in pairs}
            room = ceiling - len(pairs)
            frontier = set(sorted(frontier)[:room])
            pairs |= frontier
        reached = sorted({cur for _, cur in pairs})
        with_parent = {r[0] for r in conn.execute(_PARENTS_SQL, (reached,)).fetchall()}
        return [sid for sid in reached if sid not in with_parent]

    @staticmethod
    def _best_tips(conn: psycopg.Connection, roots: list[str], ceiling: int) -> dict[str, tuple[Optional[float], str]]:
        """``{root: (activity, tip id)}`` of each root's freshest tip, the chain walked forward within ``ceiling`` rows."""
        pairs = {(sid, sid) for sid in roots}
        frontier = set(pairs)
        while frontier and len(pairs) < ceiling:
            children = conn.execute(_CHILDREN_SQL, ([cur for _, cur in frontier],)).fetchall()
            by_parent: dict[str, list[str]] = {}
            for parent, child in children:
                by_parent.setdefault(parent, []).append(child)
            frontier = {(root, child) for root, cur in frontier for child in by_parent.get(cur, ()) if (root, child) not in pairs}
            frontier = set(sorted(frontier)[:ceiling - len(pairs)])
            pairs |= frontier
        visited = sorted({cur for _, cur in pairs})
        inner = {r[0] for r in conn.execute(_HAS_CHILD_SQL, (visited,)).fetchall()}
        activity = {r["id"]: r["activity"] for r in rows(
            conn, f"SELECT cs.id, {last_active_sql('cs')} AS activity FROM sessions cs WHERE cs.id = ANY(%s)", (visited,))}
        best: dict[str, tuple[Optional[float], str]] = {}
        for root, cur in pairs:
            if cur in inner:
                continue
            key = (activity.get(cur), cur)
            current = best.get(root)
            if current is None or (key[0] is not None, key[0] or 0.0, key[1]) > (current[0] is not None, current[0] or 0.0, current[1]):
                best[root] = key
        return best

    @staticmethod
    def _ranked(conn: psycopg.Connection, tips: dict[str, tuple[Optional[float], str]], limit: int) -> list[dict[str, Any]]:
        """The listable roots with their tips, freshest first."""
        if not tips:
            return []
        listable = {r["id"]: r for r in rows(
            conn, "SELECT s.id, s.started_at, s.title FROM sessions s WHERE s.id = ANY(%s) AND s.archived = 0 AND s.hidden = 0 "
                  f"AND {LISTABLE_CHILD} AND {marker('s.model_config', '_delegate_from')} IS NULL", (list(tips),))}
        tip_rows = {r["id"]: r for r in rows(
            conn, "SELECT id, source, model, ended_at, end_reason, message_count, tool_call_count, title FROM sessions WHERE id = ANY(%s)",
            ([tip for _, tip in tips.values()],))}
        chosen = []
        for root_id, root in listable.items():
            activity, tip_id = tips[root_id]
            tip = tip_rows[tip_id]
            chosen.append({**tip, "root_id": root_id, "tip_id": tip_id, "activity": activity, "started_at": root["started_at"],
                           "title": tip["title"] if tip["title"] is not None else root["title"]})
        chosen.sort(key=lambda r: (r["activity"] is not None, r["activity"] or 0.0, r["started_at"], r["tip_id"]), reverse=True)
        return chosen[:limit]
