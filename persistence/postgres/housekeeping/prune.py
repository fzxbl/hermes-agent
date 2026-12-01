"""The prune half of ``SessionMaintenance`` on Postgres: the prune selection and delete, the ghost and orphan sweeps and the idle archive.

Every writing verb is one transaction that takes the per-session advisory locks of its victims before it re-reads the
selection, so two contenders delete or end each row exactly once. Post-commit effects of a delete (the delete hook, retired
media, transcript files) are not run here: callers run them over the ids ``prune_sessions`` and ``prune_empty_ghost_sessions``
return.
"""

from __future__ import annotations

import time
from dataclasses import asdict
from typing import Any, Optional

from persistence.conversation.sessions import CANONICAL_BOT_CHAT_TITLE
from persistence.core.identity import SessionId
from persistence.housekeeping.maintenance import PruneCandidate, PruneCriteria, PruneReclaimEstimate, PruneResult

from .._backend import PostgresStore
from .._errors import translated
from ..conversation import _retirement
from ..conversation._common import ids_of, last_active_sql, lock_ids, touch_prompts
from ..conversation._guards import guarded_ids
from ..conversation.sessions_delete import _remove_rows
from ..conversation.sessions_titles_config import _set_lineage
from ._prune_filters import LAST_ACTIVE_SQL, not_pinned_sql, prune_where
from ._tombstones import prune_retired_tombstones

__all__ = ["PruneVerbs"]

_GHOST_SOURCE = "tui"
_GHOST_MIN_AGE_S = 86400
_ENDED_GUARD = "s.ended_at IS NOT NULL"
_ORPHAN_REAP = "startup_orphan_reap"
_AUTO_ARCHIVE = ", auto_archived = CASE WHEN archived = 0 THEN 1 ELSE auto_archived END"


class PruneVerbs:
    """Prune, sweep, count and archive verbs over the bound profile's ``sessions``."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # ── prune and sweeps ──

    def prune_sessions(self, older_than_days: Optional[float] = 90, source: Optional[str] = None, *,
                       criteria: PruneCriteria = PruneCriteria(), exclude_active_write_guards: bool = False,
                       media_root: str) -> PruneResult:
        filters = asdict(criteria)
        if filters.get("include_open"):
            # Deletion is not reversible, so the ended-session guard is structural here: the archive-only escape hatch
            # must never reach the delete path.
            raise ValueError("prune_sessions() never deletes open sessions: include_open is archive-only")
        where, params = prune_where(older_than_days, source, filters, whole_lineages=True)
        with translated(), self._store.connection() as conn:
            candidates = sorted(row[0] for row in conn.execute(f"SELECT s.id FROM sessions s WHERE {where}", params).fetchall())
            lock_ids(conn, candidates)
            held = [row[0] for row in conn.execute(f"SELECT s.id FROM sessions s WHERE {where} AND s.id = ANY(%s)", [*params, candidates]).fetchall()]
            if exclude_active_write_guards:
                held = [sid for sid in held if sid not in guarded_ids(conn, held)]
            removed = _retirement.retire_prunable(conn, sorted(held), media_root=media_root)
            prune_retired_tombstones(conn)  # every prune pass also reclaims expired deletion tombstones
            if removed:
                _remove_rows(conn, removed)
                touch_prompts(conn)
        return PruneResult(count=len(removed), deleted_ids=ids_of(removed))

    def prune_empty_ghost_sessions(self, *, media_root: str) -> tuple[SessionId, ...]:
        ghost = ("source = %s AND title IS NULL AND ended_at IS NOT NULL AND started_at < %s "
                 "AND NOT EXISTS (SELECT 1 FROM messages WHERE messages.session_id = sessions.id)")
        params = (_GHOST_SOURCE, time.time() - _GHOST_MIN_AGE_S)
        with translated(), self._store.connection() as conn:
            candidates = sorted(row[0] for row in conn.execute(f"SELECT id FROM sessions WHERE {ghost}", params).fetchall())
            lock_ids(conn, candidates)
            held = [row[0] for row in conn.execute(f"SELECT id FROM sessions WHERE {ghost} AND id = ANY(%s)", (*params, candidates)).fetchall()]
            removed = _retirement.retire_prunable(conn, sorted(held), media_root=media_root)
            if removed:
                _remove_rows(conn, removed)
                touch_prompts(conn)
        return ids_of(removed)

    def sweep_orphaned_sessions(
        self, *, max_idle_seconds: float, sources: tuple[str, ...] = ("tui", "desktop", "subagent"),
        exclude_ids: tuple[str, ...] = (), exclude_pinned: bool = False,
        heartbeat_staleness_seconds: Optional[float] = None,
        heartbeat_ownership_grace_seconds: Optional[float] = None, respect_gateway_heartbeats: bool = True,
    ) -> tuple[SessionId, ...]:
        wanted = [source for source in sources if source]
        if max_idle_seconds <= 0 or not wanted:
            return ()
        staleness = heartbeat_staleness_seconds if heartbeat_staleness_seconds and heartbeat_staleness_seconds > 0 else max_idle_seconds * 2
        grace = heartbeat_ownership_grace_seconds if heartbeat_ownership_grace_seconds is not None and heartbeat_ownership_grace_seconds >= 0 else staleness
        now = time.time()
        cutoff = now - max_idle_seconds
        scope = " AND source = ANY(%s)"
        scope_params: list[Any] = [wanted]
        if exclude_pinned:
            scope += f" AND {not_pinned_sql('sessions')}"
        scope += f" AND started_at < %s AND {last_active_sql('sessions')} < %s"
        scope_params += [cutoff, cutoff]
        if respect_gateway_heartbeats:
            scope += (" AND NOT EXISTS (SELECT 1 FROM gateway_heartbeats h WHERE h.last_heartbeat >= %s"
                      " AND h.started_at <= sessions.started_at + %s)")
            scope_params += [now - staleness, grace]
        excluded = {str(sid) for sid in exclude_ids if sid}
        with translated(), self._store.connection() as conn:
            found = sorted(row[0] for row in conn.execute(f"SELECT id FROM sessions WHERE ended_at IS NULL{scope}", scope_params).fetchall())
            lock_ids(conn, found)
            victims = [sid for sid in found if sid not in excluded]
            victims = [sid for sid in victims if sid not in guarded_ids(conn, victims)]
            if not victims:
                return ()
            # Re-apply every predicate under the locks: a contender that ended a row first leaves it out of the RETURNING.
            ended = conn.execute(
                f"UPDATE sessions SET ended_at = %s, end_reason = '{_ORPHAN_REAP}' WHERE id = ANY(%s) AND ended_at IS NULL{scope} RETURNING id",
                [time.time(), victims, *scope_params]).fetchall()
        return ids_of(sorted(row[0] for row in ended))

    # ── selection reads ──

    def list_prune_candidates(self, older_than_days: Optional[float] = None, source: Optional[str] = None, *,
                              criteria: PruneCriteria = PruneCriteria(), whole_lineages: bool = False) -> tuple[PruneCandidate, ...]:
        where, params = prune_where(older_than_days, source, asdict(criteria), whole_lineages=whole_lineages)
        with translated(), self._store.connection() as conn:
            found = conn.execute(
                f"SELECT s.id, s.source, s.title, s.model, s.started_at, {LAST_ACTIVE_SQL} AS last_active, s.ended_at, s.message_count, s.archived "
                f"FROM sessions s WHERE {where} ORDER BY last_active ASC NULLS FIRST, s.started_at ASC", params).fetchall()
        return tuple(PruneCandidate(session_id=SessionId(row[0]), source=row[1], title=row[2], model=row[3], started_at=row[4],
                                    last_active=row[5], ended_at=row[6], message_count=row[7], archived=row[8]) for row in found)

    def count_prune_matches(self, older_than_days: Optional[float] = None, source: Optional[str] = None, *,
                            criteria: PruneCriteria = PruneCriteria(), pinned_only: bool = False) -> int:
        filters = asdict(criteria)
        if pinned_only:
            filters["include_pinned"] = True
        where, params = prune_where(older_than_days, source, filters)
        if pinned_only:
            where += " AND COALESCE(s.pinned, 0) = 1"
        with translated(), self._store.connection() as conn:
            return int(conn.execute(f"SELECT COUNT(*) FROM sessions s WHERE {where}", params).fetchone()[0])

    def count_open_prune_matches(self, older_than_days: Optional[float] = None, source: Optional[str] = None, *,
                                 criteria: PruneCriteria = PruneCriteria()) -> int:
        filters = asdict(criteria)
        if filters.get("include_open"):
            return 0
        where, params = prune_where(older_than_days, source, filters)
        if not where.startswith(_ENDED_GUARD):
            raise RuntimeError("prune filter lost its ended-session safety guard")
        with translated(), self._store.connection() as conn:
            return int(conn.execute(f"SELECT COUNT(*) FROM sessions s WHERE s.ended_at IS NULL{where[len(_ENDED_GUARD):]}", params).fetchone()[0])

    def prune_reclaim_estimate(self, older_than_days: Optional[float], source: Optional[str] = None, *,
                               criteria: PruneCriteria = PruneCriteria(), whole_lineages: bool = True,
                               measure_total_bytes: bool = True) -> PruneReclaimEstimate:
        where, params = prune_where(older_than_days, source, asdict(criteria), whole_lineages=whole_lineages)
        prunable_bytes, total_bytes = 0, None
        with translated(), self._store.connection() as conn:
            prunable, total = conn.execute(f"SELECT (SELECT COUNT(*) FROM sessions s WHERE {where}), (SELECT COUNT(*) FROM sessions)", params).fetchone()
            if prunable:
                # Weight by stored bytes, not message_count: old messages are far smaller than recent ones, and
                # message_count skips the soft-archived rows a prune also deletes.
                prunable_bytes = conn.execute(
                    f"SELECT COALESCE(SUM(pg_column_size(m)), 0) FROM messages m WHERE m.session_id IN (SELECT s.id FROM sessions s WHERE {where})",
                    params).fetchone()[0]
                if measure_total_bytes:
                    total_bytes = conn.execute("SELECT COALESCE(SUM(pg_column_size(m)), 0) FROM messages m").fetchone()[0]
        return PruneReclaimEstimate(prunable=int(prunable), total=int(total), prunable_bytes=int(prunable_bytes),
                                    total_bytes=None if total_bytes is None else int(total_bytes))

    # ── the idle archive ──

    def list_idle_archive_candidates(self, idle_days: float, *, exclude_pinned: bool = True) -> tuple[SessionId, ...]:
        if idle_days is None or idle_days < 0:
            return ()
        cutoff = time.time() - float(idle_days) * 86400.0
        pin_clause = f"AND {not_pinned_sql()}" if exclude_pinned else ""
        with translated(), self._store.connection() as conn:
            found = conn.execute(
                f"SELECT s.id FROM sessions s WHERE s.archived = 0 AND COALESCE(s.end_reason, '') <> 'compression' {pin_clause} "
                f"AND NOT (COALESCE(s.hidden, 0) <> 0 AND COALESCE(s.title, '') = %s) AND {LAST_ACTIVE_SQL} < %s ORDER BY s.started_at ASC",
                (CANONICAL_BOT_CHAT_TITLE, cutoff)).fetchall()
        return ids_of(row[0] for row in found)

    def auto_archive_lineage(self, session_id: SessionId) -> bool:
        # A row already archived keeps its provenance, so a deliberately archived ancestor is never relabelled as
        # sweep-owned (every SET expression reads the pre-update row).
        with translated(), self._store.connection() as conn:
            return bool(_set_lineage(conn, "archived", session_id, 1, _AUTO_ARCHIVE))
