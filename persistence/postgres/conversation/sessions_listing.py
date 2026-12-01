"""Listings, counts and multi-row reads of the Postgres session repository (``SessionListing``).

A listing page is ranked and cut on ids alone; only its rows then pay for the projection (the resolved prompt, the preview,
the recency). Compression roots surface their live tips, and a local reset lineage is one row.
"""

from __future__ import annotations

import time
from typing import Any, Mapping, Optional, Sequence

import psycopg

from persistence import PermanentStoreError, SessionId
from persistence.authority.vocabulary import OwnerRule
from persistence.gateway.routing import TOPIC_SCHEMA_META_KEY
from persistence.conversation.sessions import (
    ERROR_FINISH_REASONS, INTERNAL_LISTING_SOURCES, LOCAL_CHAT_PREFIX, SKILL_SCAFFOLD_PREFIX, AUTO_LOAD_SCAFFOLD_PREFIX,
    CronRunEntry, CronRunIdentity, LiveListingFacts, LiveListingRow, PendingAdmissionRef, RecentBrowseQuery,
    RecentBrowseTimeout, RecentSessionEntry, RosterSession, RosterSessions, RosterWorker, SessionCountQuery, SessionCwdUsage,
    SessionFacetEntry, SessionLifecycleStatus, SessionListEntry, SessionListRow, SessionOrder, SessionQuery,
    SessionRecencyEntry, SkillScaffoldedSession, SessionWindow,
)
from session_rules.legacy_local import same_owner

from .._backend import PostgresStore
from .._errors import translated
from . import _cron
from ._common import (
    CONTINUATION_EDGE, LISTABLE_CHILD, ascii_lower_sql, chain_ids, ids_of, last_active_sql, marker, one, rows,
    session_record,
)
from ._listing_sql import (
    LAUNCH_STUB_FILTER, chain_search_where, entry_of, filter_where, local_lineage_index, rich_rows, session_unread,
    source_clause, superseded_clause, where_sql, workspace_clause,
)
from ._previews import first_user_contents, preview_of, previews
from ._retirement import POLICY_PREFIX
from ._recent import RecentBrowse

__all__ = ["SessionListing"]

_TIP_FIELDS = ("id", "ended_at", "end_reason", "message_count", "tool_call_count", "title", "last_active", "preview", "model",
               "system_prompt", "cwd", "git_branch", "git_repo_root")
_LEGACY_LOCAL_PREFIX = "gateway.local_legacy.v1:"
_STATUS = SessionLifecycleStatus
_PROJECTION_CAP = 8192


def _limit(window: SessionWindow) -> Optional[int]:
    return window.limit


def _status(role: Optional[str], has_tool_calls: bool, finish_reason: Optional[str]) -> SessionLifecycleStatus:
    """An error finish is ``error``; an assistant with pending tool calls or a trailing user or tool row is ``interrupted``;
    anything else ``complete`` (a picker must not alarm on an unknown shape)."""
    if (finish_reason or "").strip().lower() in ERROR_FINISH_REASONS:
        return _STATUS.ERROR
    kind = (role or "").strip().lower()
    return _STATUS.INTERRUPTED if kind in {"user", "tool"} or (kind == "assistant" and has_tool_calls) else _STATUS.COMPLETE


class SessionListing:
    """The listing, count and multi-row read verbs."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store
        self._recent = RecentBrowse(store)

    # ── pages ──

    def _page_ids(self, conn: psycopg.Connection, query: SessionQuery, window: SessionWindow, where: list[str], params: list[Any]) -> list[str]:
        """The ids of one window of the listing, ordered."""
        if query.order is not SessionOrder.LAST_ACTIVE:
            return [r[0] for r in conn.execute(
                f"SELECT s.id FROM sessions s {where_sql(where)} ORDER BY s.started_at DESC, s.id DESC LIMIT %s OFFSET %s",
                (*params, _limit(window), window.offset)).fetchall()]
        id_needle, search = (query.id_query or "").strip().lower(), (query.search_text or "").strip().lower()
        # Unless a search needs every row's chain, only rows that HAVE a child seed the walk: a childless row's chain is
        # itself alone, so its recency is read directly.
        seed = where if (id_needle or search) else [*where, "EXISTS (SELECT 1 FROM sessions seed_c WHERE seed_c.parent_session_id = s.id)"]
        outer, outer_params = chain_search_where(where, id_needle, search)
        sql = (
            "WITH RECURSIVE chain(root_id, cur_id) AS (SELECT s.id, s.id FROM sessions s " + where_sql(seed)
            + " UNION SELECT c.root_id, child.id FROM chain c JOIN sessions parent ON parent.id = c.cur_id "
            "JOIN sessions child ON child.parent_session_id = c.cur_id WHERE parent.end_reason = 'compression' AND "
            + CONTINUATION_EDGE.format(c="child") + "), chain_max AS (SELECT c.root_id, MAX(" + last_active_sql("cs")
            + ") AS effective FROM chain c JOIN sessions cs ON cs.id = c.cur_id GROUP BY c.root_id) "
            "SELECT s.id FROM sessions s LEFT JOIN chain_max cm ON cm.root_id = s.id " + where_sql(outer)
            + " ORDER BY COALESCE(cm.effective, " + last_active_sql("s") + ") DESC NULLS LAST, s.started_at DESC, s.id DESC "
            "LIMIT %s OFFSET %s")
        return [r[0] for r in conn.execute(sql, (*params, *params, *outer_params, _limit(window), window.offset)).fetchall()]

    def _project_tips(self, conn: psycopg.Connection, listed: list[dict[str, Any]], compact: bool) -> list[dict[str, Any]]:
        """Replace each compression root's surfaced fields with its live tip's (the root's ``started_at`` stays, for stable
        ordering); ``_lineage_ids`` carries every chain id (a tile may hold a middle segment's id)."""
        chains = {row["id"]: chain for row in listed if row["end_reason"] == "compression"
                  if len(chain := chain_ids(conn, row["id"])) > 1}
        tips = rich_rows(conn, {chain[-1] for chain in chains.values()}, compact=compact)
        # An untitled tip inherits the nearest titled segment's name: a lineage titled after its first rotation keeps it on a middle segment.
        wanted = sorted({sid for chain in chains.values() if not (tips.get(chain[-1]) or {}).get("title") for sid in chain[:-1]})
        titles = dict(conn.execute("SELECT id, title FROM sessions WHERE title IS NOT NULL AND id = ANY(%s)", (wanted,)).fetchall()) if wanted else {}
        projected = []
        for row in listed:
            chain, tip = chains.get(row["id"]), None
            tip = tips.get(chain[-1]) if chain else None
            if not tip:
                projected.append(row)
                continue
            merged = {**row, **{key: tip[key] for key in _TIP_FIELDS if key in tip}}
            if merged.get("title") is None:
                merged["title"] = next((titles[sid] for sid in reversed(chain[:-1]) if titles.get(sid)), row.get("title"))
            merged.update(_lineage_root_id=row["id"], _lineage_ids=chain, continuation_kind="compression")
            projected.append(merged)
        return projected

    def list_sessions(self, query: SessionQuery, window: SessionWindow = SessionWindow(limit=20), *,
                      compact_rows: bool = False) -> tuple[SessionListEntry, ...]:
        where, params = filter_where(
            exclude_children=not query.include_children, sources=query.sources, session_key=query.session_key,
            exclude_sources=query.exclude_sources, cwd_prefix=query.cwd_prefix, min_message_count=query.min_message_count,
            archived_only=query.archived_only, include_archived=query.include_archived, include_subagents=query.include_subagents,
            local_created_sources=query.local_created_sources, workspace_key=query.workspace_key)
        # The archived-only view is the recovery surface for rows that dropped out of every default list.
        if not query.include_hidden and not query.archived_only:
            where.append("s.hidden = 0")
        with translated(), self._store.connection() as conn:
            heads = superseded_clause(conn, where, params) if not query.include_children else {}
            page = self._page_ids(conn, query, window, where, params)
            found = rich_rows(conn, page, compact=compact_rows)
            listed = [found[sid] for sid in page if sid in found]
            if query.include_pinned:
                listed += self._missed_pins(conn, query, set(page), heads, compact_rows)
            if query.project_compression_tips and not query.include_children:
                listed = self._project_tips(conn, listed, compact_rows)
        for row in listed:
            if (found_head := heads.get(row.get("_lineage_root_id") or row["id"])) is not None:
                row["_lineage_ids"] = list(dict.fromkeys([*found_head[1], *(row.get("_lineage_ids") or ())]))
            row["unread"] = session_unread(row)  # last_read_at is lineage-stamped, so root and tip watermarks agree
        return tuple(entry_of(row, compact=compact_rows) for row in listed)

    @staticmethod
    def _missed_pins(conn: psycopg.Connection, query: SessionQuery, seen: set[str], heads: Mapping[str, Any], compact: bool) -> list[dict[str, Any]]:
        """The pinned rows the page missed, still obeying every filter but archived: a pin is an explicit keep, so a pinned row
        stamped archived must still return."""
        where, params = filter_where(
            exclude_children=not query.include_children, sources=query.sources, session_key=query.session_key,
            exclude_sources=query.exclude_sources, cwd_prefix=query.cwd_prefix, min_message_count=query.min_message_count,
            include_archived=True, include_subagents=query.include_subagents, local_created_sources=query.local_created_sources,
            workspace_key=query.workspace_key)
        if not query.include_hidden and not query.archived_only:
            where.append("s.hidden = 0")
        if heads:
            superseded_clause(conn, where, params)
        where.append("s.pinned = 1")
        ids = [r[0] for r in conn.execute(f"SELECT s.id FROM sessions s {where_sql(where)} ORDER BY s.started_at DESC, s.id DESC", params)
               if r[0] not in seen]
        found = rich_rows(conn, ids, compact=compact)
        return [found[sid] for sid in ids if sid in found]

    def search_sessions(self, *, sources: Optional[Sequence[str]] = None, workspace_key: Optional[str] = None,
                        local_created_sources: Optional[Sequence[str]] = None, skip_launch_stubs: bool = False,
                        window: SessionWindow = SessionWindow(limit=20)) -> tuple[SessionRecencyEntry, ...]:
        where = [LAUNCH_STUB_FILTER] if skip_launch_stubs else []
        params: list[Any] = []
        for clause, values in (source_clause(list(sources or []), local_created_sources),
                               workspace_clause(workspace_key) if workspace_key else ("", [])):
            if values:
                where.append(clause)
                params.extend(values)
        with translated(), self._store.connection() as conn:
            page = [r[0] for r in conn.execute(
                f"SELECT s.id FROM sessions s {where_sql(where)} ORDER BY {last_active_sql('s')} DESC NULLS LAST, "
                "s.started_at DESC, s.id DESC LIMIT %s OFFSET %s", (*params, _limit(window), window.offset)).fetchall()]
            found = self._plain_rows(conn, page)
        return tuple(SessionRecencyEntry(session=session_record(found[sid]), last_active=found[sid]["last_active"]) for sid in page)

    @staticmethod
    def _plain_rows(conn: psycopg.Connection, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """The rows of ``ids`` with their resolved prompt and recency (no preview)."""
        found = {row["id"]: row for row in rows(
            conn, f"SELECT s.*, COALESCE(sp.prompt, s.system_prompt) AS _system_prompt_resolved, {last_active_sql('s')} AS last_active "
                  "FROM sessions s LEFT JOIN system_prompts sp ON sp.hash = s.system_prompt_hash WHERE s.id = ANY(%s)", (list(ids),))}
        for row in found.values():
            row["system_prompt"] = row.pop("_system_prompt_resolved")
        return found

    def list_row(self, session_id: SessionId) -> Optional[SessionListRow]:
        with translated(), self._store.connection() as conn:
            row = one(conn, "SELECT id, source, title, started_at, ended_at, message_count, model, hidden, archived FROM sessions WHERE id = %s",
                      (session_id,))
        if row is None:
            return None
        return SessionListRow(session_id=SessionId(row["id"]), source=row["source"] or "", title=row["title"],
                              started_at=float(row["started_at"] or 0.0), ended_at=row["ended_at"], message_count=row["message_count"],
                              model=row["model"], hidden=bool(row["hidden"]), archived=bool(row["archived"]))

    def summary(self, session_id: SessionId, *, compact_rows: bool = False) -> Optional[SessionListEntry]:
        with translated(), self._store.connection() as conn:
            row = rich_rows(conn, [session_id], compact=compact_rows).get(session_id)
        return entry_of(row, compact=compact_rows) if row else None

    def records_created_surface(self) -> bool:
        return True

    def last_active(self, session_id: SessionId) -> Optional[float]:
        with translated(), self._store.connection() as conn:
            row = conn.execute(f"SELECT {last_active_sql('s')} FROM sessions s WHERE s.id = %s", (session_id,)).fetchone()
        return row[0] if row else None

    def search_by_id(self, text: str, *, limit: int = 20, include_archived: bool = True, sources: Optional[Sequence[str]] = None,
                     exclude_sources: Sequence[str] = ()) -> tuple[SessionListEntry, ...]:
        needle = (text or "").strip().lower()
        if not needle or limit <= 0:
            return ()
        candidates = self.list_sessions(
            SessionQuery(sources=tuple(sources) if sources else None, exclude_sources=tuple(exclude_sources),
                         include_archived=include_archived, order=SessionOrder.LAST_ACTIVE, id_query=needle),
            SessionWindow(limit=max(limit * 4, limit)))

        def score(entry: SessionListEntry) -> int:
            names = [v.lower() for v in (str(entry.session.session_id), str(entry.lineage_root_id or "")) if v]
            if any(name == needle for name in names):
                return 0
            return 1 if any(name.startswith(needle) for name in names) else 2
        return tuple(sorted(candidates, key=score)[:limit])  # a stable sort keeps the recency order within a rank

    # ── counts ──

    def count_sessions(self, query: SessionCountQuery = SessionCountQuery()) -> int:
        where, params = filter_where(
            exclude_children=query.exclude_children, sources=query.sources, exclude_sources=query.exclude_sources,
            cwd_prefix=query.cwd_prefix, min_message_count=query.min_message_count, archived_only=query.archived_only,
            include_archived=query.include_archived, include_subagents=query.include_subagents,
            local_created_sources=query.local_created_sources)
        with translated(), self._store.connection() as conn:
            if query.exclude_children:
                superseded_clause(conn, where, params)
            return int(conn.execute(f"SELECT COUNT(*) FROM sessions s {where_sql(where)}", params).fetchone()[0])

    def count_at_least(self, minimum: int = 1) -> bool:
        with translated(), self._store.connection() as conn:
            return len(conn.execute("SELECT 1 FROM sessions LIMIT %s", (minimum,)).fetchall()) >= minimum

    def count_by_source(self, *, include_archived: bool = False, archived_only: bool = False,
                        exclude_children: bool = False) -> Mapping[str, int]:
        where, params = filter_where(exclude_children=exclude_children, archived_only=archived_only, include_archived=include_archived)
        with translated(), self._store.connection() as conn:
            if exclude_children:
                superseded_clause(conn, where, params)
            found = conn.execute(
                "SELECT COALESCE(NULLIF(s.source, ''), 'cli') AS source, COUNT(*) AS count FROM sessions s "
                f"{where_sql(where)} GROUP BY 1 ORDER BY count DESC, source", params).fetchall()
        return {str(source): int(count or 0) for source, count in found}

    def lifecycle_statuses(self, session_ids: Sequence[SessionId]) -> Mapping[SessionId, SessionLifecycleStatus]:
        ids = [sid for sid in (session_ids or []) if sid]
        statuses = {SessionId(sid): _STATUS.EMPTY for sid in ids}
        if not ids:
            return statuses
        with translated(), self._store.connection() as conn:
            for sid, role, has_calls, finish in conn.execute(
                    "SELECT DISTINCT ON (session_id) session_id, role, tool_calls IS NOT NULL, finish_reason FROM messages "
                    "WHERE session_id = ANY(%s) ORDER BY session_id, id DESC", (ids,)).fetchall():
                statuses[SessionId(sid)] = _status(role, bool(has_calls), finish)
        return statuses

    # ── gateway, owner and recent reads ──

    def list_gateway_sessions(self, *, platform: Optional[str] = None, active_only: bool = True) -> tuple[SessionRecencyEntry, ...]:
        where = ["s.session_key IS NOT NULL",
                 "s.started_at = (SELECT MAX(s2.started_at) FROM sessions s2 WHERE s2.session_key = s.session_key)"]
        params: list[Any] = []
        if platform:
            where.append(f"{ascii_lower_sql('s.source')} = {ascii_lower_sql('%s')}")
            params.append(platform)
        if active_only:
            where.append("s.ended_at IS NULL")
        with translated(), self._store.connection() as conn:
            page = [r[0] for r in conn.execute(
                f"SELECT s.id FROM sessions s {where_sql(where)} ORDER BY {last_active_sql('s')} DESC NULLS LAST, s.id", params)]
            found = self._plain_rows(conn, page)
        return tuple(SessionRecencyEntry(session=session_record(found[sid]), last_active=found[sid]["last_active"]) for sid in page)

    def list_recent_sessions(self, query: RecentBrowseQuery) -> tuple[RecentSessionEntry, ...]:
        return self._recent.browse(query)

    def ids_owned_by(self, user_id: str, *, limit: int = 2048) -> tuple[SessionId, ...]:
        if not user_id or limit < 1:
            return ()
        with translated(), self._store.connection() as conn:
            found = conn.execute("SELECT id FROM sessions WHERE user_id = %s ORDER BY started_at DESC, id DESC LIMIT %s",
                                 (user_id, int(limit))).fetchall()
        return ids_of(row[0] for row in found)

    # ── cron, skills, telegram, cwds ──

    def list_cron_job_runs(self, job_id: str, window: SessionWindow = SessionWindow(limit=20)) -> tuple[CronRunEntry, ...]:
        with translated(), self._store.connection() as conn:
            runs = _cron.run_executions(conn, job_id)
            page = [r[0] for r in conn.execute(
                "SELECT id FROM sessions WHERE source = 'cron' AND id = ANY(%s) ORDER BY started_at DESC, id DESC LIMIT %s OFFSET %s",
                (list(runs), _limit(window), window.offset)).fetchall()] if runs else []
            found = rich_rows(conn, page)
        return tuple(CronRunEntry(entry=entry_of(found[sid]), cron_job_id=job_id, cron_execution_id=runs[sid]) for sid in page if sid in found)

    def cron_run_identity(self, session_id: SessionId) -> Optional[CronRunIdentity]:
        with translated(), self._store.connection() as conn:
            found = _cron.run_identity(conn, session_id)
        return CronRunIdentity(cron_job_id=found[0], cron_execution_id=found[1]) if found else None

    def list_skill_scaffolded_sessions(self, *, limit: int = 200) -> tuple[SkillScaffoldedSession, ...]:
        with translated(), self._store.connection() as conn:
            found = rows(
                conn, "SELECT s.id, s.title, m.content FROM sessions s JOIN messages m ON m.id = (SELECT m2.id FROM messages m2 "
                      "WHERE m2.session_id = s.id AND m2.role = 'user' AND m2.content IS NOT NULL ORDER BY m2.timestamp, m2.id LIMIT 1) "
                      "WHERE s.title IS NOT NULL AND (starts_with(m.content, %s) OR starts_with(m.content, %s)) "
                      "ORDER BY s.started_at DESC, s.id DESC LIMIT %s", (SKILL_SCAFFOLD_PREFIX, AUTO_LOAD_SCAFFOLD_PREFIX, int(limit)))
        return tuple(SkillScaffoldedSession(session_id=SessionId(r["id"]), title=r["title"], content=r["content"]) for r in found)

    def list_unlinked_telegram_sessions(self, *, user_id: str, profile_name: Optional[str] = None,
                                        limit: int = 10) -> tuple[SessionFacetEntry, ...]:
        from ._common import own_profile
        profile = (own_profile(self._store.scope) or "default") if profile_name is None else profile_name
        profile = str(profile or "").strip() or "default"
        with translated(), self._store.connection() as conn:
            # The topic tables are part of the schema from the start, so their existence cannot signal preparation;
            # ``prepare_topic_storage`` stamps TOPIC_SCHEMA_META_KEY instead. Before that stamp the query is unscoped:
            # every Telegram row of the user, any owner (sqlite reads the same transition off the table's existence).
            scoped = conn.execute("SELECT 1 FROM state_meta WHERE key = %s", (TOPIC_SCHEMA_META_KEY,)).fetchone() is not None
            scope = ("AND COALESCE(NULLIF(TRIM(s.profile_name), ''), 'default') = %s AND NOT EXISTS (SELECT 1 FROM "
                     "telegram_dm_topic_bindings b WHERE b.session_id = s.id)") if scoped else ""
            page = [r[0] for r in conn.execute(
                f"SELECT s.id FROM sessions s WHERE s.source = 'telegram' AND s.user_id = %s {scope} "
                f"ORDER BY {last_active_sql('s')} DESC NULLS LAST, s.started_at DESC, s.id DESC LIMIT %s",
                (str(user_id), *((profile,) if scoped else ()), int(limit))).fetchall()]
            found = self._plain_rows(conn, page)
            shaped = previews(conn, page)
        return tuple(SessionFacetEntry(session=session_record(found[sid]), last_active=found[sid]["last_active"], preview=shaped[sid])
                     for sid in page)

    def distinct_session_cwds(self, *, include_archived: bool = False) -> tuple[SessionCwdUsage, ...]:
        where = "cwd IS NOT NULL AND TRIM(cwd) <> ''" + ("" if include_archived else " AND archived = 0")
        with translated(), self._store.connection() as conn:
            found = conn.execute("SELECT cwd, COUNT(*), MAX(COALESCE(ended_at, started_at, 0)) FROM sessions "
                                 f"WHERE {where} GROUP BY cwd ORDER BY cwd").fetchall()
        return tuple(SessionCwdUsage(cwd=cwd, sessions=int(count or 0), last_active=float(last or 0)) for cwd, count, last in found)

    # ── roster, live listing, extremes ──

    def roster_sessions(self, *, owner_user_id: Optional[str], owner: Optional[OwnerRule]) -> RosterSessions:
        subject, operator = owner_user_id, owner_user_id is None
        local = ("(chat_id LIKE %s OR EXISTS (SELECT 1 FROM state_meta WHERE key = %s || sessions.chat_id))")
        local_params = (LOCAL_CHAT_PREFIX + "%", _LEGACY_LOCAL_PREFIX)
        # A store closed meanwhile (its profile unserved mid-poll) refuses rather than opening again.
        with translated(), self._store.connection(reacquire=False) as conn:
            def summary(root: dict[str, Any]) -> RosterSession:
                tip = chain_ids(conn, root["id"])[-1]
                target = one(conn, "SELECT * FROM sessions WHERE id = %s", (tip,)) or root
                message = conn.execute(
                    "SELECT content FROM messages WHERE session_id = %s AND active = 1 AND role IN ('user', 'assistant') "
                    "AND TRIM(COALESCE(content, '')) <> '' ORDER BY id DESC LIMIT 1", (tip,)).fetchone()
                text = " ".join(str(message[0] or "").split()) if message else ""
                return RosterSession(
                    id=SessionId(root["id"]), resolved_id=SessionId(tip), title=target["title"] or "", root_title=root["title"] or "",
                    preview=text[:80] + "..." if len(text) > 80 else text, started_at=target["started_at"] or 0,
                    last_active=target["last_activity_at"] or target["started_at"] or 0, message_count=target["message_count"] or 0)
            canonical = one(conn, f"SELECT * FROM sessions WHERE title = %s AND {local}", ("Bot Chat", *local_params))
            canonical_summary = None
            if canonical and (operator or same_owner(canonical["user_id"], subject, owner)) and not canonical["archived"]:
                canonical_summary = summary(canonical)
            owner_filter, owner_params = ("", ()) if operator else ("user_id = %s AND ", (subject,))
            latest = one(
                conn, f"SELECT * FROM sessions WHERE {owner_filter}{local} AND archived = 0 AND hidden = 0 "
                      "AND COALESCE(source, '') <> ALL(%s) ORDER BY COALESCE(last_activity_at, started_at) DESC, started_at DESC, id DESC LIMIT 1",
                (*owner_params, *local_params, list(INTERNAL_LISTING_SOURCES)))
            if latest and canonical_summary and latest["id"] == canonical["id"]:
                last = canonical_summary
            else:
                last = summary(latest) if latest else None
            worker = one(
                conn, "SELECT id, source, title, COALESCE(last_activity_at, started_at) AS last_active FROM sessions "
                      "WHERE COALESCE(source, '') = ANY(%s) AND archived = 0 AND hidden = 0 ORDER BY last_active DESC, id DESC LIMIT 1",
                (list(INTERNAL_LISTING_SOURCES),))
        return RosterSessions(
            canonical_session=canonical_summary, last_session=last,
            worker_session=RosterWorker(id=SessionId(worker["id"]), source=(worker["source"] or "").strip().lower(),
                                        title=worker["title"] or "", last_active=worker["last_active"] or 0) if worker else None)

    def live_listing_facts(self, session_ids: Sequence[SessionId]) -> LiveListingFacts:
        ids = list(session_ids)
        with translated(), self._store.connection() as conn:
            found = rows(conn, "SELECT id, source, title, started_at, ended_at, message_count, model, hidden, archived, runtime_revision, "
                               "runtime_generation FROM sessions WHERE id = ANY(%s)", (ids,))
            targets = self._receipt_targets(conn, [row["id"] for row in found])
            pending = rows(conn, "SELECT target_session_id, admission_id, seq, status FROM session_admissions WHERE target_session_id = ANY(%s) "
                                 "AND status IN ('queued', 'started', 'unknown') ORDER BY seq", (ids,))
        by_session: dict[SessionId, list[PendingAdmissionRef]] = {}
        for row in pending:
            by_session.setdefault(SessionId(row["target_session_id"]), []).append(
                PendingAdmissionRef(admission_id=row["admission_id"], seq=int(row["seq"]), status=row["status"]))
        return LiveListingFacts(
            rows={SessionId(row["id"]): LiveListingRow(
                id=SessionId(row["id"]), source=row["source"] or "", title=row["title"], started_at=float(row["started_at"] or 0.0),
                ended_at=row["ended_at"], message_count=row["message_count"], model=row["model"], hidden=bool(row["hidden"]),
                archived=bool(row["archived"]), runtime_revision=int(row["runtime_revision"] or 0),
                runtime_generation=int(row["runtime_generation"] or 0), target_ended_at=targets.get(row["id"])) for row in found},
            pending={sid: tuple(refs) for sid, refs in by_session.items()})

    @staticmethod
    def _receipt_targets(conn: psycopg.Connection, ids: Sequence[str]) -> dict[str, Optional[float]]:
        """``{id: ended_at of its local receipt's current target}`` for the ids that hold a receipt."""
        import json
        targets: dict[str, str] = {}
        for key, raw in conn.execute("SELECT key, value FROM state_meta WHERE key = ANY(%s)", ([POLICY_PREFIX + sid for sid in ids],)):
            try:
                entry = json.loads(raw).get("entry")
            except (ValueError, AttributeError):
                continue
            if isinstance(entry, dict) and isinstance(entry.get("session_id"), str):
                targets[key[len(POLICY_PREFIX):]] = entry["session_id"]
        ended = dict(conn.execute("SELECT id, ended_at FROM sessions WHERE id = ANY(%s)", (list(set(targets.values())),)).fetchall()) if targets else {}
        return {sid: ended.get(target) for sid, target in targets.items()}

    def first_session_started_at(self) -> Optional[float]:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT MIN(started_at) FROM sessions").fetchone()
        return float(row[0]) if row and row[0] is not None else None

    def longest_session_id(self) -> Optional[SessionId]:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT id FROM sessions s ORDER BY (SELECT COUNT(*) FROM messages m WHERE m.session_id = s.id) DESC, s.id LIMIT 1").fetchone()
        return SessionId(row[0]) if row else None
