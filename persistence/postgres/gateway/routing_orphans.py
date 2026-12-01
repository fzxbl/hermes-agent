"""Orphan repair and the never-active listing of the Postgres ``RoutingRepository``.

An orphan is a message-bearing session without a ``session_key``; its donor is the keyed session it continues (by lineage) or
the single keyed predecessor that fell quiet right before it started (by contiguity). Adoption holds both rows' session locks
and writes under conditions, so two adopters of one orphan end with exactly one winner.
"""

from __future__ import annotations

import time
from typing import Any

import psycopg
import psycopg.rows

from persistence.gateway.routing import ORPHAN_ADOPTION_MAX_GAP_S, NeverActiveSession, OrphanReport

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import last_active_sql, lock_ids, marker, one, own_profile, rows
from .routing_peers import named_row

__all__ = ["Orphans"]

_ORPHANS_SQL = (
    f"SELECT o.id, o.source, o.user_id, o.started_at, o.parent_session_id, o.profile_name, {last_active_sql('o')} AS last_active, "
    "(SELECT COUNT(*) FROM messages m WHERE m.session_id = o.id) AS message_count FROM sessions o "
    "WHERE o.session_key IS NULL AND EXISTS (SELECT 1 FROM messages m WHERE m.session_id = o.id) "
    f"AND COALESCE(o.source, '') <> 'tool' AND {marker('o.model_config', '_branched_from')} IS NULL "
    f"AND {marker('o.model_config', '_delegate_from')} IS NULL ORDER BY o.started_at ASC, o.id ASC")
_DONOR_COLUMNS = "d.id, d.session_key, d.chat_id, d.chat_type, d.thread_id, d.user_id, d.origin_json, d.display_name, d.end_reason"
# Donor profile fence: the donor's effective profile (NULL reads as the store's own) must equal the orphan's, or a sibling
# profile's keyed row in a shared legacy store would stamp its routing identity onto this profile's orphan. A store outside
# the profile tree derives no owner and keeps the unfenced behavior.
_DONOR_FENCE = "AND (%(owner)s::text IS NULL OR COALESCE(d.profile_name, %(owner)s::text) = %(orphan_owner)s::text)"
_LINEAGE_DONOR_SQL = (
    f"SELECT {_DONOR_COLUMNS} FROM sessions d WHERE d.id = %(parent)s AND d.session_key IS NOT NULL "
    f"AND COALESCE(d.source, '') = COALESCE(%(source)s::text, '') {_DONOR_FENCE}")
_CONTIGUITY_DONORS_SQL = (
    f"SELECT {_DONOR_COLUMNS}, {last_active_sql('d')} AS last_active FROM sessions d WHERE d.session_key IS NOT NULL "
    "AND d.id <> %(orphan)s AND COALESCE(d.source, '') = COALESCE(%(source)s::text, '') "
    "AND (COALESCE(d.user_id, '') = '' OR COALESCE(%(user)s::text, '') = '' OR d.user_id = %(user)s::text) "
    f"AND {last_active_sql('d')} BETWEEN %(window_start)s AND %(window_end)s AND {last_active_sql('d')} < %(quiet_before)s "
    f"{_DONOR_FENCE} ORDER BY last_active DESC LIMIT 2")
_NEVER_ACTIVE_SQL = (
    "SELECT s.id, s.session_key, s.source, s.chat_id, s.chat_type, s.user_id, s.started_at FROM sessions s "
    "WHERE s.session_key IS NOT NULL AND s.ended_at IS NULL AND s.title IS NULL AND s.last_activity_at IS NULL "
    "AND COALESCE(s.message_count, 0) = 0 AND COALESCE(s.tool_call_count, 0) = 0 AND COALESCE(s.api_call_count, 0) = 0 "
    "AND COALESCE(s.input_tokens, 0) = 0 AND COALESCE(s.output_tokens, 0) = 0 AND COALESCE(s.pinned, 0) = 0 "
    "AND COALESCE(s.archived, 0) = 0 AND s.started_at IS NOT NULL AND s.started_at < %s "
    "AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.session_id = s.id) ORDER BY s.started_at, s.id")


class Orphans:
    """Orphan reports, adoption and the never-active listing of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def orphaned_sessions(self, *, max_gap_s: float | None = None) -> tuple[OrphanReport, ...]:
        gap = ORPHAN_ADOPTION_MAX_GAP_S if max_gap_s is None else float(max_gap_s)
        owner = own_profile(self._store.scope)
        with translated(), self._store.connection() as conn:
            records = [self._report(conn, orphan, owner, gap) for orphan in rows(conn, _ORPHANS_SQL)]
        # Two unkeyed successors claiming one predecessor: at most one continues that chat.
        claims: dict[Any, int] = {}
        for record in records:
            if record["adoptable"]:
                claims[record["donor_id"]] = claims.get(record["donor_id"], 0) + 1
        for record in records:
            if record["adoptable"] and claims[record["donor_id"]] > 1:
                record["adoptable"] = False
                record["reason"] = "ambiguous: more than one unkeyed session claims this predecessor"
        return tuple(OrphanReport(**record) for record in records)

    @staticmethod
    def _report(conn: psycopg.Connection, orphan: dict[str, Any], owner: str | None, gap: float) -> dict[str, Any]:
        fence = {"owner": owner, "orphan_owner": orphan["profile_name"] or owner, "source": orphan["source"]}
        donor, reason = None, ""
        if orphan["parent_session_id"]:
            evidence = "lineage"
            donor = named_row(conn, _LINEAGE_DONOR_SQL, {**fence, "parent": orphan["parent_session_id"]})
            if donor is None:
                reason = "parent session carries no gateway identity of this source"
        else:
            evidence = "contiguity"
            started = orphan["started_at"] or 0
            with conn.cursor(row_factory=psycopg.rows.dict_row) as cursor:
                candidates = cursor.execute(_CONTIGUITY_DONORS_SQL, {
                    **fence, "orphan": orphan["id"], "user": orphan["user_id"], "window_start": started - gap,
                    "window_end": started + gap, "quiet_before": orphan["last_active"]}).fetchall()
            if not candidates:
                reason = f"no keyed predecessor fell quiet within {gap:.0f}s of this session's start"
            elif len(candidates) > 1:
                reason = "ambiguous: more than one keyed predecessor matches this window"
            else:
                donor = candidates[0]
        return {
            "orphan_id": orphan["id"], "source": orphan["source"], "message_count": orphan["message_count"],
            "started_at": orphan["started_at"], "last_active": orphan["last_active"],
            "donor_id": donor["id"] if donor else None, "session_key": donor["session_key"] if donor else None,
            "evidence": evidence if donor else "", "adoptable": donor is not None, "reason": reason}

    def adopt_orphan(self, orphan_id: str, donor_id: str) -> bool:
        if not orphan_id or not donor_id or orphan_id == donor_id:
            return False
        owner = own_profile(self._store.scope)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [orphan_id, donor_id])
            donor = one(conn, "SELECT session_key, chat_id, chat_type, thread_id, user_id, origin_json, display_name, source, "
                              "profile_name FROM sessions WHERE id = %s", (donor_id,))
            orphan = one(conn, "SELECT session_key, source, profile_name FROM sessions WHERE id = %s", (orphan_id,))
            if (donor is None or orphan is None or not donor["session_key"] or orphan["session_key"]
                    or (donor["source"] or "") != (orphan["source"] or "")
                    or (owner is not None and (donor["profile_name"] or owner) != (orphan["profile_name"] or owner))):
                return False
            conn.execute(
                "UPDATE sessions SET session_key = %s, chat_id = COALESCE(chat_id, %s), chat_type = COALESCE(chat_type, %s), "
                "thread_id = COALESCE(thread_id, %s), user_id = COALESCE(user_id, %s), origin_json = COALESCE(origin_json, %s), "
                "display_name = COALESCE(display_name, %s), parent_session_id = COALESCE(parent_session_id, %s) "
                "WHERE id = %s AND session_key IS NULL",
                (donor["session_key"], donor["chat_id"], donor["chat_type"], donor["thread_id"], donor["user_id"],
                 donor["origin_json"], donor["display_name"], donor_id, orphan_id))
            # Retire under a reason recovery does NOT treat as resumable: 'agent_close' / 'ws_orphan_reap' would keep it in the
            # running and the orphan could lose the chat again.
            conn.execute("UPDATE sessions SET ended_at = COALESCE(ended_at, %s), end_reason = 'superseded_by_repair' WHERE id = %s",
                         (time.time(), donor_id))
            return True

    def never_active_keyed_sessions(self, *, older_than_days: float) -> tuple[NeverActiveSession, ...]:
        if older_than_days < 0:
            raise ValueError(
                f"older_than_days must be >= 0, got {older_than_days!r}: a negative "
                "retention builds a future cutoff that matches every never-active keyed row.")
        cutoff = time.time() - (float(older_than_days) * 86400.0)
        with translated(), self._store.connection() as conn:
            found = rows(conn, _NEVER_ACTIVE_SQL, (cutoff,))
        return tuple(
            NeverActiveSession(
                session_id=r["id"], session_key=r["session_key"], source=r["source"], chat_id=r["chat_id"],
                chat_type=r["chat_type"], user_id=r["user_id"], started_at=r["started_at"])
            for r in found)
