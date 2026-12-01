"""The guards a runtime mutation runs inside its transaction, the delete target walk and the local snapshot.

The worker ledger tables are not part of this backend's schema, so only admissions make a session busy here. The transcript
guard is the message repository's live-lease refusal, skipped on a row compression closed.
"""

from __future__ import annotations

from typing import Iterable, Optional

import psycopg

from persistence.authority.runtime import LocalSnapshot, PreparedMutation
from persistence.authority.vocabulary import OwnerRule
from persistence.core.errors import AuthorityRefusal, FenceStale, StaleFenceKind

from ..conversation._common import CHAIN_CAP, CONTINUATION_EDGE
from ..conversation._message_guards import refuse_live_leases
from ..conversation._retirement import local_lineage_owner
from ..conversation.sessions_delete import _delegate_children
from . import runtime_local as local

__all__ = ["delete_targets", "local_snapshot", "require_idle", "require_not_executing", "require_target_advanceable", "revision_conflict",
           "runtime_lineage", "stale_generation", "validate_prepared"]

_EDGES_SQL = (
    "SELECT child.id FROM sessions parent JOIN sessions child ON child.parent_session_id = parent.id "
    "WHERE parent.id = %s AND parent.end_reason = 'compression' AND " + CONTINUATION_EDGE.format(c="child")
    + " UNION SELECT parent.id FROM sessions child JOIN sessions parent ON parent.id = child.parent_session_id "
    "WHERE child.id = %s AND parent.end_reason = 'compression' AND " + CONTINUATION_EDGE.format(c="child"))


def _refuse_by(conn: psycopg.Connection, session_id: str, statuses: tuple[str, ...]) -> None:
    states = {row[0] for row in conn.execute("SELECT status FROM session_admissions WHERE target_session_id = %s AND status = ANY(%s)",
                                             (session_id, list(statuses))).fetchall()}
    if "unknown" in states:
        raise AuthorityRefusal("unknown_execution")
    if states:
        raise AuthorityRefusal("session_busy")


def require_not_executing(conn: psycopg.Connection, session_ids: Iterable[str]) -> None:
    """A started or unknown admission refuses; a queued one waits on the logical owner and runs against whatever target is published."""
    for sid in session_ids:
        _refuse_by(conn, sid, ("started", "unknown"))


def _require_transcript_unleased(conn: psycopg.Connection, session_id: str) -> None:
    row = conn.execute("SELECT ended_at, end_reason FROM sessions WHERE id = %s", (session_id,)).fetchone()
    # A logical owner closed by compression is an ancestor, not a transcript target; its live successor carries the lease.
    if row is not None and row[0] is not None and row[1] == "compression":
        return
    refuse_live_leases(conn, session_id, ("compaction", "turn"))


def require_target_advanceable(conn: psycopg.Connection, session_ids: Iterable[str]) -> None:
    """Fence for writes that publish a new physical target: executing work refuses, then a live transcript lease."""
    ids = list(session_ids)
    require_not_executing(conn, ids)
    for sid in ids:
        _require_transcript_unleased(conn, sid)


def require_idle(conn: psycopg.Connection, session_ids: Iterable[str]) -> None:
    """Any queued, started or unknown admission refuses, then a live transcript lease, per id."""
    for sid in session_ids:
        _refuse_by(conn, sid, ("queued", "started", "unknown"))
        _require_transcript_unleased(conn, sid)


def runtime_lineage(conn: psycopg.Connection, session_id: str) -> set[str]:
    """The ids whose durable work owns ``session_id``'s runtime: the id, its receipt's physical target, the local owner that
    routes to it, and every compression relative of those."""
    targets = {session_id, local.physical_target(conn, session_id)}
    row = conn.execute("SELECT chat_id FROM sessions WHERE id = %s", (session_id,)).fetchone()
    if row and row[0]:
        saved = local.receipt(conn, row[0])
        if saved is not None and session_id in saved.get("lineage", [row[0]]):
            targets.update({row[0], local.physical_target(conn, row[0])})
    frontier = list(targets)
    for _ in range(CHAIN_CAP):
        found = {nxt for sid in frontier for (nxt,) in conn.execute(_EDGES_SQL, (sid, sid)).fetchall()} - targets
        if not found:
            return targets
        targets.update(found)
        frontier = list(found)
    raise AuthorityRefusal("storage_unavailable")


def delete_targets(conn: psycopg.Connection, session_id: str, rule: Optional[OwnerRule] = None) -> list[str]:
    """The id, its local owner and the owner's validated receipt lineage, then compression relatives of the same history owner
    and delegate subtrees to a fixed point; the id first, the rest sorted."""
    targets = {session_id}
    owner = local_lineage_owner(conn, session_id)
    targets.add(owner)
    saved = local.receipt(conn, owner)
    if saved is not None:
        local.validate_lineage(conn, saved)
        targets.update(saved.get("lineage", [session_id]))
    anchor = dict.fromkeys(targets, session_id)
    frontier = list(targets)
    for _ in range(CHAIN_CAP):
        found: dict[str, str] = {}
        for sid in frontier:
            for (nxt,) in conn.execute(_EDGES_SQL, (sid, sid)).fetchall():
                if nxt not in targets and nxt not in found and local.same_history_owner(conn, anchor[sid], nxt, rule):
                    found[nxt] = anchor[sid]
        for sid in _delegate_children(conn, frontier):
            if sid not in targets:
                found.setdefault(sid, sid)
        if not found:
            break
        anchor.update(found)
        targets.update(found)
        frontier = list(found)
    return [session_id, *sorted(targets - {session_id})]


def local_snapshot(conn: psycopg.Connection, session_id: str) -> LocalSnapshot:
    """The receipt (``runtime_coordination_required`` without one), its validated target, the advanceable fence, the target's revision."""
    saved = local.receipt(conn, session_id)
    if saved is None:
        raise AuthorityRefusal("runtime_coordination_required")
    target = local.validate_lineage(conn, saved)
    require_target_advanceable(conn, list(dict.fromkeys([session_id, target])))
    revision = conn.execute("SELECT runtime_revision FROM sessions WHERE id = %s", (target,)).fetchone()
    return LocalSnapshot(receipt=saved, target=target, target_revision=int(revision[0]) if revision else 0)


def validate_prepared(conn: psycopg.Connection, session_id: str, prepared: Optional[PreparedMutation]) -> LocalSnapshot:
    """No prepared commit is ``runtime_coordination_required``; a snapshot that moved is ``revision_conflict``."""
    if not isinstance(prepared, PreparedMutation):
        raise AuthorityRefusal("runtime_coordination_required")
    current = local_snapshot(conn, session_id)
    if current != prepared.snapshot:
        raise revision_conflict(session_id)
    return current


def revision_conflict(session_id: str) -> FenceStale:
    return FenceStale(StaleFenceKind.REVISION_CONFLICT, "session", session_id)


def stale_generation(session_id: str) -> FenceStale:
    return FenceStale(StaleFenceKind.STALE_GENERATION, "session", session_id)
