"""The delegation ledger of the coordination repository: the ``async_delegations`` rows of the bound profile's schema.

Each verb is one transaction. The delivery claim is one conditional ``UPDATE`` (a stale claim is taken over, each claim spends
an attempt), so racing consumers of one completion partition into one winner. The sweeps and the replay select the rows they
act on ``FOR UPDATE``, so two sweepers never offer one completion twice. The sweeps take the caller's owner probe and lost
copies as data and offer nothing themselves; the helpers in tools/async_delegation.py offer the returned rows after the commit.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Sequence
from typing import Any, Literal, Optional

import psycopg

from persistence import AuthorityRefusal, DelegationId, JsonValue
from persistence.authority.coordination import (
    COMPLETION_DELIVERIES, DELEGATION_CLAIM_STALE_SECONDS, DELEGATION_FAILURE_WINDOW_SECONDS, DELEGATION_MAX_DELIVERY_ATTEMPTS,
    DELEGATION_MAX_DURABLE_PENDING, DELEGATION_MAX_RETAINED_TERMINAL, DELEGATION_ORPHAN_STALE_SECONDS, DELEGATION_REPLAY_MAX_AGE_SECONDS,
    DELEGATION_RETENTION_SECONDS, DelegationRecord, DelegationRecovery, DeliveryState, FinishedDelegationRow, InflightDelegation,
    OrphanCompletion, OwnerStamp, PendingCompletion, RecordedOwner,
)
from persistence.authority.subagents import SubagentLimits, SubagentRecovery

from .._backend import PostgresStore
from .._errors import translated
from .coordination_subagents import KEEP_WAITING_UNITS_SQL, recover_subagents

__all__ = ["Delegations"]

_logger = logging.getLogger("tools.async_delegation")

_DROP_EXHAUSTED_SQL = ("UPDATE async_delegations SET delivery_state = 'dropped', delivery_claim = NULL, delivery_claimed_at = NULL, "
                       "updated_at = %s WHERE delegation_id = %s AND delivery_state = 'pending'")
# The completions waiting for delivery whose last write is older than the orphan wait and whose claim is free or stale.
_ORPHAN_WHERE = ("state != 'running' AND delivery_state = 'pending' AND event_json IS NOT NULL AND updated_at < %s "
                 "AND (delivery_claim IS NULL OR delivery_claimed_at < %s)")


def _replay_pending(conn: psycopg.Connection, rows: Sequence[Sequence[Any]], now: float) -> tuple[PendingCompletion, ...]:
    """Each pending ``(delegation_id, event_json, completed_at, dispatched_at)`` row as a completion to offer, or terminally dropped
    past ``DELEGATION_REPLAY_MAX_AGE_SECONDS``."""
    offered = []
    for delegation_id, payload, completed_at, dispatched_at in rows:
        age_basis = completed_at or dispatched_at
        if age_basis and (now - age_basis) > DELEGATION_REPLAY_MAX_AGE_SECONDS:
            conn.execute(_DROP_EXHAUSTED_SQL, (now, delegation_id))
            _logger.warning("Async delegation %s: pending completion is %.1fh old (cap %.1fh); terminally dropping the replay "
                            "(result remains queryable).", delegation_id, (now - age_basis) / 3600.0, DELEGATION_REPLAY_MAX_AGE_SECONDS / 3600.0)
            continue
        offered.append(PendingCompletion(delegation_id=DelegationId(delegation_id), event=json.loads(payload), completed_at=completed_at,
                                         dispatched_at=dispatched_at))
    return tuple(offered)


def _past_replay_age(now: float, completed_at: Optional[float], dispatched_at: Optional[float]) -> bool:
    age_basis = completed_at or dispatched_at
    return bool(age_basis) and (now - age_basis) > DELEGATION_REPLAY_MAX_AGE_SECONDS


def _json_object(raw: Optional[str]) -> dict[str, Any]:
    """A JSON object column as a dict: ``{}`` when empty, undecodable or not an object."""
    try:
        value = json.loads(raw) if raw else {}
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def _exhausted_warning(delegation_id: str) -> None:
    _logger.warning("Async delegation %s exhausted its %d delivery attempts; marking terminally dropped (result remains queryable).",
                    delegation_id, DELEGATION_MAX_DELIVERY_ATTEMPTS)


class Delegations:
    """The delegation ledger of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # A dispatch replaces any earlier row of its id: running, its delivery pending, no attempts spent.
    def record_delegation_dispatch(self, *, delegation_id: DelegationId, origin_session: str, origin_ui_session_id: str,
                                   parent_session_id: Optional[str], dispatched_at: float, owner: OwnerStamp, task: JsonValue,
                                   origin_session_id: str = "") -> None:
        now = time.time()
        with translated(), self._store.connection() as conn:
            conn.execute(
                """INSERT INTO async_delegations (delegation_id, origin_session, origin_ui_session_id, parent_session_id, state,
                       dispatched_at, updated_at, delivery_state, delivery_attempts, owner_pid, owner_started_at, task_json, origin_session_id)
                   VALUES (%s, %s, %s, %s, 'running', %s, %s, 'pending', 0, %s, %s, %s, %s)
                   ON CONFLICT (delegation_id) DO UPDATE SET origin_session = EXCLUDED.origin_session,
                       origin_ui_session_id = EXCLUDED.origin_ui_session_id, parent_session_id = EXCLUDED.parent_session_id,
                       state = 'running', dispatched_at = EXCLUDED.dispatched_at, completed_at = NULL, updated_at = EXCLUDED.updated_at,
                       event_json = NULL, result_json = NULL, delivery_state = 'pending', delivery_attempts = 0, delivered_at = NULL,
                       owner_pid = EXCLUDED.owner_pid, owner_started_at = EXCLUDED.owner_started_at, task_json = EXCLUDED.task_json,
                       owner_execution_id = NULL, delivery_claim = NULL, delivery_claimed_at = NULL,
                       origin_session_id = EXCLUDED.origin_session_id""",
                (delegation_id, origin_session, origin_ui_session_id, parent_session_id, dispatched_at, now, owner.pid, owner.started_at,
                 json.dumps(task), origin_session_id))

    def prune_delegation_ledger(self) -> None:
        """Bound terminal history, preferring delivered records for deletion. A unit a waiting child reports on is kept out of the
        retention and the terminal cap (``KEEP_WAITING_UNITS_SQL``), not the pending cap."""
        cutoff = time.time() - DELEGATION_RETENTION_SECONDS
        keep = KEEP_WAITING_UNITS_SQL
        with translated(), self._store.connection() as conn:
            conn.execute("DELETE FROM async_delegations WHERE delivery_state = 'delivered' AND updated_at < %s" + keep, (cutoff,))
            terminal = conn.execute("SELECT COUNT(*) FROM async_delegations WHERE state != 'running'" + keep).fetchone()[0]
            if terminal > DELEGATION_MAX_RETAINED_TERMINAL:
                conn.execute(f"""DELETE FROM async_delegations WHERE delegation_id IN (
                         SELECT delegation_id FROM async_delegations WHERE state != 'running'{keep}
                         ORDER BY CASE delivery_state WHEN 'delivered' THEN 0 ELSE 1 END, updated_at ASC LIMIT %s)""",
                             (terminal - DELEGATION_MAX_RETAINED_TERMINAL,))
            pending = conn.execute("SELECT COUNT(*) FROM async_delegations WHERE state != 'running' AND delivery_state = 'pending'").fetchone()[0]
            if pending > DELEGATION_MAX_DURABLE_PENDING:
                conn.execute("""DELETE FROM async_delegations WHERE delegation_id IN (
                         SELECT delegation_id FROM async_delegations WHERE state != 'running' AND delivery_state = 'pending'
                         ORDER BY updated_at ASC LIMIT %s)""", (pending - DELEGATION_MAX_DURABLE_PENDING,))

    # The finished state, event and result; a ``pending`` completion then waits for delivery, a ``delivered`` one (every child of the
    # unit waits on a promised automatic resume) is recorded but never offered.
    def record_delegation_completion(self, *, delegation_id: DelegationId, state: str, completed_at: float, event: JsonValue,
                                     result: JsonValue, delivery: Literal["pending", "delivered"] = "pending") -> None:
        if delivery not in COMPLETION_DELIVERIES:
            raise AuthorityRefusal("invalid_params", field="delivery")
        with translated(), self._store.connection() as conn:
            conn.execute("UPDATE async_delegations SET state = %s, completed_at = %s, updated_at = %s, event_json = %s, result_json = %s, "
                         "delivery_state = %s WHERE delegation_id = %s",
                         (state, completed_at, time.time(), json.dumps(event), json.dumps(result), delivery, delegation_id))

    def record_unit_child(self, *, delegation_id: DelegationId, entry: JsonValue) -> None:
        """Merge one finished child of a still-running unit into the stored partial by ``task_index``; the caller redacts ``entry``, and
        the stored partial holds only entries redacted that way."""
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT result_json FROM async_delegations WHERE delegation_id = %s AND state = 'running' FOR UPDATE",
                               (delegation_id,)).fetchone()
            if row is None:
                return
            partial = json.loads(row[0] or "{}") or {}
            results = [r for r in partial.get("results") or [] if r.get("task_index") != entry.get("task_index")]
            results.append(entry)
            conn.execute("UPDATE async_delegations SET result_json = %s, updated_at = %s WHERE delegation_id = %s AND state = 'running'",
                         (json.dumps({"results": results, "partial": True}), time.time(), delegation_id))

    # Each recovery lands only while its row keeps the state and ``updated_at`` the caller read, after the subagent records still held by
    # their dead owners; the caller probes owners and builds each record and event outside the transaction.
    def recover_abandoned_delegations(self, *, recoveries: Sequence[DelegationRecovery], subagent_recoveries: Sequence[SubagentRecovery] = (),
                                      limits: Optional[SubagentLimits] = None) -> int:
        now = time.time()
        with translated(), self._store.connection() as conn:
            recover_subagents(conn, subagent_recoveries, limits, now)
            recovered = 0
            for recovery in recoveries:
                recovered += conn.execute(
                    "UPDATE async_delegations SET state = 'unknown', completed_at = %s, updated_at = %s, event_json = %s, result_json = %s, "
                    "delivery_state = %s WHERE delegation_id = %s AND state = %s AND updated_at = %s",
                    (recovery.completed_at, now, json.dumps(recovery.event), json.dumps(recovery.result), recovery.delivery,
                     recovery.delegation_id, recovery.expected_state, recovery.expected_updated_at)).rowcount
            return recovered

    # Every finished, undelivered completion to replay, oldest first; one past the replay age cap is dropped.
    def take_replayable_completions(self) -> tuple[PendingCompletion, ...]:
        now = time.time()
        with translated(), self._store.connection() as conn:
            rows = conn.execute("SELECT delegation_id, event_json, completed_at, dispatched_at FROM async_delegations "
                                "WHERE state != 'running' AND delivery_state = 'pending' AND event_json IS NOT NULL "
                                "ORDER BY completed_at NULLS FIRST, delegation_id FOR UPDATE").fetchall()
            return _replay_pending(conn, rows, now)

    # The owner probe and the caller's lost copies arrive as ``dead_owners`` and ``lost_ids``; the offer runs in the caller after the commit.
    def sweep_orphaned_completions(self, *, now: float, exclude_ids: frozenset[DelegationId] = frozenset(), dead_owners: frozenset[RecordedOwner],
                                   lost_ids: frozenset[DelegationId] = frozenset()) -> tuple[PendingCompletion, ...]:
        with translated(), self._store.connection() as conn:
            rows = conn.execute("SELECT delegation_id, event_json, completed_at, dispatched_at, owner_pid, owner_started_at, delivery_attempts "
                                f"FROM async_delegations WHERE {_ORPHAN_WHERE} ORDER BY completed_at NULLS FIRST, delegation_id FOR UPDATE",
                                (now - DELEGATION_ORPHAN_STALE_SECONDS, now - DELEGATION_CLAIM_STALE_SECONDS)).fetchall()
            orphans = []
            for delegation_id, payload, completed_at, dispatched_at, pid, started, attempts in rows:
                if delegation_id not in lost_ids and (delegation_id in exclude_ids or RecordedOwner(pid=pid, started_at=started) not in dead_owners):
                    continue
                if (attempts or 0) >= DELEGATION_MAX_DELIVERY_ATTEMPTS:
                    # Its last claimant died holding the final attempt; converge like release_delivery.
                    conn.execute(_DROP_EXHAUSTED_SQL, (now, delegation_id))
                    _exhausted_warning(delegation_id)
                    continue
                orphans.append((delegation_id, payload, completed_at, dispatched_at))
            return _replay_pending(conn, orphans, now)

    def _update_delivery(self, sql: str, params: tuple[Any, ...]) -> bool:
        """Run one UPDATE on the ledger; True iff exactly one row changed."""
        with translated(), self._store.connection() as conn:
            return conn.execute(sql, params).rowcount == 1

    def mark_delegation_delivered(self, *, delegation_id: DelegationId) -> bool:
        now = time.time()
        return self._update_delivery("UPDATE async_delegations SET delivery_state = 'delivered', delivered_at = %s, updated_at = %s "
                                     "WHERE delegation_id = %s AND delivery_state != 'delivered'", (now, now, delegation_id))

    # Claim a pending completion for delivery (a stale claim is taken over); each claim spends one attempt.
    def claim_delivery(self, *, delegation_id: DelegationId, claim_id: str) -> bool:
        now = time.time()
        with translated(), self._store.connection() as conn:
            if conn.execute("SELECT 1 FROM async_delegations WHERE delegation_id = %s", (delegation_id,)).fetchone() is None:
                return True  # legacy event created before durable dispatch
            return conn.execute(
                "UPDATE async_delegations SET delivery_claim = %s, delivery_claimed_at = %s, delivery_attempts = delivery_attempts + 1, "
                "updated_at = %s WHERE delegation_id = %s AND delivery_state = 'pending' AND (delivery_claim IS NULL OR delivery_claimed_at < %s)",
                (claim_id, now, now, delegation_id, now - DELEGATION_CLAIM_STALE_SECONDS)).rowcount == 1

    def release_delivery(self, *, delegation_id: DelegationId, claim_id: str) -> bool:
        """Attempts are counted at claim time; once the budget is spent the row converges to terminal ``dropped``."""
        now = time.time()
        with translated(), self._store.connection() as conn:
            capped = conn.execute("UPDATE async_delegations SET delivery_state = 'dropped', delivery_claim = NULL, delivery_claimed_at = NULL, "
                                  "updated_at = %s WHERE delegation_id = %s AND delivery_state = 'pending' AND delivery_claim = %s "
                                  "AND delivery_attempts >= %s", (now, delegation_id, claim_id, DELEGATION_MAX_DELIVERY_ATTEMPTS))
            if capped.rowcount == 1:
                _exhausted_warning(delegation_id)
                return True
            return conn.execute("UPDATE async_delegations SET delivery_claim = NULL, delivery_claimed_at = NULL, updated_at = %s "
                                "WHERE delegation_id = %s AND delivery_state = 'pending' AND delivery_claim = %s",
                                (now, delegation_id, claim_id)).rowcount == 1

    # Give the claim back and refund the attempt it spent.
    def defer_delivery(self, *, delegation_id: DelegationId, claim_id: str) -> bool:
        return self._update_delivery("UPDATE async_delegations SET delivery_claim = NULL, delivery_claimed_at = NULL, "
                                     "delivery_attempts = GREATEST(0, delivery_attempts - 1), updated_at = %s "
                                     "WHERE delegation_id = %s AND delivery_state = 'pending' AND delivery_claim = %s",
                                     (time.time(), delegation_id, claim_id))

    def drop_delivery(self, *, delegation_id: DelegationId, claim_id: str) -> bool:
        return self._update_delivery("UPDATE async_delegations SET delivery_state = 'dropped', updated_at = %s, delivery_claim = NULL, "
                                     "delivery_claimed_at = NULL WHERE delegation_id = %s AND delivery_state = 'pending' AND delivery_claim = %s",
                                     (time.time(), delegation_id, claim_id))

    def complete_delivery(self, *, delegation_id: DelegationId, claim_id: str) -> bool:
        now = time.time()
        return self._update_delivery("UPDATE async_delegations SET delivery_state = 'delivered', delivered_at = %s, updated_at = %s, "
                                     "delivery_claim = NULL, delivery_claimed_at = NULL WHERE delegation_id = %s "
                                     "AND delivery_state = 'pending' AND delivery_claim = %s", (now, now, delegation_id, claim_id))

    # A delivered completion goes back to pending (dropped once its attempts are spent); the caller offers the returned completion after
    # the commit.
    def reopen_admitted_completion(self, *, delegation_id: DelegationId) -> Optional[PendingCompletion]:
        now = time.time()
        with translated(), self._store.connection() as conn:
            exhausted = conn.execute("UPDATE async_delegations SET delivery_state = 'dropped', updated_at = %s WHERE delegation_id = %s "
                                     "AND delivery_state = 'delivered' AND delivery_attempts >= %s",
                                     (now, delegation_id, DELEGATION_MAX_DELIVERY_ATTEMPTS))
            if exhausted.rowcount == 1:
                _exhausted_warning(delegation_id)
                return None
            reopened = conn.execute("UPDATE async_delegations SET delivery_state = 'pending', delivered_at = NULL, updated_at = %s "
                                    "WHERE delegation_id = %s AND delivery_state = 'delivered' AND event_json IS NOT NULL", (now, delegation_id))
            if reopened.rowcount != 1:
                return None
            rows = conn.execute("SELECT delegation_id, event_json, completed_at, dispatched_at FROM async_delegations WHERE delegation_id = %s",
                                (delegation_id,)).fetchall()
            offered = _replay_pending(conn, rows, now)
            return offered[0] if offered else None

    # The cleanup of a dispatch whose submit was never scheduled.
    def delete_unscheduled_delegation(self, *, delegation_id: DelegationId) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("DELETE FROM async_delegations WHERE delegation_id = %s", (delegation_id,))

    # The caller redacts ``result``.
    def get_delegation(self, *, delegation_id: DelegationId) -> Optional[DelegationRecord]:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT origin_session, state, dispatched_at, completed_at, result_json, delivery_state, delivery_attempts, "
                               "origin_session_id FROM async_delegations WHERE delegation_id = %s", (delegation_id,)).fetchone()
        return None if row is None else DelegationRecord(
            delegation_id=delegation_id, origin_session=row[0], state=row[1], dispatched_at=row[2], completed_at=row[3],
            result=json.loads(row[4]) if row[4] else None, delivery_state=DeliveryState(row[5]), delivery_attempts=row[6],
            origin_session_id=row[7] or "")

    # A session's delegations finished inside the failure window, newest first; the caller expands failed tasks.
    def list_finished_delegations(self, *, origin_ui_session_id: str = "", parent_session_id: str = "", limit: int = 20,
                                  now: Optional[float] = None) -> tuple[FinishedDelegationRow, ...]:
        selectors = [(col, val) for col, val in (("origin_ui_session_id", origin_ui_session_id), ("parent_session_id", parent_session_id)) if val]
        if not selectors:
            return ()
        cutoff = (now if now is not None else time.time()) - DELEGATION_FAILURE_WINDOW_SECONDS
        owner_sql = " OR ".join(f"{col} = %s" for col, _ in selectors)
        with translated(), self._store.connection() as conn:
            rows = conn.execute(f"SELECT delegation_id, state, dispatched_at, completed_at, task_json, result_json FROM async_delegations "
                                f"WHERE ({owner_sql}) AND state != 'running' AND completed_at >= %s ORDER BY completed_at DESC LIMIT %s",
                                (*(val for _, val in selectors), cutoff, limit)).fetchall()
        return tuple(FinishedDelegationRow(delegation_id=DelegationId(did), state=state, dispatched_at=dispatched_at, completed_at=completed_at,
                                           task=_json_object(task_json), result=_json_object(result_json))
                     for did, state, dispatched_at, completed_at, task_json, result_json in rows)

    # The candidates of ``recover_abandoned_delegations``, with the ``updated_at`` its conditional update compares.
    def list_inflight_delegations(self) -> tuple[InflightDelegation, ...]:
        with translated(), self._store.connection() as conn:
            rows = conn.execute("SELECT delegation_id, origin_session, origin_ui_session_id, parent_session_id, dispatched_at, owner_pid, "
                                "owner_started_at, task_json, origin_session_id, result_json, state, updated_at FROM async_delegations "
                                "WHERE state = 'running'").fetchall()
        return tuple(InflightDelegation(
            delegation_id=DelegationId(did), origin_session=session_key, origin_ui_session_id=origin_ui, parent_session_id=parent_id,
            dispatched_at=dispatched_at, owner_pid=pid, owner_started_at=started, task=json.loads(task_json or "{}"),
            origin_session_id=origin_sid or "", result=json.loads(result_json) if result_json else None, state=last_state, updated_at=updated_at)
            for (did, session_key, origin_ui, parent_id, dispatched_at, pid, started, task_json, origin_sid, result_json, last_state,
                 updated_at) in rows)

    def has_replayable_completions(self) -> bool:
        with translated(), self._store.connection() as conn:
            return conn.execute("SELECT 1 FROM async_delegations WHERE state != 'running' AND delivery_state = 'pending' "
                                "AND event_json IS NOT NULL LIMIT 1").fetchone() is not None

    # The owner stamps of the completions ``sweep_orphaned_completions`` would consider.
    def list_orphan_completion_owners(self, *, now: float) -> frozenset[RecordedOwner]:
        with translated(), self._store.connection() as conn:
            rows = conn.execute(f"SELECT DISTINCT owner_pid, owner_started_at FROM async_delegations WHERE {_ORPHAN_WHERE}",
                                (now - DELEGATION_ORPHAN_STALE_SECONDS, now - DELEGATION_CLAIM_STALE_SECONDS)).fetchall()
        return frozenset(RecordedOwner(pid=pid, started_at=started) for pid, started in rows)

    def list_orphan_completions(self, *, now: float) -> tuple[OrphanCompletion, ...]:
        with translated(), self._store.connection() as conn:
            rows = conn.execute(f"SELECT delegation_id, owner_pid, owner_started_at, updated_at FROM async_delegations WHERE {_ORPHAN_WHERE} "
                                "ORDER BY completed_at NULLS FIRST, delegation_id",
                                (now - DELEGATION_ORPHAN_STALE_SECONDS, now - DELEGATION_CLAIM_STALE_SECONDS)).fetchall()
        return tuple(OrphanCompletion(delegation_id=DelegationId(did), owner=RecordedOwner(pid=pid, started_at=started), updated_at=updated_at)
                     for did, pid, started, updated_at in rows)

    # The completions ``sweep_orphaned_completions`` returns for the same arguments, read before its drops commit.
    def list_orphan_completion_offers(self, *, now: float, exclude_ids: frozenset[DelegationId] = frozenset(),
                                      dead_owners: frozenset[RecordedOwner], lost_ids: frozenset[DelegationId] = frozenset()) -> tuple[PendingCompletion, ...]:
        with translated(), self._store.connection() as conn:
            rows = conn.execute("SELECT delegation_id, event_json, completed_at, dispatched_at, owner_pid, owner_started_at, delivery_attempts "
                                f"FROM async_delegations WHERE {_ORPHAN_WHERE} ORDER BY completed_at NULLS FIRST, delegation_id",
                                (now - DELEGATION_ORPHAN_STALE_SECONDS, now - DELEGATION_CLAIM_STALE_SECONDS)).fetchall()
        return tuple(
            PendingCompletion(delegation_id=DelegationId(did), event=json.loads(payload), completed_at=completed_at, dispatched_at=dispatched_at)
            for did, payload, completed_at, dispatched_at, pid, started, attempts in rows
            if (did in lost_ids or (did not in exclude_ids and RecordedOwner(pid=pid, started_at=started) in dead_owners))
            and (attempts or 0) < DELEGATION_MAX_DELIVERY_ATTEMPTS and not _past_replay_age(now, completed_at, dispatched_at))

    # The completion ``reopen_admitted_completion`` returns, read before the reopen commits.
    def get_admitted_completion(self, *, delegation_id: DelegationId) -> Optional[PendingCompletion]:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT event_json, completed_at, dispatched_at, delivery_attempts FROM async_delegations "
                               "WHERE delegation_id = %s AND delivery_state = 'delivered' AND event_json IS NOT NULL", (delegation_id,)).fetchone()
        if row is None or row[3] >= DELEGATION_MAX_DELIVERY_ATTEMPTS or _past_replay_age(time.time(), row[1], row[2]):
            return None
        return PendingCompletion(delegation_id=delegation_id, event=json.loads(row[0]), completed_at=row[1], dispatched_at=row[2])
