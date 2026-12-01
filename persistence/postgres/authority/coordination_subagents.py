"""The subagent-record verbs of the coordination repository: the ``resumable_subagents`` rows of the bound profile's schema.

The record columns are typed; ``record_json`` (a text column) holds the run record the caller decodes as ``document``, and the
verbs read and merge its keys through ``jsonb``. A write whose record the caller computed from a row it read applies only while
the stored row still equals that row, compared inside the write after the row id's advisory lock, so two writers of one record
serialize. The parent-supersession check walks the compression chain on the verb's own connection.
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping, Sequence
from typing import Any, Literal, Optional, cast

import psycopg

from persistence import DelegationId, JsonValue, PersistenceError, SessionId
from persistence.authority.subagents import (
    AUTO_RESUME_CANCELLED, AUTO_RESUME_MAX_ATTEMPTS, GATEWAY_SHUTDOWN, SUBAGENT_EXPIRED_RETENTION_SECONDS, AutoRefusal,
    AutoResumeClaim, AutoStart, DelegationRoute, GaveUpCompletion, GiveUpOutcome, SubagentLimits, SubagentRecord,
    SubagentRecovery, SubagentState, SubagentWrite, parent_superseded_note,
)

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import chain_ids, lock_ids

__all__ = ["KEEP_WAITING_UNITS_SQL", "Subagents", "recover_subagents"]

_COLUMNS = "subagent_id, state, pinned, stop_cause, owner_pid, owner_started_at, record_json, created_at, updated_at, expires_at"
# A written run record never carries the columns or the marks of a claim no run has started yet.
_RUN_ONLY = ("state", "stop_cause", "auto_claim", "auto_cancel")
_CANCEL_STATES = (SubagentState.SUPERSEDED, SubagentState.STOPPED)
_DOC = "record_json::jsonb"

# A promised record no give-up failure was delivered for: its parent is owed exactly one report.
OWED_SQL = f"(COALESCE({_DOC} ->> 'auto_promised', '') = 'true' AND ({_DOC} ->> 'auto_gave_up') IS NULL)"
# The one marker of a debt the parent cleared: ``auto_promised`` false, set in the same write as the cancel.
_CANCEL_DEBT_KEY = "'auto_promised', false"
# The ledger prune keeps the unit row a waiting child reports on: a silent unit is 'delivered', the first kind the count cap
# deletes, and the child's give-up failure is routed through that row.
KEEP_WAITING_UNITS_SQL = (
    f" AND delegation_id NOT IN (SELECT {_DOC} ->> 'unit_id' FROM resumable_subagents WHERE state IN ('resumable','expired') "
    f"AND {OWED_SQL} AND {_DOC} ->> 'unit_id' IS NOT NULL)")


def _record(row: Sequence[Any]) -> SubagentRecord:
    sid, state, pinned, cause, pid, started, raw, created, updated, expires = row
    return SubagentRecord(subagent_id=sid, state=SubagentState(state), pinned=bool(pinned), stop_cause=cause, owner_pid=pid,
                          owner_started_at=started, document=json.loads(raw or "{}"), created_at=created, updated_at=updated, expires_at=expires)


def _row(conn: psycopg.Connection, sid: str) -> Optional[SubagentRecord]:
    got = conn.execute(f"SELECT {_COLUMNS} FROM resumable_subagents WHERE subagent_id = %s", (sid,)).fetchone()
    return None if got is None else _record(got)


def _rows(conn: psycopg.Connection, sql: str, params: Sequence[Any] = ()) -> tuple[SubagentRecord, ...]:
    return tuple(_record(row) for row in conn.execute(sql, params).fetchall())


def _upsert(conn: psycopg.Connection, sid: str, write: SubagentWrite, now: float) -> None:
    record = {k: v for k, v in write.document.items() if k not in _RUN_ONLY}
    conn.execute(
        """INSERT INTO resumable_subagents (subagent_id, state, pinned, stop_cause, owner_pid, owner_started_at,
               record_json, created_at, updated_at, expires_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (subagent_id) DO UPDATE SET state = EXCLUDED.state, pinned = EXCLUDED.pinned,
               stop_cause = EXCLUDED.stop_cause, owner_pid = EXCLUDED.owner_pid,
               owner_started_at = EXCLUDED.owner_started_at, record_json = EXCLUDED.record_json,
               updated_at = EXCLUDED.updated_at, expires_at = EXCLUDED.expires_at""",
        (sid, SubagentState(write.state).value, int(write.pinned), write.stop_cause, write.owner_pid, write.owner_started_at,
         json.dumps(record, ensure_ascii=False, default=str), now, now, write.expires_at))


def _apply_limits(conn: psycopg.Connection, limits: SubagentLimits, now: float) -> None:
    """TTL un-pins and retires a record; beyond the cap the oldest pins drop (the row stays continuable)."""
    conn.execute("UPDATE resumable_subagents SET pinned = 0, state = 'expired' WHERE expires_at IS NOT NULL "
                 "AND expires_at <= %s AND state IN ('resumable','completed','stopped','superseded')", (now,))
    conn.execute(f"DELETE FROM resumable_subagents WHERE state = 'expired' AND updated_at < %s AND NOT {OWED_SQL}",
                 (now - SUBAGENT_EXPIRED_RETENTION_SECONDS - limits.ttl_hours * 3600,))
    conn.execute("UPDATE resumable_subagents SET pinned = 0 WHERE pinned = 1 AND subagent_id NOT IN ("
                 "SELECT subagent_id FROM resumable_subagents WHERE pinned = 1 ORDER BY updated_at DESC LIMIT %s)",
                 (max(limits.max_resumable, 0),))


def _note(conn: psycopg.Connection, sid: str, *, state: Optional[SubagentState], note: str, now: float,
          from_states: Sequence[SubagentState] = (SubagentState.RESUMABLE,), unpin: bool = False, unstarted_claim: bool = False) -> bool:
    """Record why the scheduler will not (or no longer) run this record; *state* moves it when given (a cancel state also clears
    its debt). *unstarted_claim*: also a record an automatic continue claimed whose run has not started (``auto_claim``)."""
    debt = f", {_CANCEL_DEBT_KEY}" if state in _CANCEL_STATES else ""
    sets = f"record_json = (({_DOC} || jsonb_build_object('auto_note', %s::text{debt})) - 'auto_claim')::text, updated_at = %s"
    params: list[Any] = [note, now]
    if state:
        sets += ", state = %s" + (", pinned = 0" if unpin else "")
        params.append(SubagentState(state).value)
    claimed = f" OR (state = 'claimed' AND ({_DOC} ->> 'auto_claim') IS NOT NULL)" if unstarted_claim else ""
    params += [sid, [SubagentState(s).value for s in from_states]]
    return conn.execute(f"UPDATE resumable_subagents SET {sets} WHERE subagent_id = %s AND (state = ANY(%s){claimed})", params).rowcount == 1


def _cancel_expired(conn: psycopg.Connection, sid: str, note: str, now: float) -> bool:
    """A cancel that lands after the TTL moved an owed record to ``expired`` but before a tick reported it."""
    return conn.execute(f"UPDATE resumable_subagents SET record_json = ({_DOC} || jsonb_build_object('auto_note', %s::text, "
                        f"{_CANCEL_DEBT_KEY}))::text, updated_at = %s WHERE subagent_id = %s AND state = 'expired' AND {OWED_SQL}",
                        (note, now, sid)).rowcount == 1


def _cancel_manual_claim(conn: psycopg.Connection, sid: str, *, state: SubagentState, note: str, now: float) -> bool:
    """A cancel that lands while the parent's own continue holds the row (``claimed``, no ``auto_claim``) before it ran: the decision
    rides on the row (``auto_cancel``) for the hand-back."""
    return conn.execute(f"UPDATE resumable_subagents SET record_json = ({_DOC} || jsonb_build_object('auto_cancel', "
                        f"jsonb_build_object('state', %s::text, 'note', %s::text)))::text, updated_at = %s WHERE subagent_id = %s "
                        f"AND state = 'claimed' AND ({_DOC} ->> 'auto_claim') IS NULL",
                        (SubagentState(state).value, note, now, sid)).rowcount == 1


def _superseded_reason(conn: psycopg.Connection, parent_sid: str) -> Optional[str]:
    """Why the parent no longer wants its child resumed, from the live tip of its compression chain, read on *conn* (inside a write
    transaction nothing the parent does lands between this answer and the write acting on it)."""
    tip = conn.execute("SELECT ended_at, end_reason FROM sessions WHERE id = %s", (chain_ids(conn, parent_sid)[-1],)).fetchone()
    if tip is None:
        return parent_superseded_note(None, tip_exists=False)
    return parent_superseded_note(tip[1] if tip[0] is not None else None, tip_exists=True)


def _unstarted_auto_claim(record: SubagentRecord) -> bool:
    return record.state == SubagentState.CLAIMED and bool(record.document.get("auto_claim"))


def _attempts(record: SubagentRecord) -> int:
    return int(cast(Any, record.document.get("auto_attempts")) or 0)


def _refund(conn: psycopg.Connection, sid: str) -> None:
    conn.execute(f"UPDATE resumable_subagents SET record_json = ({_DOC} || jsonb_build_object('auto_attempts', "
                 f"GREATEST(COALESCE(({_DOC} ->> 'auto_attempts')::bigint, 1) - 1, 0)))::text WHERE subagent_id = %s", (sid,))


def _insert_completion(conn: psycopg.Connection, completion: GaveUpCompletion, now: float) -> None:
    """The give-up's failed completion on its own ledger row, pending, never replacing a row."""
    evt, result = completion.event, completion.result
    task = {k: evt.get(k) for k in ("goal", "goals", "context", "toolsets", "role", "model", "is_batch")}
    conn.execute(
        "INSERT INTO async_delegations (delegation_id, origin_session, origin_ui_session_id, parent_session_id, state, dispatched_at, "
        "completed_at, updated_at, event_json, result_json, delivery_state, delivery_attempts, owner_pid, owner_started_at, task_json, "
        "origin_session_id) VALUES (%s, %s, %s, %s, 'failed', %s, %s, %s, %s, %s, 'pending', 0, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
        (evt["delegation_id"], evt.get("session_key") or "", evt.get("origin_ui_session_id") or "", evt.get("parent_session_id"),
         evt.get("dispatched_at") or now, evt.get("completed_at") or now, now, json.dumps(evt), json.dumps(result), completion.owner_pid,
         completion.owner_started_at, json.dumps(task), evt.get("origin_session_id") or ""))


def recover_subagents(conn: psycopg.Connection, recoveries: Sequence[SubagentRecovery], limits: Optional[SubagentLimits], now: float) -> None:
    """Boot recovery's subagent half, on the recovery's own transaction: each record still held by the same dead owner (``running`` or
    ``claimed``, read under the record's lock) is written as given, the limits applied after each."""
    lock_ids(conn, [recovery.subagent_id for recovery in recoveries])
    for recovery in recoveries:
        got = conn.execute("SELECT state, owner_pid, owner_started_at FROM resumable_subagents WHERE subagent_id = %s",
                           (recovery.subagent_id,)).fetchone()
        if got is None or got[0] not in ("running", "claimed") or (got[1], got[2]) != (recovery.owner_pid, recovery.owner_started_at):
            continue
        _upsert(conn, recovery.subagent_id, recovery.write, now)
        if limits is not None:
            _apply_limits(conn, limits, now)


class _RouteMoved(Exception):
    """Rolls a give-up back when its unit row changed since the caller built the completion."""


def _at(now: Optional[float]) -> float:
    return time.time() if now is None else now


class Subagents:
    """The subagent-record verbs of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # ── reads ────────────────────────────────────────────────────────────

    def get_subagent(self, *, subagent_id: str) -> Optional[SubagentRecord]:
        with translated(), self._store.connection() as conn:
            return _row(conn, subagent_id)

    def list_inflight_subagents(self) -> tuple[SubagentRecord, ...]:
        with translated(), self._store.connection() as conn:
            return _rows(conn, f"SELECT {_COLUMNS} FROM resumable_subagents WHERE state IN ('running','claimed')")

    def list_continuable_subagents(self, *, unit_id: str) -> tuple[str, ...]:
        with translated(), self._store.connection() as conn:
            return tuple(sid for (sid,) in conn.execute(
                f"SELECT subagent_id FROM resumable_subagents WHERE state = 'resumable' AND COALESCE({_DOC} ->> 'unit_id', "
                f"{_DOC} ->> 'delegation_id') = %s ORDER BY created_at", (unit_id,)).fetchall())

    def list_pinned_subagents(self, *, max_resumable: int, now: Optional[float] = None) -> tuple[SubagentRecord, ...]:
        """A read that never creates the store: a schema nothing has touched has nothing pinned."""
        with translated():
            if not self._store.is_initialized():
                return ()
        with translated(), self._store.connection() as conn:
            return _rows(conn, f"SELECT {_COLUMNS} FROM resumable_subagents WHERE pinned = 1 AND state IN ('resumable','superseded',"
                               "'running','claimed') AND (expires_at IS NULL OR expires_at > %s) ORDER BY updated_at DESC LIMIT %s",
                         (_at(now), max(max_resumable, 0)))

    def list_auto_resume_candidates(self, *, owed_only: bool = False) -> tuple[SubagentRecord, ...]:
        with translated(), self._store.connection() as conn:
            return _rows(conn, f"SELECT {_COLUMNS} FROM resumable_subagents WHERE (state = 'resumable' OR (state = 'expired' AND "
                               f"{OWED_SQL}))" + (f" AND {OWED_SQL}" if owed_only else "") + " ORDER BY updated_at")

    def has_owed_subagents(self) -> bool:
        """A read that never creates the store: a schema nothing has touched owes nothing."""
        try:
            with translated():
                if not self._store.is_initialized():
                    return False
            with translated(), self._store.connection() as conn:
                return conn.execute(f"SELECT 1 FROM resumable_subagents WHERE state IN ('resumable','expired') AND {OWED_SQL} "
                                    "LIMIT 1").fetchone() is not None
        except PersistenceError:  # unreadable here: the caller's writer pass decides
            return True

    def list_waiting_subagents(self, *, now: Optional[float] = None) -> tuple[SubagentRecord, ...]:
        with translated(), self._store.connection() as conn:
            return _rows(conn, f"SELECT {_COLUMNS} FROM resumable_subagents WHERE state = 'resumable' AND {OWED_SQL} "
                               "AND (expires_at IS NULL OR expires_at > %s)", (_at(now),))

    def subagent_parent_superseded(self, *, parent_session_id: SessionId) -> Optional[str]:
        with translated(), self._store.connection() as conn:
            return _superseded_reason(conn, str(parent_session_id))

    def get_delegation_route(self, *, delegation_id: DelegationId) -> Optional[DelegationRoute]:
        with translated(), self._store.connection() as conn:
            got = conn.execute("SELECT origin_session, origin_ui_session_id, parent_session_id, origin_session_id, task_json, "
                               "result_json, dispatched_at, updated_at FROM async_delegations WHERE delegation_id = %s",
                               (str(delegation_id),)).fetchone()
        if got is None:
            return None
        origin, origin_ui, parent, origin_sid, task_json, result_json, dispatched_at, updated_at = got
        return DelegationRoute(delegation_id=DelegationId(str(delegation_id)), origin_session=origin, origin_ui_session_id=origin_ui,
                               parent_session_id=parent, origin_session_id=origin_sid or "", task=json.loads(task_json) if task_json else None,
                               result=json.loads(result_json) if result_json else None, dispatched_at=dispatched_at, updated_at=updated_at)

    # ── run records ──────────────────────────────────────────────────────

    def put_subagent(self, *, subagent_id: str, write: SubagentWrite, expected: Optional[SubagentRecord],
                     limits: Optional[SubagentLimits] = None, now: Optional[float] = None) -> bool:
        at = _at(now)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [subagent_id])
            if _row(conn, subagent_id) != expected:
                return False
            _upsert(conn, subagent_id, write, at)
            if limits is not None:
                _apply_limits(conn, limits, at)
            return True

    def start_auto_resumed_run(self, *, subagent_id: str, write: SubagentWrite, expected: SubagentRecord, owner_pid: int,
                               now: Optional[float] = None) -> AutoStart:
        """The run-start write of a run the scheduler started gives the parent its last word first: the parent's decision stays on the
        row and the attempt is refunded."""
        at = _at(now)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [subagent_id])
            row = _row(conn, subagent_id)
            if row is not None and _unstarted_auto_claim(row) and row.owner_pid == owner_pid:
                reason = _superseded_reason(conn, str(row.document["auto_claim"]))
                if not reason:
                    if row != expected:
                        return AutoStart(written=False, cancelled=None)
                    _upsert(conn, subagent_id, write, at)
                    return AutoStart(written=True, cancelled=None)
                _note(conn, subagent_id, state=SubagentState.SUPERSEDED, note=reason, now=at, from_states=(), unstarted_claim=True)
            elif row is not None and row.state in (SubagentState.STOPPED, SubagentState.SUPERSEDED):
                reason = row.document.get("auto_note") or "its parent stopped it"
            else:
                return AutoStart(written=False, cancelled=f"{AUTO_RESUME_CANCELLED}: the record moved ({row.state.value if row else 'gone'})")
            _refund(conn, subagent_id)
            return AutoStart(written=False, cancelled=f"{AUTO_RESUME_CANCELLED}: {reason}")

    def checkpoint_subagent(self, *, subagent_id: str, cwd: str, repo_baselines: Mapping[str, JsonValue], now: Optional[float] = None) -> bool:
        at = _at(now)
        with translated(), self._store.connection() as conn:
            return conn.execute(f"UPDATE resumable_subagents SET record_json = ({_DOC} || jsonb_build_object('cwd', %s::text, "
                                "'repo_baselines', %s::jsonb))::text, updated_at = %s WHERE subagent_id = %s AND state = 'running'",
                                (cwd, json.dumps(repo_baselines), at, subagent_id)).rowcount == 1

    def mark_subagents_gateway_shutdown(self, *, owner_pid: int) -> int:
        with translated(), self._store.connection() as conn:
            return conn.execute("UPDATE resumable_subagents SET stop_cause = %s WHERE state = 'running' AND owner_pid = %s",
                                (GATEWAY_SHUTDOWN, owner_pid)).rowcount

    def apply_subagent_limits(self, *, limits: SubagentLimits, subagent_id: Optional[str] = None,
                              now: Optional[float] = None) -> Optional[SubagentRecord]:
        at = _at(now)
        with translated(), self._store.connection() as conn:
            _apply_limits(conn, limits, at)
            return None if subagent_id is None else _row(conn, subagent_id)

    # ── continue ─────────────────────────────────────────────────────────

    def claim_subagent(self, *, subagent_id: str, expected_state: SubagentState, owner_pid: int, owner_started_at: Optional[int],
                       now: Optional[float] = None) -> bool:
        at = _at(now)
        with translated(), self._store.connection() as conn:
            return conn.execute(
                f"UPDATE resumable_subagents SET state = 'claimed', owner_pid = %s, owner_started_at = %s, updated_at = %s, "
                f"record_json = ({_DOC} || jsonb_build_object({_CANCEL_DEBT_KEY}))::text WHERE subagent_id = %s AND state = %s",
                (owner_pid, owner_started_at, at, subagent_id, SubagentState(expected_state).value)).rowcount == 1

    def hand_back_subagent(self, *, subagent_id: str, state: SubagentState, promised: Optional[bool] = None,
                           owner_pid: Optional[int] = None) -> None:
        """A stop that landed during the claim (``auto_cancel``) wins over handing a promise back."""
        mine, where = (" AND owner_pid = %s", (subagent_id, owner_pid)) if owner_pid is not None else ("", (subagent_id,))
        with translated(), self._store.connection() as conn:
            got = conn.execute(f"SELECT record_json FROM resumable_subagents WHERE subagent_id = %s AND state = 'claimed'{mine} FOR UPDATE",
                               where).fetchone()
            if got is None:
                return
            document = json.loads(got[0] or "{}")
            target, hand_promised, unpin = SubagentState(state).value, promised, ""
            cancel = document.get("auto_cancel") or {}
            if cancel.get("state"):  # the parent cancelled it during the claim: no automatic resume, no report
                hand_promised = False
                if target == "resumable":
                    target, document["auto_note"] = cancel["state"], cancel.get("note")
                    unpin = ", pinned = 0" if target == "stopped" else ""
            if hand_promised is not None:
                document["auto_promised"] = bool(hand_promised)
            document.pop("auto_claim", None)
            document.pop("auto_cancel", None)
            conn.execute(f"UPDATE resumable_subagents SET record_json = %s, state = %s{unpin} WHERE subagent_id = %s AND state = 'claimed'{mine}",
                         (json.dumps(document, ensure_ascii=False, default=str), target, *where))

    # ── automatic resume ─────────────────────────────────────────────────

    def note_subagent(self, *, subagent_id: str, note: str, state: Optional[SubagentState] = None,
                      from_states: Sequence[SubagentState] = (SubagentState.RESUMABLE,), unpin: bool = False,
                      unstarted_claim: bool = False, now: Optional[float] = None) -> bool:
        at = _at(now)
        with translated(), self._store.connection() as conn:
            return _note(conn, subagent_id, state=state, note=note, now=at, from_states=from_states, unpin=unpin, unstarted_claim=unstarted_claim)

    def cancel_expired_subagent(self, *, subagent_id: str, note: str, now: Optional[float] = None) -> bool:
        at = _at(now)
        with translated(), self._store.connection() as conn:
            return _cancel_expired(conn, subagent_id, note, at)

    def cancel_manual_subagent_claim(self, *, subagent_id: str, state: Literal[SubagentState.STOPPED, SubagentState.SUPERSEDED], note: str,
                                     now: Optional[float] = None) -> bool:
        at = _at(now)
        with translated(), self._store.connection() as conn:
            return _cancel_manual_claim(conn, subagent_id, state=state, note=note, now=at)

    def claim_auto_resume(self, *, subagent_id: str, expected_attempts: int, parent_session_id: SessionId, owner_pid: int,
                          owner_started_at: Optional[int], now: Optional[float] = None) -> AutoResumeClaim:
        """ONE write re-reads the row, re-runs supersession on that connection and, only while it is still ``resumable``, unsuperseded,
        uncancelled and under the cap, claims it and spends the attempt before it runs."""
        at = _at(now)
        parent_sid = str(parent_session_id)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [subagent_id])
            row = _row(conn, subagent_id)
            if (row is None or row.state != SubagentState.RESUMABLE or row.document.get("auto_off") or not row.document.get("auto_promised")
                    or _attempts(row) != expected_attempts or expected_attempts >= AUTO_RESUME_MAX_ATTEMPTS):
                return AutoResumeClaim(record=None, superseded=None)
            if reason := _superseded_reason(conn, parent_sid):
                _note(conn, subagent_id, state=SubagentState.SUPERSEDED, note=reason, now=at)
                return AutoResumeClaim(record=None, superseded=reason)
            conn.execute(
                f"UPDATE resumable_subagents SET state = 'claimed', owner_pid = %s, owner_started_at = %s, updated_at = %s, "
                f"record_json = ({_DOC} || jsonb_build_object('auto_attempts', %s::bigint, 'auto_last_at', %s::double precision, "
                f"'auto_claim', %s::text))::text WHERE subagent_id = %s AND state = 'resumable'",
                (owner_pid, owner_started_at, at, expected_attempts + 1, at, parent_sid, subagent_id))
            return AutoResumeClaim(record=_row(conn, subagent_id), superseded=None)

    def confirm_auto_start(self, *, subagent_id: str) -> Optional[str]:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [subagent_id])
            row = _row(conn, subagent_id)
            if row is None or not _unstarted_auto_claim(row):
                return AUTO_RESUME_CANCELLED
            if reason := _superseded_reason(conn, str(row.document["auto_claim"])):
                _note(conn, subagent_id, state=SubagentState.SUPERSEDED, note=reason, now=time.time(), from_states=(), unstarted_claim=True)
                return f"{AUTO_RESUME_CANCELLED}: {reason}"
            return None

    def settle_auto_refusal(self, *, subagent_id: str, kind: AutoRefusal, attempts: int, note: str, owner_pid: int) -> None:
        if kind == AutoRefusal.CANCELLED:  # the parent's decision already wrote the row: only the attempt is refunded
            merge, params = "jsonb_build_object('auto_attempts', %s::bigint)", (attempts,)
        elif kind == AutoRefusal.TRANSIENT:
            merge, params = "jsonb_build_object('auto_attempts', %s::bigint, 'auto_note', %s::text)", (attempts, note)
        else:
            merge, params = "jsonb_build_object('auto_off', %s::text, 'auto_note', %s::text)", (note, note)
        with translated(), self._store.connection() as conn:
            conn.execute(f"UPDATE resumable_subagents SET record_json = (({_DOC} || {merge}) - 'auto_claim')::text, "
                         "state = CASE WHEN state = 'claimed' AND owner_pid = %s THEN 'resumable' ELSE state END WHERE subagent_id = %s",
                         (*params, owner_pid, subagent_id))

    def give_up_auto_resume(self, *, subagent_id: str, reason: str, completion: Optional[GaveUpCompletion],
                            now: Optional[float] = None) -> GiveUpOutcome:
        """ONE write marks the record and records its one failed completion as its own pending ledger row, so a crash on either side of
        the commit leaves the report replayable and never doubled."""
        at = _at(now)
        try:
            with translated(), self._store.connection() as conn:
                if conn.execute(
                        f"UPDATE resumable_subagents SET record_json = ({_DOC} || jsonb_build_object('auto_gave_up', %s::text, "
                        "'auto_off', %s::text, 'auto_note', %s::text))::text, updated_at = %s WHERE subagent_id = %s "
                        f"AND state IN ('resumable','expired') AND {OWED_SQL}",  # a cancel since the caller read it cleared the debt
                        (reason, reason, reason, at, subagent_id)).rowcount != 1:
                    return GiveUpOutcome.NOT_OWED
                if completion is None:
                    return GiveUpOutcome.NO_ROUTE
                got = conn.execute("SELECT updated_at FROM async_delegations WHERE delegation_id = %s FOR UPDATE",
                                   (str(completion.unit_id),)).fetchone()
                if got is None:  # pruning keeps a waiting child's unit row: only a nested or joined child has none
                    return GiveUpOutcome.NO_ROUTE
                if got[0] != completion.unit_updated_at:
                    raise _RouteMoved
                _insert_completion(conn, completion, at)
                return GiveUpOutcome.RECORDED
        except _RouteMoved:
            return GiveUpOutcome.ROUTE_MOVED

    def supersede_subagents_for_session(self, *, note: str, session_key: str = "", origin_ui_session_id: str = "",
                                        parent_session_id: str = "", promised_only: bool = False) -> int:
        selectors = [(col, val) for col, val in (("origin_session", session_key), ("origin_ui_session_id", origin_ui_session_id),
                                                 ("parent_session_id", parent_session_id)) if val]
        if not selectors:
            return 0
        owed_only = f" AND {OWED_SQL}" if promised_only else ""
        now = time.time()
        with translated(), self._store.connection() as conn:
            where = " OR ".join(f"{col} = %s" for col, _ in selectors)
            units = {row[0] for row in conn.execute(f"SELECT delegation_id FROM async_delegations WHERE {where}", [val for _, val in selectors])}
            rows = conn.execute(f"SELECT subagent_id, {_DOC} ->> 'unit_id' FROM resumable_subagents WHERE state = 'claimed' "
                                f"OR (state = 'resumable'{owed_only}) OR (state = 'expired' AND {OWED_SQL})").fetchall()
            return sum(_note(conn, sid, state=SubagentState.SUPERSEDED, note=note, now=now, unstarted_claim=True)
                       or _cancel_expired(conn, sid, note, now)
                       or _cancel_manual_claim(conn, sid, state=SubagentState.SUPERSEDED, note=note, now=now)
                       for sid, unit in rows if unit in units)

    def dismiss_subagent(self, *, expected: SubagentRecord, note: str, now: Optional[float] = None) -> Optional[Literal["dismissed", "recorded"]]:
        at = _at(now)
        sid = expected.subagent_id
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [sid])
            record = _row(conn, sid)
            if record is None or record != expected:
                return None
            if record.state == SubagentState.CLAIMED and not record.document.get("auto_claim"):
                # The parent's continue goes on; if it is refused the hand-back ends the row ``stopped``.
                return "recorded" if _cancel_manual_claim(conn, sid, state=SubagentState.STOPPED, note=note, now=at) else None
            done = (_note(conn, sid, state=SubagentState.STOPPED, note=note, now=at,
                          from_states=(SubagentState.RESUMABLE, SubagentState.SUPERSEDED), unpin=True, unstarted_claim=True)
                    or _cancel_expired(conn, sid, note, at))
            return "dismissed" if done else None
