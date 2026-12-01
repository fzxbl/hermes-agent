"""The admission lifecycle writes after ``admit``: claim, return, settle, cancel, steer, unknown marking, rehoming, retargeting,
boot recovery and the operator's resolution.

Each verb is one transaction: the epoch fence (``FOR SHARE``), then the session's lock, then the checks and writes. Holding the
session's lock from the first read to the commit is what makes the FIFO exact: two claims of one session cannot both see the
head queued, and a settlement cannot interleave with the recovery or resolution that marks the same row. The worker ledger
tables are not part of this backend's schema, so no worker row blocks a claim, binds a return or is retired by a settlement.
"""

from __future__ import annotations

import json
from typing import Any, Iterable, Literal, Mapping, Optional

import psycopg

from persistence.authority.admissions import (
    ANY_HEAD, AdmissionGate, AdmissionRecord, CapturedResult, ClaimedAdmission, TurnBoundary, raise_gate, steer_replayed,
)
from persistence.authority.vocabulary import STEERING
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import one, rows as fetch_rows
from . import admissions_rows as rows
from .admissions_admit import admission_digest
from .admissions_results import close_discarded_turn, has_result, store_result

__all__ = ["Writes"]

_BUMP = "UPDATE sessions SET runtime_revision = runtime_revision + 1 WHERE id = %s"
_OUTCOMES = ("completed", "interrupted", "rejected", "failed")


def _fenced(row: dict, epoch: int, generation: Any) -> bool:
    """Whether ``row`` is a started claim of this owner at this generation."""
    return row["status"] == "started" and row["owner_epoch"] == epoch and type(generation) is int and row["generation"] == generation


class Writes:
    """The lifecycle verbs of the bound profile's ledger."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def claim(self, *, epoch: int, session_id: str, gate: AdmissionGate = None, head: Any = ANY_HEAD) -> ClaimedAdmission | Literal[False] | None:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            raise_gate(gate)
            rows.lock_session(conn, session_id)
            session = rows.session_row(conn, session_id)
            blocked = conn.execute("SELECT status FROM session_admissions WHERE target_session_id = %s AND status IN ('started', 'unknown')",
                                   (session_id,)).fetchall()
            if any(status == "unknown" for (status,) in blocked):
                raise AuthorityRefusal("unknown_execution")
            if blocked:
                return None
            first = one(conn, "SELECT * FROM session_admissions WHERE target_session_id = %s AND status = 'queued' ORDER BY seq LIMIT 1",
                        (session_id,))
            if head is not ANY_HEAD and (first["admission_id"] if first is not None else None) != head:
                return False
            if first is None:
                return None
            generation = session["runtime_generation"] + 1
            conn.execute("UPDATE sessions SET runtime_generation = %s WHERE id = %s", (generation, session_id))
            changed = conn.execute("UPDATE session_admissions SET status = 'started', owner_epoch = %s, generation = %s "
                                   "WHERE admission_id = %s AND status = 'queued'", (epoch, generation, first["admission_id"])).rowcount
            if changed != 1:
                raise AuthorityRefusal("stale_generation")
            started = one(conn, "SELECT * FROM session_admissions WHERE admission_id = %s", (first["admission_id"],))
            # The transcript high-water mark at the claim: a row above it was written by this turn, so settlement can tell this
            # turn's own failed-turn boundary from an earlier one's.
            mark = conn.execute("SELECT COALESCE(MAX(id), 0) FROM messages").fetchone()[0]
            return rows.claimed(started, int(mark), first["owner_epoch"])

    def return_claim(self, *, epoch: int, admission_id: str, generation: int, queued_owner_epoch: Optional[int]) -> AdmissionRecord:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            row = rows.admission_locked(conn, admission_id)
            if row["status"] == "queued" and row["generation"] is None:
                return rows.record(row)
            if not _fenced(row, epoch, generation):
                raise AuthorityRefusal("stale_generation")
            session = rows.session_row(conn, row["target_session_id"])
            bound_steer = conn.execute("SELECT 1 FROM session_admissions WHERE target_session_id = %s AND status = 'terminal' AND outcome = %s "
                                       "AND owner_epoch = %s AND generation = %s LIMIT 1",
                                       (row["target_session_id"], STEERING, epoch, generation)).fetchone()
            if session["runtime_generation"] != generation or bound_steer:
                raise AuthorityRefusal("stale_generation")
            conn.execute("UPDATE session_admissions SET status = 'queued', owner_epoch = %s, generation = NULL "
                         "WHERE admission_id = %s AND status = 'started'", (queued_owner_epoch, admission_id))
            conn.execute("UPDATE sessions SET runtime_generation = %s WHERE id = %s", (generation - 1, row["target_session_id"]))
            return rows.record(one(conn, "SELECT * FROM session_admissions WHERE admission_id = %s", (admission_id,)))

    def settle(self, *, epoch: int, admission_id: str, generation: int, outcome: str, result: Optional[Mapping[str, Any]] = None,
               transfers: Optional[Mapping[str, bool]] = None, boundary: Optional[TurnBoundary] = None) -> AdmissionRecord:
        if outcome not in _OUTCOMES:
            raise AuthorityRefusal("invalid_params")
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            row = rows.admission_locked(conn, admission_id)
            session = rows.session_row(conn, row["target_session_id"])
            if not _fenced(row, epoch, generation) or session["runtime_generation"] != generation:
                raise AuthorityRefusal("stale_generation")
            if boundary is not None:
                close_discarded_turn(conn, row, boundary.notice, replace_after=boundary.replace_after, display_metadata=boundary.display_metadata)
            if result is not None:
                store_result(conn, row, result)
            conn.execute("UPDATE session_admissions SET status = 'terminal', outcome = %s WHERE admission_id = %s", (outcome, admission_id))
            rows.settle_transfers(conn, epoch=epoch, generation=generation, transfers=transfers, outcome=outcome)
            conn.execute(_BUMP, (row["target_session_id"],))
            return rows.record(one(conn, "SELECT * FROM session_admissions WHERE admission_id = %s", (admission_id,)))

    def cancel(self, *, epoch: int, admission_id: str) -> AdmissionRecord:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            row = rows.admission_locked(conn, admission_id)
            if row["status"] == "unknown":
                raise AuthorityRefusal("unknown_execution")
            # A steer in transfer reads as its running claim and settles with it: as started, not cancellable.
            if row["status"] == "started" or row["outcome"] == STEERING:
                raise AuthorityRefusal("stale_generation")
            if row["status"] == "queued":
                rows.cancel_queued(conn, admission_id)
                row = rows.admission(conn, admission_id)
            return rows.record(row)

    def steer(self, *, epoch: int, admission_id: str, generation: int) -> tuple[AdmissionRecord, bool]:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            row = rows.admission_locked(conn, admission_id)
            if steer_replayed(row):
                return rows.record(row), False
            if row["status"] != "queued":
                raise AuthorityRefusal("admission_started")
            if type(generation) is not int or conn.execute(
                    "SELECT 1 FROM session_admissions WHERE target_session_id = %s AND status = 'started' AND owner_epoch = %s AND generation = %s",
                    (row["target_session_id"], epoch, generation)).fetchone() is None:
                raise AuthorityRefusal("session_idle")
            conn.execute("UPDATE session_admissions SET status = 'terminal', outcome = %s, owner_epoch = %s, generation = %s WHERE admission_id = %s",
                         (STEERING, epoch, generation, admission_id))
            return rows.record(rows.admission(conn, admission_id)), True

    def revert_steer(self, *, epoch: int, admission_id: str, generation: int) -> bool:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            row = one(conn, "SELECT target_session_id FROM session_admissions WHERE admission_id = %s", (admission_id,))
            if row is not None:
                rows.lock_session(conn, row["target_session_id"])
            return rows.requeue_transfer(conn, admission_id, epoch, generation)

    def mark_unknown(self, *, epoch: int, admission_id: str, generation: int,
                     transfers: Optional[Mapping[str, bool]] = None) -> Literal["unknown", "terminal"]:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            row = rows.admission_locked(conn, admission_id)
            if row["owner_epoch"] != epoch or row["generation"] != generation:
                raise AuthorityRefusal("stale_generation")
            if row["status"] in ("terminal", "unknown"):
                return row["status"]
            if row["status"] != "started":
                raise AuthorityRefusal("stale_generation")
            conn.execute("UPDATE session_admissions SET status = 'unknown' WHERE admission_id = %s", (admission_id,))
            # A steer it carried is never replayed: interrupted if delivered, else queued again.
            rows.settle_transfers(conn, epoch=epoch, generation=generation, transfers=transfers, outcome="unknown")
            conn.execute(_BUMP, (row["target_session_id"],))
            return "unknown"

    def rehome_queued(self, *, epoch: int, old_session_id: str, new_session_id: str, principal_prefix: str) -> list[str]:
        for value in (old_session_id, new_session_id, principal_prefix):
            rows.text(value)
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            rows.lock_session(conn, old_session_id, new_session_id)
            rows.session_row(conn, new_session_id)
            if conn.execute("SELECT 1 FROM session_admissions WHERE target_session_id = %s AND status = 'unknown'", (old_session_id,)).fetchone():
                return []
            moved = fetch_rows(conn, "SELECT * FROM session_admissions WHERE target_session_id = %s AND status = 'queued' "
                                  "AND starts_with(principal_id, %s) ORDER BY seq", (old_session_id, principal_prefix))
            for row in moved:
                digest = admission_digest(new_session_id, json.loads(row["payload_json"]), row["intent"])
                conn.execute("UPDATE session_admissions SET target_session_id = %s, lineage_json = %s, payload_digest = %s "
                             "WHERE admission_id = %s AND status = 'queued'",
                             (new_session_id, json.dumps([new_session_id]), digest, row["admission_id"]))
            if moved:
                for sid in (old_session_id, new_session_id):
                    conn.execute(_BUMP, (sid,))
            return [row["admission_id"] for row in moved]

    def retarget_local_automation(self, *, epoch: int, session_id: str, principal_id: str, old_targets: Iterable[str],
                                  new_target: str) -> list[str]:
        targets = set(old_targets)
        for value in (session_id, principal_id, new_target, *targets):
            rows.text(value)
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            rows.lock_session(conn, session_id)
            rows.session_row(conn, new_target)
            if conn.execute("SELECT 1 FROM session_admissions WHERE target_session_id = %s AND status = 'unknown'", (session_id,)).fetchone():
                return []
            moved: list[str] = []
            for row in fetch_rows(conn, "SELECT * FROM session_admissions WHERE target_session_id = %s AND status = 'queued' "
                                     "AND principal_id = %s ORDER BY seq", (session_id, principal_id)):
                payload = json.loads(row["payload_json"])
                descriptor = payload.get("local_automation_v1") if isinstance(payload, dict) else None
                if not isinstance(descriptor, dict) or descriptor.get("target") not in targets:
                    continue
                descriptor["target"] = new_target
                conn.execute("UPDATE session_admissions SET payload_json = %s, payload_digest = %s WHERE admission_id = %s AND status = 'queued'",
                             (canonical_json(payload), admission_digest(session_id, payload, row["intent"]), row["admission_id"]))
                moved.append(row["admission_id"])
            if moved:
                conn.execute(_BUMP, (session_id,))
            return moved

    def recover(self, *, epoch: int) -> int:
        """Never replay started work: foreign-epoch steers settle ``interrupted`` and foreign-epoch started rows go ``unknown``."""
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            foreign = conn.execute("SELECT DISTINCT target_session_id FROM session_admissions WHERE owner_epoch <> %s "
                                   "AND (status = 'started' OR (status = 'terminal' AND outcome = %s))", (epoch, STEERING)).fetchall()
            rows.lock_session(conn, *(sid for (sid,) in foreign))
            # A steer handed to a lost claim may or may not have reached its agent: never replayed.
            conn.execute("UPDATE session_admissions SET outcome = 'interrupted' WHERE status = 'terminal' AND outcome = %s AND owner_epoch <> %s",
                         (STEERING, epoch))
            return conn.execute("UPDATE session_admissions SET status = 'unknown' WHERE status = 'started' AND owner_epoch <> %s", (epoch,)).rowcount

    def resolve_unknown(self, *, epoch: int, admission_id: str, generation: int, notice: Optional[str] = None,
                        captured: Optional[CapturedResult] = None) -> AdmissionRecord:
        """The operator's acknowledgement: resolves uncertainty, never requeues it. The discarded turn's boundary commits in this
        write, so the FIFO cannot advance past an unclosed lost turn; ``captured`` commits only for this owner's epoch."""
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            row = rows.admission_locked(conn, admission_id)
            if (type(generation) is int and row["generation"] == generation and row["status"] == "terminal"
                    and (row["outcome"] == "interrupted" or has_result(conn, admission_id))):
                return rows.record(row)
            if type(generation) is not int or row["status"] != "unknown" or row["generation"] != generation:
                raise AuthorityRefusal("stale_generation")
            committed = captured is not None and row["owner_epoch"] == epoch
            outcome = "interrupted"
            if committed:
                outcome = captured.outcome
                if outcome not in ("completed", "interrupted", "failed"):
                    raise AuthorityRefusal("invalid_params")
                store_result(conn, row, captured.result)
            # ``notice`` says the turn was interrupted: never beside a captured result this resolution commits.
            close_discarded_turn(conn, row, None if committed else notice)
            conn.execute("UPDATE session_admissions SET status = 'terminal', outcome = %s WHERE admission_id = %s", (outcome, admission_id))
            conn.execute(_BUMP, (row["target_session_id"],))
            return rows.record(one(conn, "SELECT * FROM session_admissions WHERE admission_id = %s", (admission_id,)))

