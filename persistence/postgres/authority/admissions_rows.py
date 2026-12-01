"""The admission ledger's shared steps: the typed refusals, the epoch fence, the per-session write lock, the row reads and
the row projection.

Every write takes the epoch fence ``FOR SHARE`` (an epoch begin waits for it, so a write never commits under an epoch that
moved on) and then the session's advisory lock, the one the transcript writes take: writers of one session serialize
there, which is the per-session FIFO and its unknown barrier, while other sessions proceed. Verbs addressed by admission id
read the row, take its session's lock and read it again, so the row they act on is the committed one.
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from dataclasses import fields
from typing import Any, Iterator, Mapping, Optional

import psycopg

from persistence.authority.admissions import AdmissionRecord, ClaimedAdmission
from persistence.authority.vocabulary import STEERING
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal, FenceStale, ProofRejected, StaleFenceKind, UnknownExecution

from ..conversation._common import lock_ids, one
from ..conversation._retirement import ADMISSION_PREFIX

__all__ = [
    "RECORD_FIELDS", "admission", "admission_locked", "cancel_queued", "claimed", "epoch_fence", "lock_session", "record",
    "refused", "requeue_transfer", "row_view", "session_row", "settle_transfers", "text", "tombstone",
]

RECORD_FIELDS = tuple(f.name for f in fields(AdmissionRecord))
_FENCE_KINDS = {kind.value: kind for kind in StaleFenceKind}


def _typed(exc: AuthorityRefusal) -> AuthorityRefusal:
    """The contract subclass for a fence, unknown-execution or proof refusal, ``exc`` itself for any other code."""
    if exc.reason in _FENCE_KINDS:
        typed: AuthorityRefusal = FenceStale(_FENCE_KINDS[exc.reason], "authority", "")
    elif exc.reason == "unknown_execution":
        typed = UnknownExecution("authority", "")
    elif exc.reason == "permission_denied":
        typed = ProofRejected("authority", "")
    else:
        return exc
    typed.field, typed.detail = exc.field, exc.detail
    return typed


@contextmanager
def refused() -> Iterator[None]:
    """Raise the steps' plain refusals as the contract's typed ones."""
    try:
        yield
    except AuthorityRefusal as exc:
        if type(exc) is not AuthorityRefusal:
            raise
        typed = _typed(exc)
        if typed is exc:
            raise
        raise typed from exc


def text(value: Any) -> str:
    """A non-empty string of at most 1024 characters, else ``invalid_params``."""
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise AuthorityRefusal("invalid_params")
    return value


def epoch_fence(conn: psycopg.Connection, epoch: Any) -> None:
    """Refuse any epoch but the current one, holding the epoch row ``FOR SHARE`` until the transaction ends."""
    row = conn.execute("SELECT epoch FROM runtime_epoch WHERE singleton = 1 FOR SHARE").fetchone()
    if type(epoch) is not int or row is None or row[0] != epoch:
        raise AuthorityRefusal("stale_epoch")


def lock_session(conn: psycopg.Connection, *session_ids: str) -> None:
    """Serialize this transaction with every other writer of these sessions until it ends."""
    lock_ids(conn, session_ids)


def session_row(conn: psycopg.Connection, session_id: str) -> dict[str, Any]:
    row = one(conn, "SELECT * FROM sessions WHERE id = %s", (session_id,))
    if row is None:
        raise AuthorityRefusal("not_found")
    return row


def tombstone(conn: psycopg.Connection, admission_id: str) -> Optional[dict[str, Any]]:
    """The terminal tombstone a session delete left for ``admission_id``."""
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (ADMISSION_PREFIX + admission_id,)).fetchone()
    return json.loads(saved[0]) if saved else None


def admission(conn: psycopg.Connection, admission_id: str, *, lock: bool = False) -> dict[str, Any]:
    """The live row, else its tombstone, else ``not_found``. ``lock`` takes the row's session lock and reads the row again,
    so the result is the one a concurrent writer of that session left."""
    row = one(conn, "SELECT * FROM session_admissions WHERE admission_id = %s", (admission_id,))
    if row is not None and lock:
        lock_session(conn, row["target_session_id"])
        row = one(conn, "SELECT * FROM session_admissions WHERE admission_id = %s", (admission_id,))
    if row is None:
        row = tombstone(conn, admission_id)
    if row is None:
        raise AuthorityRefusal("not_found")
    return row


def admission_locked(conn: psycopg.Connection, admission_id: str) -> dict[str, Any]:
    return admission(conn, admission_id, lock=True)


def row_view(row: Optional[Mapping[str, Any]]) -> Optional[dict[str, Any]]:
    """The row with its payload decoded, without the digest, the lineage and the tombstone stamp."""
    if row is None:
        return None
    view = dict(row)
    view["payload"] = json.loads(view.pop("payload_json"))
    for hidden in ("payload_digest", "lineage_json", "retired_at"):
        view.pop(hidden, None)
    return view


def record(row: Optional[Mapping[str, Any]]) -> Optional[AdmissionRecord]:
    view = row_view(row)
    return None if view is None else AdmissionRecord(**{name: view[name] for name in RECORD_FIELDS})


def claimed(row: Mapping[str, Any], mark: int, queued_owner_epoch: Optional[int]) -> ClaimedAdmission:
    view = row_view(row)
    return ClaimedAdmission(**{name: view[name] for name in RECORD_FIELDS}, transcript_mark=mark, queued_owner_epoch=queued_owner_epoch)


_CANCEL_QUEUED = "UPDATE session_admissions SET status = 'terminal', outcome = 'cancelled' WHERE admission_id = %s"


def cancel_queued(conn: psycopg.Connection, admission_id: str) -> None:
    conn.execute(_CANCEL_QUEUED, (admission_id,))


def requeue_transfer(conn: psycopg.Connection, admission_id: str, epoch: int, generation: Any) -> bool:
    """A transfer still bound to the claim ``(epoch, generation)`` goes back to its FIFO place (its ``seq``)."""
    if type(generation) is not int:
        return False
    return conn.execute("UPDATE session_admissions SET status = 'queued', outcome = NULL, generation = NULL "
                        "WHERE admission_id = %s AND status = 'terminal' AND outcome = %s AND owner_epoch = %s AND generation = %s",
                        (admission_id, STEERING, epoch, generation)).rowcount == 1


def settle_transfers(conn: psycopg.Connection, *, epoch: int, generation: int, transfers: Optional[Mapping[str, bool]], outcome: str) -> None:
    """In the receiving claim's terminal write: a delivered transfer settles ``steered`` when the claim completed, else
    ``interrupted`` (never replayed); an undelivered one is queued again."""
    for admission_id, delivered in (transfers or {}).items():
        if not delivered:
            requeue_transfer(conn, admission_id, epoch, generation)
            continue
        conn.execute("UPDATE session_admissions SET outcome = %s WHERE admission_id = %s AND status = 'terminal' "
                     "AND outcome = %s AND owner_epoch = %s AND generation = %s",
                     ("steered" if outcome == "completed" else "interrupted", admission_id, STEERING, epoch, generation))
