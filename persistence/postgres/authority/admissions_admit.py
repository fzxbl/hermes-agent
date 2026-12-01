"""``admit`` and ``retired_replay``, with the typed extras (``replaces``, ``supersedes``, ``api_target``, ``rewrite``, ``hosted``,
``fold``) the admission write runs after the queue cap and the gate, before the row is inserted.

One admission is one transaction under the session's lock. The identity ``(principal, target, request)`` is a UNIQUE key: an
exact replay returns the stored row (``created`` False) and runs no extra, and the insert is ``ON CONFLICT DO NOTHING`` so a
duplicate that slipped past the read can never write a second row.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import fields
from typing import Any, Mapping, Optional

import psycopg

from persistence import RowVisibility
from persistence.authority.admissions import (
    ActiveReplace, AdmissionGate, AdmissionRecord, ApiTargetClaim, CarrierRewind, QueuedFold, QueuedReplacement, RetryRewriteRefused,
    TranscriptRewrite, raise_gate,
)
from persistence.authority.vocabulary import ADMISSION_QUEUE_MAX, ADMITTED_REQUEST_CONFLICT, admission_fingerprint, retry_input
from persistence.conversation.messages import NewMessage, ReplaceMode
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal, CapabilityUnsupported
from persistence.core.identity import MessageId
from session_rules.automation import folded_payload

from .._backend import PostgresStore
from .._errors import translated
from ..conversation import _message_rows as messages
from ..conversation._common import one
from ..conversation._retirement import ADMISSION_PREFIX, IDENTITY_PREFIX, is_retired
from ..conversation.messages_turns import MessageTurns
from ..conversation.messages_writes import MessageWrites
from . import admissions_rows as rows

__all__ = ["Admit", "admission_digest", "api_tombstones"]

_REPLACEMENT_PREFIX = "gateway.queued_replacement.v1."
_API_SETTINGS_PREFIX = "gateway.api.settings.v1."
_UPSERT = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
_INSERT = ("INSERT INTO session_admissions (admission_id, request_id, principal_id, target_session_id, lineage_json, payload_json, "
           "payload_digest, intent, status, owner_epoch) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'queued', %s) "
           "ON CONFLICT (principal_id, target_session_id, request_id) DO NOTHING RETURNING *")


def admission_digest(session_id: str, payload: Any, intent: str) -> str:
    """The digest stored on the row: the target, the payload without the owner's client stamp, and the intent."""
    return admission_fingerprint(canonical_target=session_id, payload={"input": retry_input(payload), "intent": intent})


def _replacement_binding(principal_id: str, session_id: str, request_id: str) -> str:
    return _REPLACEMENT_PREFIX + admission_fingerprint(canonical_target=session_id, payload={"principal": principal_id, "request": request_id})


def _retired_replay(conn: psycopg.Connection, epoch: Any, principal_id: str, session_id: str, request_id: str, digest: str) -> Optional[dict]:
    """``None`` for a live target; on a retired one the tombstone of the exact retry. A read-only identity lookup."""
    rows.epoch_fence(conn, epoch)
    if not is_retired(conn, session_id):
        return None
    identity = admission_fingerprint(canonical_target=session_id, payload={"principal": principal_id, "request": request_id})
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (IDENTITY_PREFIX + identity,)).fetchone()
    if saved is None:
        raise AuthorityRefusal("not_found")
    row = rows.tombstone(conn, json.loads(saved[0]))
    if row is None or row["payload_digest"] != digest:
        raise AuthorityRefusal("admission_conflict", **ADMITTED_REQUEST_CONFLICT)
    return row


def _new_message(message: Mapping[str, Any]) -> NewMessage:
    known = {f.name for f in fields(NewMessage)}
    values = {key: value for key, value in message.items() if key in known}
    if isinstance(values.get("tool_calls"), list):
        values["tool_calls"] = tuple(values["tool_calls"])
    elif values.get("tool_calls") is None:
        values.pop("tool_calls", None)
    return NewMessage(**values)


def _replace_queued(conn: psycopg.Connection, admission_id: str, session_id: str) -> None:
    """Cancel the replaced queued tick in the replacement's own transaction; refuse when it was claimed or settled first."""
    changed = conn.execute("UPDATE session_admissions SET status = 'terminal', outcome = 'cancelled' "
                           "WHERE admission_id = %s AND target_session_id = %s AND status = 'queued'", (admission_id, session_id)).rowcount
    if changed != 1:
        raise AuthorityRefusal("stale_generation")


def _fold_queued(conn: psycopg.Connection, fold: QueuedFold, session_id: str) -> None:
    """``_replace_queued`` for a completion fold, which must still be the FIFO tail but for the finishing process's ticks."""
    row = one(conn, "SELECT seq, payload_json FROM session_admissions WHERE admission_id = %s AND target_session_id = %s "
                    "AND status = 'queued'", (fold.admission_id, session_id))
    later = [] if row is None else conn.execute("SELECT admission_id FROM session_admissions WHERE target_session_id = %s "
                                                "AND status = 'queued' AND seq > %s", (session_id, row["seq"])).fetchall()
    if row is None or any(other[0] not in fold.skip_ids for other in later):
        raise AuthorityRefusal("stale_generation")
    _replace_queued(conn, fold.admission_id, session_id)
    conn.execute("UPDATE session_admissions SET payload_json = %s WHERE admission_id = %s",
                 (canonical_json(folded_payload(json.loads(row["payload_json"]))), fold.admission_id))


def _retire_replaced(conn: psycopg.Connection, replaces: QueuedReplacement, binding: str) -> None:
    """The replaced row, still queued, is cancelled in the transaction that admits its successor, which is bound to it."""
    old = rows.admission_locked(conn, replaces.admission_id)
    if old["status"] != "queued":
        raise AuthorityRefusal("admission_started")
    rows.cancel_queued(conn, replaces.admission_id)
    conn.execute(_UPSERT, (binding, json.dumps(replaces.admission_id)))


def _check_replaced(conn: psycopg.Connection, replaces: QueuedReplacement, binding: str) -> None:
    """The exact replay of a replacement answers only the request that retired ``replaces.admission_id``."""
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (binding,)).fetchone()
    if saved is None or json.loads(saved[0]) != replaces.admission_id:
        raise AuthorityRefusal("admission_conflict")


def api_tombstones(conn: psycopg.Connection, request_id: str) -> list[dict]:
    """Retired API admissions that carried ``request_id``: a deleted session's tombstones still spend its Idempotency-Key."""
    found = conn.execute("WITH t AS MATERIALIZED (SELECT value FROM state_meta WHERE starts_with(key, %s)) "
                         "SELECT value FROM t WHERE value::jsonb ->> 'principal_id' = 'api' AND value::jsonb ->> 'request_id' = %s",
                         (ADMISSION_PREFIX, request_id)).fetchall()
    return [json.loads(row[0]) for row in found]


def _claim_api_target(conn: psycopg.Connection, session_id: str, request_id: str, claim: ApiTargetClaim) -> None:
    """One API request id names one admission: another target holding it (live, or for a client key tombstoned) refuses, and the
    session's settings are stored with the admitted turn."""
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", ("api-request:" + request_id,))
    if conn.execute("SELECT 1 FROM session_admissions WHERE principal_id = 'api' AND request_id = %s AND target_session_id <> %s LIMIT 1",
                    (request_id, session_id)).fetchone():
        raise AuthorityRefusal("admission_conflict")
    if claim.client_key and any(row["target_session_id"] != session_id for row in api_tombstones(conn, request_id)):
        raise AuthorityRefusal("admission_conflict")
    conn.execute(_UPSERT, (_API_SETTINGS_PREFIX + session_id, canonical_json(dict(claim.settings))))


def _rewrite(conn: psycopg.Connection, rewrite: TranscriptRewrite) -> None:
    """The ``/retry`` rewrite inside the re-send's write; a failure other than a refusal or a driver error is ``RetryRewriteRefused``."""
    try:
        if isinstance(rewrite, CarrierRewind):
            MessageTurns._rewind_rows(conn, rewrite.session_id, rewrite.target_row_id,
                                      tuple(MessageId(i) for i in rewrite.expected_active_ids),
                                      expected_content=rewrite.expected_target_content, preserve_handoff=True)
        elif isinstance(rewrite, ActiveReplace):
            active = tuple(row.id for row in messages.load_session(conn, rewrite.session_id) if row.visibility is RowVisibility.ACTIVE)
            if active != tuple(rewrite.expected_active_ids):
                raise RuntimeError("active transcript changed before the replacement could be persisted")
            MessageWrites.replace_in_transaction(conn, rewrite.session_id, [_new_message(m) for m in rewrite.messages],
                                                 ReplaceMode.PRESERVE_EXISTING_ARCHIVE, reject_active_turn_lease=True)
    except (AuthorityRefusal, psycopg.Error):
        raise
    except Exception as exc:
        raise RetryRewriteRefused(rewrite.session_id, str(exc)) from exc


class Admit:
    """``admit`` and ``retired_replay`` of the bound profile's ledger."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def retired_replay(self, *, epoch: int, principal_id: str, session_id: str, request_id: str, payload: Mapping[str, Any],
                       intent: str = "queue") -> Optional[AdmissionRecord]:
        for value in (principal_id, session_id, request_id):
            rows.text(value)
        digest = admission_digest(session_id, json.loads(canonical_json(payload)), intent)
        with translated(), self._store.connection() as conn:
            return rows.record(_retired_replay(conn, epoch, principal_id, session_id, request_id, digest))

    def admit(self, *, epoch: int, principal_id: str, session_id: str, request_id: str, payload: Mapping[str, Any], intent: str = "queue",
              gate: AdmissionGate = None, replaces: Optional[QueuedReplacement] = None, supersedes: Optional[str] = None,
              api_target: Optional[ApiTargetClaim] = None, rewrite: Optional[TranscriptRewrite] = None, hosted: Any = None,
              fold: Optional[QueuedFold] = None) -> tuple[AdmissionRecord, bool]:
        for value in (principal_id, session_id, request_id):
            rows.text(value)
        if intent not in ("queue", "steer", "redirect"):
            raise AuthorityRefusal("invalid_params")
        encoded = canonical_json(payload)
        digest = admission_digest(session_id, json.loads(encoded), intent)
        with translated(), self._store.connection() as conn:
            retired = _retired_replay(conn, epoch, principal_id, session_id, request_id, digest)
            if retired is not None:
                return rows.record(retired), False
            rows.lock_session(conn, session_id)
            rows.session_row(conn, session_id)
            old = one(conn, "SELECT * FROM session_admissions WHERE principal_id = %s AND target_session_id = %s AND request_id = %s",
                      (principal_id, session_id, request_id))
            if old is not None:
                return self._replay(conn, old, digest, replaces, (principal_id, session_id, request_id)), False
            queued = conn.execute("SELECT COUNT(*) FROM session_admissions WHERE target_session_id = %s AND status = 'queued'",
                                  (session_id,)).fetchone()[0]
            # The cap holds beside an unknown turn too: a FIFO paused behind one runs every accepted input after the discard.
            if queued >= ADMISSION_QUEUE_MAX:
                raise AuthorityRefusal("queue_full")
            raise_gate(gate)
            self._extras(conn, epoch, (principal_id, session_id, request_id), replaces, supersedes, api_target, rewrite, hosted, fold)
            inserted = one(conn, _INSERT, (uuid.uuid4().hex, request_id, principal_id, session_id, json.dumps([session_id]), encoded,
                                           digest, intent, epoch))
            if inserted is None:
                raise AuthorityRefusal("admission_conflict", **ADMITTED_REQUEST_CONFLICT)
            return rows.record(inserted), True

    @staticmethod
    def _replay(conn: psycopg.Connection, old: dict, digest: str, replaces: Optional[QueuedReplacement], identity: tuple[str, str, str]) -> AdmissionRecord:
        """An exact live replay: another digest conflicts; a replacement's replay answers only the request that retired its row."""
        if old["payload_digest"] != digest:
            raise AuthorityRefusal("admission_conflict", **ADMITTED_REQUEST_CONFLICT)
        if replaces is not None:
            _check_replaced(conn, replaces, _replacement_binding(*identity))
        return rows.record(old)

    @staticmethod
    def _extras(conn: psycopg.Connection, epoch: int, identity: tuple[str, str, str], replaces: Optional[QueuedReplacement],
                supersedes: Optional[str], api_target: Optional[ApiTargetClaim], rewrite: Optional[TranscriptRewrite], hosted: Any,
                fold: Optional[QueuedFold]) -> None:
        principal_id, session_id, request_id = identity
        if replaces is not None:
            _retire_replaced(conn, replaces, _replacement_binding(principal_id, session_id, request_id))
        if supersedes is not None:
            _replace_queued(conn, supersedes, session_id)
        if api_target is not None:
            _claim_api_target(conn, session_id, request_id, api_target)
        if rewrite is not None:
            _rewrite(conn, rewrite)
        if hosted is not None:
            # The hosted-room tables are not part of this backend's schema, so a member check cannot be answered.
            raise CapabilityUnsupported("hosted_member_check")
        if fold is not None:
            _fold_queued(conn, fold, session_id)
