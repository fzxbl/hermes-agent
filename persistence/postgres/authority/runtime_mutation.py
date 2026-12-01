"""``prepare_mutation`` and ``mutate``: the receipted session mutation over the closed ``MutationCommand`` union.

One transaction holds the epoch row ``FOR SHARE``, then the session's advisory lock, and checks in this order: the epoch, the
exact-retry replay, existence, the revision, the generation and the owner's live guard. The revision bump is then a write of the
affected rows, and the receipt is inserted in the same transaction, so a refusal anywhere leaves no row and no receipt.
Receipts are ``state_meta`` rows under ``gateway.mutation.v1.*`` holding ``{"digest", "result"}``.
"""

from __future__ import annotations

import json
from typing import Any, Optional

import psycopg

from persistence.authority.admissions import GateRefusal
from persistence.authority.runtime import (
    _GENERATION_REQUIRED, ClaimHistory, HistoryWrite, ImportControl, LocalSnapshot, MutationCommand, MutationOutcome, PreparedMutation,
    SessionGone, mutation_receipt_key, parse_mutation,
)
from persistence.authority.vocabulary import OwnerRule
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal, ProofRejected
from session_rules.legacy_local import binding_names, same_owner

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import lock_ids, one
from . import admissions_rows as rows
from . import runtime_guards as guards
from . import runtime_local as local
from .runtime_commands import apply_command
from .runtime_meta import receipt_row, replay

__all__ = ["Mutation"]

_UPSERT = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"


def _checked(principal_id: Any, session_id: Any, request_id: Any, expected_revision: Any, command: Any,
             expected_generation: Any) -> tuple[MutationCommand, dict[str, Any], str, str]:
    """The input checks that precede the store: shapes, the typed command and the receipt key and digest."""
    for value in (principal_id, session_id, request_id):
        rows.text(value)
    if type(expected_revision) is not int or expected_revision < 0:
        raise AuthorityRefusal("invalid_params")
    payload_of = getattr(command, "payload", None)
    parsed = parse_mutation(getattr(command, "operation", None), payload_of() if callable(payload_of) else None)
    if expected_generation is not None and (type(expected_generation) is not int or expected_generation < 0):
        raise AuthorityRefusal("invalid_params")
    if parsed.operation in _GENERATION_REQUIRED and expected_generation is None:
        raise AuthorityRefusal("invalid_params")
    payload = json.loads(canonical_json(parsed.payload()))
    key, digest = mutation_receipt_key(principal_id, session_id, request_id, operation=parsed.operation, payload=payload,
                                       expected_revision=expected_revision, expected_generation=expected_generation)
    return parsed, payload, key, digest


def _binding(actor: Any) -> str:
    return json.dumps([actor.profile_id, actor.subject], separators=(",", ":"))


def _authorize_history(conn: psycopg.Connection, actor: Any, session_id: str, owner: Optional[OwnerRule]) -> None:
    """Authorize and claim the row's unbound legacy history; a row that holds no claimable history is refused."""
    row = one(conn, "SELECT * FROM sessions WHERE id = %s", (session_id,))
    if row is None or row["session_key"] or row["chat_id"] or row["origin_json"]:
        raise ProofRejected("session", session_id)
    saved = local.history_binding(conn, session_id)
    if saved is not None:
        if not binding_names(saved, actor.subject, owner):
            raise ProofRejected("session", session_id)
        return
    if not local.history_row(row, owner):
        raise ProofRejected("session", session_id)
    if local.owner_user(row) and not same_owner(row["user_id"], actor.subject, owner):
        raise ProofRejected("session", session_id)
    if not actor.may_create:
        raise ProofRejected("session", session_id)
    conn.execute(_UPSERT, (local.HISTORY_PREFIX + session_id, _binding(actor)))


def _write_history(conn: psycopg.Connection, history: HistoryWrite, session_id: str, owner: Optional[OwnerRule]) -> None:
    if isinstance(history, ClaimHistory):
        _authorize_history(conn, history.actor, session_id, owner)
    elif isinstance(history, ImportControl):
        for sid in history.session_ids:
            if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (sid,)).fetchone() is None:
                conn.execute(_UPSERT, (local.HISTORY_PREFIX + sid, _binding(history.actor)))


class Mutation:
    """The receipted mutation verbs of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def _fenced(self, conn: psycopg.Connection, epoch: int, session_id: str, parsed: MutationCommand, key: str, digest: str,
                expected_revision: int, expected_generation: Optional[int], live_guard: Optional[GateRefusal],
                owner: Optional[OwnerRule]) -> MutationOutcome | Optional[dict[str, Any]]:
        """The replayed outcome, or the session row once the epoch, replay, existence, revision, generation and live guard pass."""
        rows.epoch_fence(conn, epoch)
        lock_ids(conn, [session_id])
        stored = replay(conn, key, digest)
        if stored is not None:
            return MutationOutcome(result=stored, replayed=True, gone=None)
        session = one(conn, "SELECT * FROM sessions WHERE id = %s FOR UPDATE", (session_id,))
        if session is None and parsed.operation != "import":
            raise AuthorityRefusal("not_found")
        if (session["runtime_revision"] if session is not None else 0) != expected_revision:
            raise guards.revision_conflict(session_id)
        if expected_generation is not None and (session is None or session["runtime_generation"] != expected_generation):
            raise guards.stale_generation(session_id)
        if live_guard is not None:
            if parsed.operation == "delete":
                guards.delete_targets(conn, session_id, owner)  # the walk may refuse before the owner's verdict does
            raise live_guard.refusal()
        return session

    def prepare_mutation(self, epoch: int, *, principal_id: str, session_id: str, request_id: str, expected_revision: int, command: MutationCommand,
                         expected_generation: Optional[int] = None, live_guard: Optional[GateRefusal] = None) -> LocalSnapshot | MutationOutcome:
        parsed, _payload, key, digest = _checked(principal_id, session_id, request_id, expected_revision, command, expected_generation)
        with translated(), self._store.connection() as conn:
            fenced = self._fenced(conn, epoch, session_id, parsed, key, digest, expected_revision, expected_generation, live_guard, None)
            if isinstance(fenced, MutationOutcome):
                return fenced
            snapshot = guards.local_snapshot(conn, session_id)
            if parsed.operation == "branch":
                guards.require_idle(conn, list(dict.fromkeys([session_id, snapshot.target])))
            return snapshot

    def mutate(self, epoch: int, *, principal_id: str, session_id: str, request_id: str, expected_revision: int, command: MutationCommand,
               expected_generation: Optional[int] = None, live_guard: Optional[GateRefusal] = None, history: Optional[HistoryWrite] = None,
               prepared: Optional[PreparedMutation] = None, media_root: Optional[str] = None, owner: Optional[OwnerRule]) -> MutationOutcome:
        parsed, payload, key, digest = _checked(principal_id, session_id, request_id, expected_revision, command, expected_generation)
        with translated(), self._store.connection() as conn:
            fenced = self._fenced(conn, epoch, session_id, parsed, key, digest, expected_revision, expected_generation, live_guard, owner)
            if isinstance(fenced, MutationOutcome):
                return fenced
            session = fenced
            if history is not None:
                _write_history(conn, history, session_id, owner)
            affected, projection = apply_command(self._store, conn, session_id, parsed, payload, prepared, media_root, owner)
            gone = None
            if parsed.operation == "delete":
                gone = SessionGone(tuple(projection.get("deleted_ids") or (session_id,)), "delete")
            elif payload.get("archived") is True and session is not None and not session["archived"]:
                gone = SessionGone(tuple(sorted(affected)) or (session_id,), "archive")
            if affected:
                conn.execute("UPDATE sessions SET runtime_revision = runtime_revision + 1 WHERE id = ANY(%s)", (sorted(affected),))
            updated = one(conn, "SELECT runtime_revision, runtime_generation FROM sessions WHERE id = %s", (session_id,))
            result = {"session_id": session_id, "revision": updated["runtime_revision"] if updated else expected_revision + 1,
                      "execution_generation": updated["runtime_generation"] if updated else expected_generation,
                      "operation": parsed.operation, **projection}
            conn.execute("INSERT INTO state_meta (key, value) VALUES (%s, %s)", (key, receipt_row(result, digest)))
            return MutationOutcome(result=json.loads(canonical_json(result)), replayed=False, gone=gone)

