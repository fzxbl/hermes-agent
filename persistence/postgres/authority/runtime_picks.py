"""Picks and the frozen-policy refresh: the deferred model or reasoning slot, a messaging chat's pick receipts, the policy
operations a session picked and the owner's refresh of an idle session's policy.

The session fences are conditional writes. A chat pick commits with ``UPDATE sessions SET runtime_revision = runtime_revision + 1
WHERE id = ? AND runtime_revision = :expected AND runtime_generation = :expected RETURNING ...``; an empty ``RETURNING`` is a stale
fence, and the miss is read again to name which one. The policy refresh is the same write on the generation. Two writers racing on
one observed fence therefore cannot both commit, whatever the order their transactions run in.
"""

from __future__ import annotations

import json
from typing import Any, Mapping, Optional

import psycopg

from persistence.authority.runtime import ChatPickParams, DeferredPick, SessionRuntimeState, StoredDeferredPick, parse_mutation
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import lock_ids
from ..conversation._retirement import POLICY_PREFIX
from . import admissions_rows as rows
from . import runtime_guards as guards
from .runtime_meta import receipt_row, replay

__all__ = ["DEFERRED_PICK_PREFIX", "Picks", "fence_miss", "picks_on"]

DEFERRED_PICK_PREFIX = "gateway.deferred_pick.v1."
_MUTATION_PREFIX = "gateway.mutation.v1."
_POLICY_OPERATIONS = ("model", "reasoning", "workspace")
_SLOT = "SELECT value FROM state_meta WHERE key = %s"
_UPSERT = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"


def fence_miss(conn: psycopg.Connection, session_id: str, expected_revision: Any, expected_generation: Any) -> Exception:
    """The refusal for a conditional write that matched no row: ``not_found``, else the fence that moved (the revision first)."""
    row = conn.execute("SELECT runtime_revision, runtime_generation FROM sessions WHERE id = %s", (session_id,)).fetchone()
    if row is None:
        return AuthorityRefusal("not_found")
    if row[0] != expected_revision:
        return guards.revision_conflict(session_id)
    return guards.stale_generation(session_id)


def _fence_ints(params: ChatPickParams) -> None:
    """Fences bind as ``int`` (``bigint = boolean`` raises), so a ``bool`` is refused before the store."""
    if type(params.expected_revision) is not int or type(params.expected_generation) is not int:
        raise AuthorityRefusal("invalid_params")


def _receipts(conn: psycopg.Connection) -> list[dict[str, Any]]:
    out = []
    for (value,) in conn.execute("SELECT value FROM state_meta WHERE starts_with(key, %s)", (_MUTATION_PREFIX,)).fetchall():
        try:
            out.append(json.loads(value))
        except ValueError:
            continue
    return out


def picks_on(conn: psycopg.Connection, session_id: str, before: Optional[int] = None) -> set[str]:
    """The policy operations committed for ``session_id`` (below revision ``before`` when given): their receipts are the durable
    record of the user's pick; a deferred pick is only a request. A branch copied its parent's picks under its own id (its local
    receipt's ``picks``); one stored before that field has its parent's as they stood at its branch."""
    results = [r["result"] for r in _receipts(conn) if isinstance(r.get("result"), dict)]
    picked = {r["operation"] for r in results if r.get("operation") in _POLICY_OPERATIONS and (r.get("status") or "") != "deferred"
              and r.get("session_id") == session_id and (before is None or (r.get("revision") is not None and r["revision"] < before))}
    saved = conn.execute(_SLOT, (POLICY_PREFIX + session_id,)).fetchone()
    if saved is None:
        return picked
    receipt = json.loads(saved[0])
    if "picks" in receipt:
        return picked | set(receipt["picks"])
    branched = next((r for r in results if r.get("operation") == "branch" and r.get("branched_session_id") == session_id), None)
    return picked | picks_on(conn, branched["session_id"], branched.get("revision")) if branched else picked


class Picks:
    """The pick verbs of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def policy_picks(self, session_id: str) -> set[str]:
        with translated(), self._store.connection() as conn:
            return picks_on(conn, session_id)

    # ── deferred slot ──

    def defer_model_pick(self, epoch: int, *, key: str, digest: str, session_id: str, pick: DeferredPick) -> dict[str, Any]:
        parse_mutation(pick.operation, dict(pick.payload))
        entry = {"principal_id": pick.principal_id, "request_id": pick.request_id, "payload": json.loads(canonical_json(dict(pick.payload))),
                 "application_id": "deferred-pick:" + pick.request_id}
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            lock_ids(conn, [session_id])
            stored = replay(conn, key, digest)
            if stored is not None:
                return stored
            row = conn.execute("SELECT runtime_revision, runtime_generation FROM sessions WHERE id = %s", (session_id,)).fetchone()
            if row is None:
                raise AuthorityRefusal("not_found")
            slot = conn.execute(_SLOT, (DEFERRED_PICK_PREFIX + session_id,)).fetchone()
            current = json.loads(slot[0]) if slot else {}
            if pick.operation == "reasoning":
                current.get("payload", {}).pop("reasoning", None)  # this level is newer than the one picked with the model
                value, picked = {**current, "reasoning": entry}, {"effort": pick.payload["effort"]}
            else:
                # A level picked with this model drops one deferred before it; the slot never holds both.
                older = "reasoning" in current and "reasoning" not in pick.payload
                value = {**entry, **({"reasoning": current["reasoning"]} if older else {})}
                picked = {"model": pick.shown or pick.payload["model"]}
            result = {"session_id": session_id, "operation": pick.operation, "status": "deferred", **picked,
                      "revision": row[0], "execution_generation": row[1]}
            conn.execute(_UPSERT, (DEFERRED_PICK_PREFIX + session_id, canonical_json(value)))
            conn.execute(_UPSERT, (key, receipt_row(result, digest)))
            return result

    def deferred_pick(self, session_id: str) -> Optional[StoredDeferredPick]:
        with translated(), self._store.connection() as conn:
            row = conn.execute(_SLOT, (DEFERRED_PICK_PREFIX + session_id,)).fetchone()
        return None if row is None else StoredDeferredPick(pick=json.loads(row[0]), stored=row[0])

    def forget_deferred_pick(self, session_id: str, *, stored: str) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("DELETE FROM state_meta WHERE key = %s AND value = %s", (DEFERRED_PICK_PREFIX + session_id, stored))

    def _swap(self, session_id: str, stored: str, value: str) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("UPDATE state_meta SET value = %s WHERE key = %s AND value = %s", (value, DEFERRED_PICK_PREFIX + session_id, stored))

    def mark_deferred_pick_asked(self, session_id: str, *, stored: str, confirm: str) -> None:
        try:
            pick = json.loads(stored)
        except (TypeError, ValueError) as exc:
            raise AuthorityRefusal("invalid_params") from exc
        if not isinstance(pick, dict):
            raise AuthorityRefusal("invalid_params")
        self._swap(session_id, stored, canonical_json({**pick, "awaiting_confirm": confirm}))

    def replace_deferred_pick(self, session_id: str, *, stored: str, pick: Mapping[str, Any]) -> str:
        value = canonical_json(dict(pick))
        self._swap(session_id, stored, value)
        return value

    # ── chat picks ──

    def prepare_chat_pick(self, epoch: int, *, key: str, digest: str, session_id: str, params: ChatPickParams) -> dict[str, Any] | SessionRuntimeState:
        _fence_ints(params)
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            stored = replay(conn, key, digest)
            if stored is not None:
                return stored
            row = conn.execute("SELECT runtime_revision, runtime_generation FROM sessions WHERE id = %s", (session_id,)).fetchone()
            if row is None or (row[0], row[1]) != (params.expected_revision, params.expected_generation):
                raise fence_miss(conn, session_id, params.expected_revision, params.expected_generation)
            return SessionRuntimeState(revision=row[0], generation=row[1])

    def commit_chat_pick(self, epoch: int, *, key: str, digest: str, session_id: str, params: ChatPickParams, result: Mapping[str, Any]) -> dict[str, Any]:
        _fence_ints(params)
        committed = json.loads(canonical_json(dict(result)))
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            lock_ids(conn, [session_id])
            stored = replay(conn, key, digest)
            if stored is not None:
                return stored
            moved = conn.execute("UPDATE sessions SET runtime_revision = runtime_revision + 1 WHERE id = %s AND runtime_revision = %s "
                                 "AND runtime_generation = %s RETURNING runtime_revision",
                                 (session_id, params.expected_revision, params.expected_generation)).fetchone()
            if moved is None:
                raise fence_miss(conn, session_id, params.expected_revision, params.expected_generation)
            committed["revision"] = moved[0]
            conn.execute("INSERT INTO state_meta (key, value) VALUES (%s, %s)", (key, receipt_row(committed, digest)))
            return committed

    def commit_refreshed_policy(self, epoch: int, *, session_id: str, old: Mapping[str, Any], new: Mapping[str, Any], generation: int) -> int:
        """``new`` replaces exactly ``old`` at ``generation`` (a concurrent mutation or turn wins) and opens the next policy generation."""
        if type(generation) is not int:
            raise AuthorityRefusal("invalid_params")
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            lock_ids(conn, [session_id])
            snapshot = guards.local_snapshot(conn, session_id)
            guards.require_idle(conn, list(dict.fromkeys([session_id, snapshot.target])))
            if dict(snapshot.receipt["policy"]) != dict(old):
                raise guards.revision_conflict(session_id)
            moved = conn.execute("UPDATE sessions SET runtime_generation = runtime_generation + 1 WHERE id = %s AND runtime_generation = %s "
                                 "RETURNING runtime_generation", (session_id, generation)).fetchone()
            if moved is None:
                raise guards.revision_conflict(session_id)
            conn.execute("UPDATE state_meta SET value = %s WHERE key = %s",
                         (canonical_json({**snapshot.receipt, "policy": dict(new)}), POLICY_PREFIX + session_id))
            return int(moved[0])
