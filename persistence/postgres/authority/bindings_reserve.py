"""The local reservation of the bindings repository: the receipt, the session row and the routing entry commit in one transaction.

The receipt is the retry key. ``INSERT ... ON CONFLICT (key) DO NOTHING RETURNING`` claims it first: a row back means this
transaction owns the reservation; no row means an exact retry (or another request under the same id) and the stored receipt
answers instead of the write. The domain writes follow in the same transaction, so a refusal or a crash rolls back the claim with
them and a concurrent duplicate waits on the unique key, then replays the committed result.
"""

from __future__ import annotations

import json
import math
import time
from collections.abc import Mapping
from datetime import datetime
from typing import Any, Optional

import psycopg

from persistence.authority.bindings import NewSessionBinding, ReservedBinding
from persistence.authority.vocabulary import OwnerRule
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal, PermanentStoreError, ProofRejected
from persistence.core.identity import JsonValue
from session_rules.legacy_local import binding_names, client_history_row, validate_legacy_row
from session_rules.local_create import same_create_retry

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import CHAIN_STEP_SQL, lock_ids, one, own_profile
from ..conversation._retirement import is_retired
from . import admissions_rows as rows
from . import runtime_guards as guards
from . import runtime_local as local
from .bindings_lineage import RECEIPT_PREFIX, binding_of, meta, new_receipt, store_route, unavailable

__all__ = ["Reserve", "bound_text"]

_IDENTITY = ("profile_id", "principal_id", "request_id", "session_id", "route")
_CLAIM = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING RETURNING 1"
_INSERT_ROW = (
    "INSERT INTO sessions (id, source, created_source, user_id, session_key, chat_id, chat_type, model, cwd, profile_name, origin_json, "
    "started_at) VALUES (%s, %s, %s, %s, %s, %s, 'dm', %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING")
_INT_MIN, _INT_MAX = -(2**63), 2**63 - 1


def bound_text(value: Any) -> Optional[str]:
    """``value`` as a TEXT column stores it: integers (a bool included) and floats spelled out, text as is; a NaN is NULL and
    a value no column holds (a container, an integer past 64 bits) is a permanent store error."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, int):
        if not _INT_MIN <= value <= _INT_MAX:
            raise PermanentStoreError("integer too large to store")
        return str(int(value))
    if isinstance(value, float):
        return None if math.isnan(value) else repr(value)
    raise PermanentStoreError(f"type {type(value).__name__!r} is not supported")


def _row_cwd(policy: Mapping[str, Any]) -> Any:
    """The create request's ``row_cwd`` (``""`` = none) when it sent one, else the policy cwd."""
    try:
        request = json.loads(policy.get("request_json") or "{}")
    except (TypeError, ValueError):
        request = {}
    value = request.get("row_cwd") if isinstance(request, dict) else None
    return policy["cwd"] if not isinstance(value, str) else (value or None)


def _same_retry(saved: Mapping[str, Any], receipt: Mapping[str, Any], request: Mapping[str, Any]) -> bool:
    try:
        same = all(saved[key] == receipt[key] for key in _IDENTITY)
        return same and same_create_retry(saved["policy"], receipt["policy"]["request_json"], request)
    except (ValueError, TypeError, KeyError) as exc:
        raise unavailable() from exc


class Reserve:
    """``reserve`` and ``end_idle`` of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def reserve(self, *, epoch: int, binding: NewSessionBinding, client_request: Mapping[str, JsonValue] | None = None,
                owner: OwnerRule | None) -> ReservedBinding:
        request: Mapping[str, Any] = client_request if client_request is not None else {}
        if client_request is None and binding.policy.get("client_env_json") is not None:
            raise AuthorityRefusal("invalid_params")
        receipt = json.loads(canonical_json(new_receipt(binding)))
        sid = receipt["session_id"]
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            lock_ids(conn, [sid])
            if conn.execute(_CLAIM, (RECEIPT_PREFIX + sid, canonical_json(receipt))).fetchone() is None:
                saved = json.loads(meta(conn, RECEIPT_PREFIX + sid) or "null")
                if not _same_retry(saved, receipt, request):
                    raise AuthorityRefusal("invalid_params")
                return ReservedBinding(binding=binding_of(saved), created=False)
            self._write(conn, binding, receipt, owner)
        return ReservedBinding(binding=binding_of(receipt), created=True)

    def _write(self, conn: psycopg.Connection, binding: NewSessionBinding, receipt: dict[str, Any], owner: Optional[OwnerRule]) -> None:
        sid, route = receipt["session_id"], receipt["route"]
        if is_retired(conn, sid):
            raise AuthorityRefusal("not_found")
        if "legacy_session_id" not in receipt and conn.execute("SELECT 1 FROM sessions WHERE id = %s", (sid,)).fetchone():
            raise unavailable()
        if conn.execute("SELECT 1 FROM gateway_routing WHERE scope = '' AND session_key = %s", (route,)).fetchone():
            raise AuthorityRefusal("admission_conflict")
        if "legacy_session_id" in receipt:
            self._bind_legacy(conn, receipt, owner)
        policy, entry = receipt["policy"], receipt["entry"]
        started = datetime.fromisoformat(entry["created_at"]).timestamp()
        conn.execute(_INSERT_ROW, (sid, policy["source"], binding.created_source or None, receipt["principal_id"], route,
                                   bound_text(entry["origin"]["chat_id"]), policy["model"], _row_cwd(policy), own_profile(self._store.scope),
                                   canonical_json(entry["origin"]), started))
        store_route(conn, route, entry)

    def _bind_legacy(self, conn: psycopg.Connection, receipt: dict[str, Any], owner: Optional[OwnerRule]) -> None:
        """Adopt a legacy local session as the receipt's target after the ownership, idle and not-yet-bound checks under ``owner``:
        the row takes the receipt's route and origin (a client app's label becomes ``desktop``) and the legacy record is written."""
        target = receipt["legacy_session_id"]
        if target != receipt["session_id"]:
            raise unavailable()
        row = one(conn, "SELECT * FROM sessions WHERE id = %s", (target,))
        if row is None:
            raise AuthorityRefusal("not_found")
        validate_legacy_row(own_profile(self._store.scope), row, subject=receipt["principal_id"], rule=owner)
        imported = local.history_binding(conn, target)
        if imported is not None and not binding_names(imported, receipt["principal_id"], owner):
            raise ProofRejected("session", target)
        if conn.execute(CHAIN_STEP_SQL, (target,)).fetchone() is not None:
            raise AuthorityRefusal("admission_conflict")
        guards.require_idle(conn, [target])
        if meta(conn, local.LEGACY_PREFIX + target) is not None:
            raise unavailable()
        label = "desktop" if client_history_row(row, owner) else row["source"]
        conn.execute("UPDATE sessions SET source = %s, session_key = %s, chat_id = %s, user_id = %s, chat_type = 'dm', origin_json = %s WHERE id = %s",
                     (label, receipt["route"], receipt["session_id"], receipt["principal_id"], canonical_json(receipt["entry"]["origin"]), target))
        record = {key: receipt[key] for key in ("session_id", "profile_id", "principal_id")} | {"legacy_session_id": target}
        conn.execute("INSERT INTO state_meta (key, value) VALUES (%s, %s)", (local.LEGACY_PREFIX + target, canonical_json(record)))

    def end_idle(self, *, epoch: int, session_id: str, target_id: str, reason: str) -> int:
        """Stamp ``ended_at`` on ``target_id`` only while the logical ``session_id``'s FIFO is idle; the check and the stamp share
        the sessions' locks, so an admission committed first keeps the row open."""
        from ..conversation.sessions import _Lifecycle

        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            lock_ids(conn, [session_id, target_id])
            if conn.execute("SELECT 1 FROM session_admissions WHERE target_session_id = %s AND status IN ('queued', 'started', 'unknown')",
                            (session_id,)).fetchone():
                return 0
            return _Lifecycle._stamp_end(conn, "UPDATE sessions SET ended_at = %s, end_reason = %s WHERE id = %s AND ended_at IS NULL",
                                         (time.time(), reason, target_id), target_id, reason)
