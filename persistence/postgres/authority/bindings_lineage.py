"""The local receipt of the bindings repository and the lineage steps over one transaction: the receipt codec, the routed entry,
the target advance and the compression steps a receipt-unaware writer published past a receipt's tip.

Every function runs on the caller's connection, inside the caller's transaction; it raises ``AuthorityRefusal`` with the
authority's reason codes. The receipt, the legacy record and the history record are ``state_meta`` rows (``runtime_local`` holds
their keys and the lineage validator), so the runtime and the binding repository read one store.
"""

from __future__ import annotations

import json
import time
from typing import Any, Mapping, Optional

import psycopg

from persistence.authority.bindings import SessionBinding
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal
from persistence.core.identity import SessionId

from ..conversation._common import CHAIN_STEP_SQL, one
from ..conversation._retirement import POLICY_PREFIX
from . import runtime_local as local

__all__ = [
    "RECEIPT_PREFIX",
    "adoptable_compression",
    "advance_local_target",
    "binding_of",
    "claim_route",
    "commit_local_target",
    "meta",
    "new_receipt",
    "receipt_of",
    "routed_entry",
    "store_route",
    "stored_receipt",
    "unavailable",
    "with_adopted_compression",
]

RECEIPT_PREFIX = POLICY_PREFIX
_CLAIM_ROUTE = ("INSERT INTO gateway_routing (scope, session_key, entry_json, updated_at) VALUES ('', %s, %s, %s) "
                "ON CONFLICT (scope, session_key) DO NOTHING RETURNING 1")
_UPSERT_ROUTE = ("INSERT INTO gateway_routing (scope, session_key, entry_json, updated_at) VALUES ('', %s, %s, %s) "
                 "ON CONFLICT (scope, session_key) DO UPDATE SET entry_json = EXCLUDED.entry_json, updated_at = EXCLUDED.updated_at")


def unavailable() -> AuthorityRefusal:
    return AuthorityRefusal("storage_unavailable")


def meta(conn: psycopg.Connection, key: str) -> Optional[str]:
    row = conn.execute("SELECT value FROM state_meta WHERE key = %s", (key,)).fetchone()
    return row[0] if row else None


def stored_receipt(conn: psycopg.Connection, session_id: str) -> dict[str, Any]:
    """The decoded receipt of ``session_id``; one that is missing, undecodable or not an object is ``storage_unavailable``."""
    raw = meta(conn, RECEIPT_PREFIX + session_id)
    try:
        value = json.loads(raw) if raw is not None else None
    except (TypeError, ValueError) as exc:
        raise unavailable() from exc
    if not isinstance(value, dict):
        raise unavailable()
    return value


def binding_of(receipt: Mapping[str, Any]) -> SessionBinding:
    """The stored receipt as a detached record; one missing an identity field is ``storage_unavailable``."""
    try:
        lineage = receipt.get("lineage", [receipt["session_id"]])
        return SessionBinding(
            profile_id=receipt["profile_id"], principal_id=receipt["principal_id"], request_id=receipt["request_id"],
            session_id=SessionId(receipt["session_id"]), route=receipt["route"], entry=receipt["entry"], policy=receipt["policy"],
            lineage=tuple(SessionId(sid) for sid in lineage), legacy_session_id=receipt.get("legacy_session_id"))
    except (AttributeError, TypeError, KeyError, ValueError) as exc:
        raise unavailable() from exc


def receipt_of(binding: SessionBinding) -> dict[str, Any]:
    """The receipt dict a record was read from (``lineage`` present unless it is the default)."""
    receipt: dict[str, Any] = {
        "profile_id": binding.profile_id, "principal_id": binding.principal_id, "request_id": binding.request_id,
        "session_id": binding.session_id, "route": binding.route, "entry": dict(binding.entry), "policy": dict(binding.policy)}
    if binding.legacy_session_id is not None:
        receipt["legacy_session_id"] = binding.legacy_session_id
    if binding.lineage != (binding.session_id,):
        receipt["lineage"] = list(binding.lineage)
    return json.loads(json.dumps(receipt))


def new_receipt(binding: Any) -> dict[str, Any]:
    """The receipt a reservation stores (``lineage`` and ``legacy_session_id`` only when set)."""
    receipt: dict[str, Any] = {
        "profile_id": binding.profile_id, "principal_id": binding.principal_id, "request_id": binding.request_id,
        "session_id": binding.session_id, "route": binding.route, "entry": dict(binding.entry), "policy": dict(binding.policy)}
    if binding.legacy_session_id is not None:
        receipt["legacy_session_id"] = binding.legacy_session_id
    if binding.lineage is not None:
        receipt["lineage"] = list(binding.lineage)
    return receipt


def routed_entry(conn: psycopg.Connection, route: str, tip: str) -> Optional[dict[str, Any]]:
    """``route``'s routing entry while it still targets ``tip``, else None."""
    row = conn.execute("SELECT entry_json FROM gateway_routing WHERE scope = '' AND session_key = %s", (route,)).fetchone()
    routed = json.loads(row[0]) if row else None
    return routed if routed is not None and routed["session_id"] == tip else None


def store_route(conn: psycopg.Connection, route: str, entry: Mapping[str, Any]) -> None:
    conn.execute(_UPSERT_ROUTE, (route, canonical_json(dict(entry)), time.time()))


def claim_route(conn: psycopg.Connection, route: str, entry: Mapping[str, Any]) -> None:
    """Publish the first routing entry of ``route``; a route another transaction holds or just committed is ``admission_conflict``,
    never overwritten (the guard a reservation reads first cannot see a concurrent claim)."""
    claimed = conn.execute(_CLAIM_ROUTE, (route, canonical_json(dict(entry)), time.time())).fetchone()
    if claimed is None:
        raise AuthorityRefusal("admission_conflict")


def commit_local_target(conn: psycopg.Connection, receipt: Mapping[str, Any], routed: Mapping[str, Any]) -> None:
    """Store the receipt and its route's entry and bump the logical revision, in the caller's transaction."""
    conn.execute("UPDATE gateway_routing SET entry_json = %s WHERE scope = '' AND session_key = %s", (canonical_json(dict(routed)), receipt["route"]))
    conn.execute("UPDATE state_meta SET value = %s WHERE key = %s", (canonical_json(dict(receipt)), RECEIPT_PREFIX + receipt["session_id"]))
    conn.execute("UPDATE sessions SET runtime_revision = runtime_revision + 1 WHERE id = %s", (receipt["session_id"],))


def advance_local_target(conn: psycopg.Connection, parent_session_id: str, child_session_id: str, *, entry: Optional[dict[str, Any]] = None) -> None:
    """Advance the parent's local receipt to ``child_session_id`` and commit it with the route entry: ``storage_unavailable`` for a
    receipt that does not match the parent or fails validation, ``admission_conflict`` when the route no longer targets the parent."""
    parent = one(conn, "SELECT * FROM sessions WHERE id = %s", (parent_session_id,))
    logical_id = parent["chat_id"] if parent else None
    if not logical_id:
        return
    raw = meta(conn, RECEIPT_PREFIX + logical_id)
    if raw is None:
        if logical_id.startswith("local-") or meta(conn, local.LEGACY_PREFIX + logical_id) is not None:
            raise unavailable()
        return
    try:
        receipt = json.loads(raw)
        if (receipt["session_id"] != logical_id or receipt["entry"]["session_id"] != parent_session_id
                or receipt["principal_id"] != parent["user_id"] or receipt["route"] != parent["session_key"]):
            raise unavailable()
        routed = routed_entry(conn, receipt["route"], parent_session_id)
        if routed is None:
            raise AuthorityRefusal("admission_conflict")
        candidate = dict(entry or routed, session_id=child_session_id)
        receipt["entry"] = candidate
        receipt["lineage"] = [*receipt.get("lineage", [logical_id]), child_session_id]
        local.validate_lineage(conn, receipt)
    except AuthorityRefusal:
        raise
    except (KeyError, TypeError, ValueError) as exc:
        raise unavailable() from exc
    commit_local_target(conn, receipt, candidate)


def _untracked_steps(conn: psycopg.Connection, tip: str, lineage: list[str]) -> Optional[list[str]]:
    """Every compression step past ``tip`` in order; None when the chain leads back into itself."""
    steps: list[str] = []
    seen = {*lineage, tip}
    current = tip
    while (step := conn.execute(CHAIN_STEP_SQL, (current,)).fetchone()) is not None:
        if step[0] in seen:
            return None
        seen.add(step[0])
        steps.append(step[0])
        current = step[0]
    return steps


def adoptable_compression(conn: psycopg.Connection, receipt: Mapping[str, Any]) -> Optional[tuple[list[str], dict[str, Any]]]:
    """``(steps, routed)`` when every compression step past the tip carries the receipt's route, owner and principal and the
    route still targets the tip, else None."""
    tip = receipt["entry"]["session_id"]
    children = _untracked_steps(conn, tip, receipt.get("lineage", [receipt["session_id"]]))
    if not children:
        return None
    identity = (receipt["route"], receipt["session_id"], receipt["principal_id"])
    for child_id in children:
        child = conn.execute("SELECT session_key, chat_id, user_id FROM sessions WHERE id = %s", (child_id,)).fetchone()
        if child is None or tuple(child) != identity:
            return None
    routed = routed_entry(conn, receipt["route"], tip)
    return (children, routed) if routed is not None else None


def with_adopted_compression(receipt: Mapping[str, Any], children: list[str]) -> dict[str, Any]:
    """``receipt`` as the adoption commits it: ``children`` appended to its lineage and its entry moved to the last one."""
    return dict(receipt, entry=dict(receipt["entry"], session_id=children[-1]),
                lineage=[*receipt.get("lineage", [receipt["session_id"]]), *children])
