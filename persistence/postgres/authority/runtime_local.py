"""The stored facts of a local conversation and of unbound history that the runtime verbs read: the local policy receipt, its
validated lineage and physical target, the history-control binding and the owner test the delete walk runs on each chain member.

The receipt, the legacy record and the history binding are ``state_meta`` rows under the gateway's keys, so the binding
repository and this one read one store. Every function runs on the caller's connection, inside the caller's transaction.
"""

from __future__ import annotations

import itertools
import json
from typing import Any, Mapping, Optional

import psycopg

from persistence.authority.bindings import local_session_id
from persistence.authority.vocabulary import OwnerRule
from persistence.core.errors import AuthorityRefusal
from session_rules.legacy_local import bindings_agree, legacy_account_label, legacy_history_row, owners_agree

from ..conversation._common import CHAIN_STEP_SQL, one
from ..conversation._retirement import POLICY_PREFIX

__all__ = ["HISTORY_PREFIX", "history_binding", "history_row", "owner_user", "physical_target", "receipt", "same_history_owner",
           "validate_lineage"]

HISTORY_PREFIX = "gateway.history_control.v1."
LEGACY_PREFIX = "gateway.local_legacy.v1:"
_ROUTE_COLUMNS = "SELECT source, user_id, session_key, chat_id, origin_json FROM sessions WHERE id = %s"


def _unavailable() -> AuthorityRefusal:
    return AuthorityRefusal("storage_unavailable")


def _meta(conn: psycopg.Connection, key: str) -> Optional[str]:
    row = conn.execute("SELECT value FROM state_meta WHERE key = %s", (key,)).fetchone()
    return row[0] if row else None


def receipt(conn: psycopg.Connection, session_id: str) -> Optional[dict[str, Any]]:
    """The local policy receipt stored for ``session_id``, None when it holds none."""
    saved = _meta(conn, POLICY_PREFIX + session_id)
    return None if saved is None else json.loads(saved)


def _lineage_root(conn: psycopg.Connection, saved: Mapping[str, Any]) -> str:
    root = saved.get("legacy_session_id", saved["session_id"])
    if "legacy_session_id" in saved:
        if root != saved["session_id"]:
            raise _unavailable()
        legacy = _meta(conn, LEGACY_PREFIX + root)
        expected = {key: saved[key] for key in ("session_id", "profile_id", "principal_id", "legacy_session_id")}
        if legacy is None or json.loads(legacy) != expected:
            raise _unavailable()
    return str(root)


def _link_valid(conn: psycopg.Connection, parent_id: str, child_id: str) -> bool:
    parent = conn.execute("SELECT end_reason FROM sessions WHERE id = %s", (parent_id,)).fetchone()
    child = conn.execute("SELECT parent_session_id, model_config FROM sessions WHERE id = %s", (child_id,)).fetchone()
    if parent is None or child is None or child[0] != parent_id:
        return False
    if parent[0] == "session_reset":
        return json.loads(child[1] or "{}").get("_reset_from") == parent_id
    step = conn.execute(CHAIN_STEP_SQL, (parent_id,)).fetchone()
    return parent[0] == "compression" and step is not None and step[0] == child_id


def validate_lineage(conn: psycopg.Connection, saved: Mapping[str, Any]) -> str:
    """The validated tip of the receipt's lineage; ``storage_unavailable`` when the receipt does not hold together."""
    try:
        if "legacy_session_id" not in saved and saved["session_id"] != local_session_id(saved["profile_id"], saved["principal_id"], saved["request_id"]):
            raise _unavailable()
        root = _lineage_root(conn, saved)
        lineage = saved.get("lineage", [root])
        if (not isinstance(lineage, list) or not lineage or len(set(lineage)) != len(lineage)
                or lineage[0] != root or lineage[-1] != saved["entry"]["session_id"]):
            raise _unavailable()
        if not all(_link_valid(conn, parent, child) for parent, child in itertools.pairwise(lineage)):
            raise _unavailable()
        if conn.execute(CHAIN_STEP_SQL, (lineage[-1],)).fetchone() is not None:
            raise _unavailable()
    except (KeyError, TypeError, ValueError) as exc:
        raise _unavailable() from exc
    return str(lineage[-1])


def physical_target(conn: psycopg.Connection, session_id: str) -> str:
    """The receipt's validated tip; the id itself without a receipt."""
    saved = receipt(conn, session_id)
    if saved is None:
        return session_id
    if saved["session_id"] != session_id:
        raise _unavailable()
    return validate_lineage(conn, saved)


def owner_user(row: Mapping[str, Any]) -> Any:
    """The row's owner identity; the Desktop Nous-account label is none."""
    return None if legacy_account_label(dict(row)) else row.get("user_id")


def history_row(row: Mapping[str, Any], owner: Optional[OwnerRule]) -> bool:
    """Owner history a sidebar edit may claim: an import, or legacy history of a local surface or a client app."""
    return row.get("source") == "import" or legacy_history_row(dict(row), owner)


def history_binding(conn: psycopg.Connection, session_id: str) -> Optional[str]:
    return _meta(conn, HISTORY_PREFIX + session_id)


def _routed(row: Mapping[str, Any]) -> bool:
    return bool(row["session_key"] or row["chat_id"] or row["origin_json"])


def same_history_owner(conn: psycopg.Connection, anchor_id: str, session_id: str, owner: Optional[OwnerRule] = None) -> bool:
    """Whether chain member ``session_id`` is history the authorizer of ``anchor_id`` controls: a routed member carries the
    anchor's user, route and chat; a routeless one needs a binding agreeing with the anchor's, and unbound it is legacy history
    or shares an unrouted anchor's source, with no owner stamp disagreeing with the anchor's under ``owner``."""
    anchor, row = one(conn, _ROUTE_COLUMNS, (anchor_id,)), one(conn, _ROUTE_COLUMNS, (session_id,))
    if anchor is None or row is None:
        return False
    if _routed(row):
        return all(row[key] == anchor[key] for key in ("user_id", "session_key", "chat_id"))
    binding = history_binding(conn, session_id)
    if not bindings_agree(binding, history_binding(conn, anchor_id), owner):
        return False
    routeless_peer = row["source"] == anchor["source"] and not _routed(anchor)
    return binding is not None or ((history_row(row, owner) or routeless_peer)
                                   and (owner_user(row) in (None, "") or owners_agree(owner_user(row), anchor["user_id"], owner)))
