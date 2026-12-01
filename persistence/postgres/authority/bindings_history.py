"""Control-only ownership of unbound legacy history for the bindings repository: the history-control record, the claim check the
gateway runs before it and the authorization. The actor's ``may_create`` is the gateway's reading of its capabilities; stored owners
and bindings compare through the owner rule under the caller's ``OwnerRule``."""

from __future__ import annotations

from typing import Any, Mapping, Optional

import psycopg

from persistence.authority.vocabulary import OwnerRule
from persistence.core.errors import ProofRejected
from persistence.core.identity import SessionId
from session_rules.legacy_local import binding_names, same_owner

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import one, own_profile
from . import runtime_local as local

__all__ = ["History"]


def _routed(row: Mapping[str, Any]) -> bool:
    return bool(row["session_key"] or row["chat_id"] or row["origin_json"])


def _require_claim(conn: psycopg.Connection, store: PostgresStore, row: Optional[Mapping[str, Any]], sid: str, subject: str,
                   native_transport: bool, owner: Optional[OwnerRule]) -> None:
    """An unrouted, unclaimed row outside this subject's own history refuses ``ProofRejected`` unless ``native_transport``
    (the owner's transport registry's answer) holds."""
    if row is None or _routed(row) or local.history_binding(conn, sid) is not None:
        return
    own = row["profile_name"] in (None, "", own_profile(store.scope) or "default")
    if own and local.owner_user(row) and same_owner(row["user_id"], subject, owner):
        return
    if not native_transport:
        raise ProofRejected("session", sid)


class History:
    """``authorize_history`` and ``history_binding`` of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def authorize_history(self, *, session_id: SessionId, profile_id: str, subject: str, may_create: bool,
                          native_transport: bool | None = None, owner: OwnerRule | None) -> bool:
        sid = str(session_id)
        with translated(), self._store.connection() as conn:
            row = one(conn, "SELECT * FROM sessions WHERE id = %s", (sid,))
            if native_transport is not None:
                _require_claim(conn, self._store, row, sid, subject, native_transport, owner)
            if row is None or _routed(row):
                return False
            saved = local.history_binding(conn, sid)
            if saved is not None:
                if not binding_names(saved, subject, owner):
                    raise ProofRejected("session", sid)
                return True
            if not local.history_row(row, owner):
                return False
            if local.owner_user(row) and not same_owner(row["user_id"], subject, owner):
                raise ProofRejected("session", sid)
            if not may_create:
                raise ProofRejected("session", sid)
            return True

    def history_binding(self, session_id: SessionId) -> Optional[str]:
        with translated(), self._store.connection() as conn:
            return local.history_binding(conn, str(session_id))

