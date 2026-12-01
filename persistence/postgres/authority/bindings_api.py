"""The API binding verbs of the bindings repository: ``bind_api``, ``api_binding`` and ``declared_session``.

An API binding receipt is a ``state_meta`` row under ``API_BINDING_PREFIX`` and a declared conversation key a row under
``API_DECLARED_PREFIX`` holding the session id. ``bind_api`` writes the key, the row, the route and the receipt in one
transaction under the session's advisory lock, so a receipt present answers an exact retry and nothing is half written.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Optional

import psycopg

from persistence.authority.admissions import AdmissionGate, raise_gate
from persistence.authority.bindings import ApiBinding, NewApiBinding, api_generation_id
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal
from persistence.core.identity import SessionId

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import lock_ids, one
from ..conversation._retirement import API_BINDING_PREFIX, API_DECLARED_PREFIX, RETIRED_PREFIX, is_retired
from . import admissions_rows as rows
from .bindings_lineage import meta, store_route

__all__ = ["ApiBindings"]

# Main's logger name for API route warnings.
logger = logging.getLogger("gateway.session_api")
_RECEIPT_ONCE = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING"


def _keep_passed_fences(conn: psycopg.Connection, walked_from: str, session_id: str) -> bool:
    """Whether every ``api_generation_id(walked_from, n)`` before ``session_id`` is retired; each passed marker loses its expiry,
    so a sweep aging it out cannot send a later walk back to the passed generation."""
    generation = 0
    while (sid := str(api_generation_id(walked_from, generation))) != session_id:
        stored = meta(conn, RETIRED_PREFIX + sid)
        if stored is None:
            return False
        try:
            marker = json.loads(stored)
        except ValueError:
            marker = None
        if isinstance(marker, dict) and marker.pop("expires", None) is not None:
            conn.execute("UPDATE state_meta SET value = %s WHERE key = %s", (json.dumps(marker), RETIRED_PREFIX + sid))
        generation += 1
    return True


def _declare(conn: psycopg.Connection, key: str, session_id: str) -> None:
    """Register ``key`` to ``session_id`` once. The claim is the insert itself: a conflict waits for the competing transaction, and
    only a holder that is this session passes, so of two sessions declaring one key exactly one wins and the other refuses."""
    claimed = conn.execute(_RECEIPT_ONCE + " RETURNING 1", (API_DECLARED_PREFIX + key, session_id)).fetchone()
    if claimed is None and meta(conn, API_DECLARED_PREFIX + key) != session_id:
        raise AuthorityRefusal("admission_conflict")


def _heal_replacement(conn: psycopg.Connection, caller: str, holder: str) -> bool:
    """The route is derived from the caller's id, so only the stale-route heal names another session on it, one with no binding of
    its own: the caller takes the route back and the replacement keeps its transcript. A holder with its own binding refuses."""
    if meta(conn, API_BINDING_PREFIX + holder) is not None:
        return False
    logger.warning("API route of %s taken back from heal replacement %s", caller, holder)
    return True


class ApiBindings:
    """The API binding verbs of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def bind_api(self, *, epoch: int, binding: NewApiBinding, gate: AdmissionGate = None, walked_from: SessionId | None = None) -> None:
        sid = str(binding.session_id)
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            raise_gate(gate)
            lock_ids(conn, [sid])
            if is_retired(conn, sid):
                raise AuthorityRefusal("not_found")
            if walked_from and not _keep_passed_fences(conn, str(walked_from), sid):
                raise AuthorityRefusal("chain_moved")
            saved = meta(conn, API_BINDING_PREFIX + sid)
            if saved is not None:
                self._check_saved(json.loads(saved), binding)
                return
            if binding.declared_key:
                _declare(conn, binding.declared_key, sid)
            self._bind_row(conn, binding)

    @staticmethod
    def _check_saved(stored: dict[str, Any], binding: NewApiBinding) -> None:
        if stored.get("storage_source", "api_server") != binding.storage_source:
            raise AuthorityRefusal("permission_denied")
        if binding.declared_key and stored.get("declared_key") != binding.declared_key:
            raise AuthorityRefusal("admission_conflict")

    @staticmethod
    def _bind_row(conn: psycopg.Connection, binding: NewApiBinding) -> None:
        """The row, route and receipt half of ``bind_api``."""
        sid, route, source = str(binding.session_id), binding.route, binding.storage_source
        receipt: dict[str, Any] = json.loads(json.dumps(dict(binding.receipt)))
        row = one(conn, "SELECT source, session_key, title FROM sessions WHERE id = %s", (sid,))
        if row is not None and row["source"] != source:
            raise AuthorityRefusal("permission_denied")
        if source == "bot_room":
            if row is not None and row["title"] != binding.title:
                raise AuthorityRefusal("admission_conflict")
            if conn.execute("SELECT 1 FROM sessions WHERE title = %s AND id <> %s", (binding.title, sid)).fetchone():
                raise AuthorityRefusal("admission_conflict")
        legacy_key = binding.declared_key or binding.caller_key
        if row is not None and row["session_key"] not in (None, "", route):
            # An earlier release stored the caller-declared key on the row: exactly that key adopts it onto the canonical route.
            if not legacy_key or row["session_key"] != legacy_key:
                raise AuthorityRefusal("admission_conflict")
            _declare(conn, legacy_key, sid)
            receipt["declared_key"] = legacy_key
        existing = conn.execute("SELECT entry_json FROM gateway_routing WHERE scope = '' AND session_key = %s", (route,)).fetchone()
        held = json.loads(existing[0])["session_id"] if existing is not None else sid
        if held != sid and not _heal_replacement(conn, sid, held):
            raise AuthorityRefusal("admission_conflict")
        conn.execute("INSERT INTO sessions (id, source, title, hidden, started_at) VALUES (%s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                     (sid, source, binding.title, int(source == "bot_room"), binding.started_at))
        conn.execute("UPDATE sessions SET session_key = %s, chat_id = %s, user_id = %s, chat_type = 'dm', origin_json = %s WHERE id = %s",
                     (route, sid, binding.origin["user_id"], canonical_json(dict(binding.origin)), sid))
        store_route(conn, route, binding.entry)
        conn.execute(_RECEIPT_ONCE, (API_BINDING_PREFIX + sid, canonical_json(receipt)))

    def api_binding(self, session_id: SessionId) -> Optional[ApiBinding]:
        with translated(), self._store.connection() as conn:
            saved = meta(conn, API_BINDING_PREFIX + str(session_id))
        if saved is None:
            return None
        receipt = json.loads(saved)
        identity = receipt.get("room_identity")
        return ApiBinding(
            profile_id=receipt["profile_id"], session_id=SessionId(receipt["session_id"]), route=receipt["route"], entry=receipt["entry"],
            declared_key=receipt.get("declared_key"), storage_source=receipt.get("storage_source", "api_server"),
            room_identity=tuple(identity) if identity is not None else None, room_generation=int(receipt.get("room_generation", 0)))

    def declared_session(self, declared_key: str) -> Optional[SessionId]:
        with translated(), self._store.connection() as conn:
            holder = meta(conn, API_DECLARED_PREFIX + declared_key)
        return None if holder is None else SessionId(holder)
