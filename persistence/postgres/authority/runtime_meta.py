"""The runtime verbs beside ``mutate`` and the picks: the epoch, mutation receipts, viewer closes, retirement reads, the
ledger-gated ends and the delete footprint.

The authority epoch is one ``runtime_epoch`` row. ``begin_epoch`` is a conditional upsert that increments it under the row
lock; every write takes the row ``FOR SHARE`` (``admissions_rows.epoch_fence``), so a write never commits under an epoch that
moved on and an epoch begin waits for the writes in flight. M1 serves one pod, so a plain increment is the whole takeover;
the cross-host lease (TTL, heartbeat) is a later milestone. ``end_after_settlement`` carries its epoch, generation and
settlement fences in one conditional ``UPDATE``: a miss is ``False``, not a refusal.
"""

from __future__ import annotations

import json
import time
from typing import Any, Mapping, Optional, Sequence

import psycopg

from persistence.authority.bindings import api_generation_id, generation_request_id, local_session_id, room_session_id
from persistence.authority.runtime import (
    ApiGenerations, DeleteFootprint, GenerationChain, GenerationPick, GenerationRow, PinnedIdentity, RoomGenerations, mutation_receipt_key,
)
from persistence.authority.vocabulary import OwnerRule, admission_fingerprint
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal
from persistence.core.identity import SessionId

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import lock_ids, one
from ..conversation._retirement import IDENTITY_PREFIX, RETIRED_PREFIX, VIEWER_CLOSE_PREFIX, is_retired, local_lineage_owner
from ..conversation.sessions import _Lifecycle
from . import admissions_rows as rows
from . import runtime_guards as guards

__all__ = ["RuntimeMeta", "receipt_row", "replay"]

_UPSERT = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
_BEGIN_EPOCH = ("INSERT INTO runtime_epoch (singleton, epoch, instance_id) VALUES (1, 1, %s) "
                "ON CONFLICT (singleton) DO UPDATE SET epoch = runtime_epoch.epoch + 1, instance_id = EXCLUDED.instance_id RETURNING epoch")
_PENDING_SQL = "SELECT status FROM session_admissions WHERE target_session_id = %s AND status <> 'terminal' ORDER BY seq LIMIT 1"
_END_AFTER_SETTLEMENT = (
    "UPDATE sessions SET ended_at = %s, end_reason = %s WHERE id = %s AND ended_at IS NULL AND runtime_generation = %s "
    "AND EXISTS (SELECT 1 FROM runtime_epoch WHERE singleton = 1 AND epoch = %s) "
    "AND EXISTS (SELECT 1 FROM session_admissions WHERE admission_id = %s AND target_session_id = %s AND status = 'terminal' "
    "AND generation = %s AND owner_epoch = %s) "
    "AND NOT EXISTS (SELECT 1 FROM session_admissions WHERE target_session_id = %s AND status <> 'terminal')")


def replay(conn: psycopg.Connection, key: str, digest: str) -> Optional[dict[str, Any]]:
    """The stored result of an exact retry, None when unseen; the same identity with another request is ``admission_conflict``."""
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (key,)).fetchone()
    if saved is None:
        return None
    receipt = json.loads(saved[0])
    if receipt["digest"] != digest:
        raise AuthorityRefusal("admission_conflict")
    return receipt["result"]


def _derive(chain: GenerationChain, generation: int) -> str:
    if isinstance(chain, ApiGenerations):
        return str(api_generation_id(chain.session_id, generation))
    if isinstance(chain, RoomGenerations):
        return str(room_session_id(chain.identity, generation))
    return str(local_session_id(chain.profile_id, chain.principal_id, generation_request_id(chain.base_request_id, generation)))


def _identity_held(conn: psycopg.Connection, pinned: PinnedIdentity, session_id: str) -> bool:
    identity = admission_fingerprint(canonical_target=session_id, payload={"principal": pinned.principal_id, "request": pinned.request_id})
    return conn.execute("SELECT 1 FROM state_meta WHERE key = %s", (IDENTITY_PREFIX + identity,)).fetchone() is not None


class RuntimeMeta:
    """The epoch, receipt, viewer-close, retirement and ledger-end verbs of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def begin_epoch(self, *, instance_id: str) -> int:
        rows.text(instance_id)
        with translated(), self._store.connection() as conn:
            return int(conn.execute(_BEGIN_EPOCH, (instance_id,)).fetchone()[0])

    def current_epoch(self) -> Optional[int]:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT epoch FROM runtime_epoch WHERE singleton = 1").fetchone()
        return int(row[0]) if row else None

    def has_mutation_receipt(self, principal_id: str, session_id: str, request_id: str) -> bool:
        for value in (principal_id, session_id, request_id):
            rows.text(value)
        key, _digest = mutation_receipt_key(principal_id, session_id, request_id, operation="model", payload={}, expected_revision=0)
        with translated(), self._store.connection() as conn:
            return conn.execute("SELECT 1 FROM state_meta WHERE key = %s", (key,)).fetchone() is not None

    # ── viewer closes ──

    def store_viewer_close(self, epoch: int, *, session_id: str, record: str) -> None:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            conn.execute(_UPSERT, (VIEWER_CLOSE_PREFIX + session_id, record))

    def forget_viewer_close(self, epoch: int, *, session_id: str, record: str) -> bool:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            return conn.execute("DELETE FROM state_meta WHERE key = %s AND value = %s", (VIEWER_CLOSE_PREFIX + session_id, record)).rowcount > 0

    def viewer_close(self, session_id: str) -> Optional[str]:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT value FROM state_meta WHERE key = %s", (VIEWER_CLOSE_PREFIX + session_id,)).fetchone()
        return row[0] if row else None

    def viewer_closes(self) -> list[tuple[str, str]]:
        with translated(), self._store.connection() as conn:
            stored = conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s)", (VIEWER_CLOSE_PREFIX,)).fetchall()
        return sorted((key[len(VIEWER_CLOSE_PREFIX):], value) for key, value in stored)

    # ── retirement reads ──

    def retired_session(self, session_id: str) -> bool:
        with translated(), self._store.connection() as conn:
            return is_retired(conn, session_id)

    def first_generation(self, chain: GenerationChain, *, pinned: Optional[PinnedIdentity] = None, start: int = 0) -> GenerationPick:
        """The first generation of a derived session id a NEW request may use, from ``start``: a deleted id stays retired for
        good, so the walk moves to the next generation unless an exact retry holding its identity pins the retired one."""
        generation = start
        with translated(), self._store.connection() as conn:
            while True:
                sid = _derive(chain, generation)
                if not is_retired(conn, sid):
                    row = one(conn, "SELECT title, source, archived FROM sessions WHERE id = %s", (sid,))
                    return GenerationPick(generation=generation, session_id=sid, row=None if row is None else GenerationRow(
                        title=row["title"], source=row["source"], archived=bool(row["archived"])))
                if pinned is not None and _identity_held(conn, pinned, sid):
                    return GenerationPick(generation=generation, session_id=sid, row=None)
                generation += 1

    def expiring_retirements(self, session_ids: Sequence[str]) -> set[str]:
        ids = list(session_ids)
        with translated(), self._store.connection() as conn:
            stored = conn.execute("SELECT key, value FROM state_meta WHERE key = ANY(%s)", ([RETIRED_PREFIX + sid for sid in ids],)).fetchall()
        expiring: set[str] = set()
        for key, value in stored:
            try:
                marker = json.loads(value)
            except ValueError:
                continue
            if isinstance(marker, dict) and marker.get("expires"):
                expiring.add(key[len(RETIRED_PREFIX):])
        return expiring

    # ── ledger-gated ends ──

    def pending_ledger_status(self, session_key: str) -> Optional[str]:
        with translated(), self._store.connection() as conn:
            row = conn.execute(_PENDING_SQL, (session_key,)).fetchone()
        return row[0] if row else None

    def end_unless_ledger_busy(self, session_id: str, *, session_key: Optional[str], end_reason: str) -> bool:
        """End the row unless the durable ledger still holds work for it; True when it may end (ended now, or already ended).
        The ledger names a local session by its logical id (the row's ``chat_id``), so the physical id, the key, that id and
        the lineage owner are all checked; the check and the stamp share the session's lock, so an admit cannot slip between."""
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            row = conn.execute("SELECT chat_id FROM sessions WHERE id = %s", (session_id,)).fetchone()
            ids = {session_id, str(session_key or "")}
            if row is not None and str(row[0] or "").startswith("local-"):
                ids.add(str(row[0]))
            ids.add(local_lineage_owner(conn, session_id))
            if any(conn.execute(_PENDING_SQL, (sid,)).fetchone() is not None for sid in ids if sid):
                return False
            _Lifecycle._stamp_end(conn, "UPDATE sessions SET ended_at = %s, end_reason = %s WHERE id = %s AND ended_at IS NULL",
                                  (time.time(), end_reason, session_id), session_id, end_reason)
            return True

    def end_after_settlement(self, epoch: int, *, session_id: str, admission_id: str, generation: int, admission_epoch: int, reason: str) -> bool:
        """End only the settled admitted generation: the epoch row is held ``FOR SHARE`` first, then the session generation, the
        settlement and the quiet ledger are the conditions of one ``UPDATE``, so a stale fence answers False."""
        if any(type(value) is not int for value in (epoch, generation, admission_epoch)):
            return False
        with translated(), self._store.connection() as conn:
            try:
                rows.epoch_fence(conn, epoch)  # holds the epoch row FOR SHARE, so a begin_epoch cannot commit between this check and the write
            except AuthorityRefusal:
                return False
            lock_ids(conn, [session_id])
            params = (time.time(), reason, session_id, generation, epoch, admission_id, session_id, generation, admission_epoch, session_id)
            return _Lifecycle._stamp_end(conn, _END_AFTER_SETTLEMENT, params, session_id, reason) > 0

    def delete_footprint(self, session_id: SessionId, owner: Optional[OwnerRule]) -> DeleteFootprint:
        with translated(), self._store.connection() as conn:
            targets = guards.delete_targets(conn, str(session_id), owner)
            children = [row[0] for row in conn.execute("SELECT id FROM sessions WHERE parent_session_id = ANY(%s)", (targets,)).fetchall()]
        return DeleteFootprint(targets=tuple(SessionId(sid) for sid in targets), children=tuple(SessionId(sid) for sid in children))


def receipt_row(result: Mapping[str, Any], digest: str) -> str:
    """The stored receipt text of ``result`` under ``digest``."""
    return canonical_json({"digest": digest, "result": dict(result)})
