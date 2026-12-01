"""The read verbs of the bindings repository: the receipt, the marks and lineages, the compression judgements, the legacy adoption
scan, the hand-off head and the receipts boot restores. Each reads one transaction's snapshot."""

from __future__ import annotations

import json
from typing import Any, Optional

import psycopg

from persistence.authority.bindings import BindingMarks, LegacyAdoptionScan, LocalLineage, SessionBinding
from persistence.authority.vocabulary import LEGACY_LOCAL_SOURCES, OwnerRule
from persistence.core.identity import SessionId
from session_rules.legacy_local import not_client_labels

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import compression_tip
from ..conversation._retirement import VIEWER_CLOSE_PREFIX, local_conversation_ids, local_lineage_owner
from . import runtime_local as local
from .bindings_lineage import (
    RECEIPT_PREFIX, adoptable_compression, binding_of, meta, receipt_of, stored_receipt, with_adopted_compression,
)

__all__ = ["Reads"]

_HISTORY_SQL = (
    "SELECT 1 FROM messages WHERE session_id = %(s)s UNION ALL SELECT 1 FROM session_admissions WHERE target_session_id = %(s)s "
    "UNION ALL SELECT 1 FROM sessions WHERE parent_session_id = %(s)s LIMIT 1")
_SCAN_SQL = (
    "SELECT id FROM sessions WHERE source = ANY(%s) OR (NOT source = ANY(%s) AND COALESCE(session_key, '') = '' "
    "AND COALESCE(chat_id, '') = '' AND COALESCE(origin_json, '') = '') ORDER BY started_at, id")
_OPEN_ADMISSIONS = "SELECT DISTINCT target_session_id FROM session_admissions WHERE status IN ('queued', 'started', 'unknown')"


def _receipts(conn: psycopg.Connection) -> list[tuple[str, str]]:
    """``(owner id, stored text)`` of every receipt, in store order."""
    stored = conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s) ORDER BY seq", (RECEIPT_PREFIX,)).fetchall()
    return [(key[len(RECEIPT_PREFIX):], value) for key, value in stored]


def _target(raw: Any) -> Optional[str]:
    """The stored receipt's ``entry['session_id']``, None when it does not decode to an object holding an object ``entry``."""
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    entry = value.get("entry") if isinstance(value, dict) else None
    return entry.get("session_id") if isinstance(entry, dict) else None


class Reads:
    """The read verbs of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def target_has_history(self, session_id: str) -> bool:
        with translated(), self._store.connection() as conn:
            return conn.execute(_HISTORY_SQL, {"s": session_id}).fetchone() is not None

    def receipt(self, session_id: SessionId) -> SessionBinding:
        with translated(), self._store.connection() as conn:
            return binding_of(stored_receipt(conn, str(session_id)))

    def local_session_ids(self) -> list[SessionId]:
        with translated(), self._store.connection() as conn:
            return [SessionId(owner) for owner, _raw in _receipts(conn)]

    def list_lineages(self) -> list[LocalLineage]:
        with translated(), self._store.connection() as conn:
            stored = _receipts(conn)
        found: list[LocalLineage] = []
        for _owner, raw in stored:
            try:
                receipt = json.loads(raw)
            except (TypeError, ValueError):
                continue
            owner = receipt.get("session_id") if isinstance(receipt, dict) else None
            lineage = receipt.get("lineage") if isinstance(owner, str) else None
            if isinstance(lineage, list):
                found.append(LocalLineage(owner=SessionId(owner), lineage=tuple(SessionId(sid) for sid in lineage if isinstance(sid, str))))
        return found

    def binding_marks(self, session_id: SessionId, *, lineage_of: SessionId | None = None) -> BindingMarks:
        sid = str(session_id)
        with translated(), self._store.connection() as conn:
            policy = meta(conn, RECEIPT_PREFIX + sid) is not None
            legacy = meta(conn, local.LEGACY_PREFIX + sid) is not None
            owner = local_lineage_owner(conn, str(lineage_of)) if lineage_of and (policy or legacy) else None
        return BindingMarks(policy=policy, legacy=legacy, lineage_owner=None if owner is None else SessionId(owner))

    def lineage_owner(self, session_id: SessionId) -> SessionId:
        with translated(), self._store.connection() as conn:
            return SessionId(local_lineage_owner(conn, str(session_id)))

    def conversation_ids(self, session_id: SessionId) -> list[SessionId]:
        with translated(), self._store.connection() as conn:
            return [SessionId(sid) for sid in local_conversation_ids(conn, str(session_id))]

    def validate_lineage(self, receipt: SessionBinding) -> SessionId:
        with translated(), self._store.connection() as conn:
            return SessionId(local.validate_lineage(conn, receipt_of(receipt)))

    def compression_adoptable(self, receipt: SessionBinding) -> bool:
        with translated(), self._store.connection() as conn:
            return adoptable_compression(conn, receipt_of(receipt)) is not None

    def restorable(self, receipt: SessionBinding) -> SessionBinding:
        judged = receipt_of(receipt)
        with translated(), self._store.connection() as conn:
            adoptable = adoptable_compression(conn, judged)
            if adoptable is not None:
                judged = with_adopted_compression(judged, adoptable[0])
            local.validate_lineage(conn, judged)
        return binding_of(judged)

    def legacy_adoption_scan(self, owner: OwnerRule) -> LegacyAdoptionScan:
        refused = sorted(not_client_labels(owner))
        with translated(), self._store.connection() as conn:
            ids = [row[0] for row in conn.execute(_SCAN_SQL, (sorted(LEGACY_LOCAL_SOURCES), refused)).fetchall()]
            marked = {key[len(prefix):] for prefix in (RECEIPT_PREFIX, local.LEGACY_PREFIX)
                      for (key,) in conn.execute("SELECT key FROM state_meta WHERE starts_with(key, %s)", (prefix,)).fetchall()}
        return LegacyAdoptionScan(session_ids=tuple(SessionId(sid) for sid in ids), marked=frozenset(marked))

    def handoff_head(self, session_id: SessionId) -> tuple[Optional[SessionId], SessionId]:
        """``(local owner or None, row)`` a ``/handoff`` moves: a local conversation continues from its receipt's current target,
        any other row from its compression tip."""
        with translated(), self._store.connection() as conn:
            owner = local_lineage_owner(conn, str(session_id))
            saved = meta(conn, RECEIPT_PREFIX + owner)
            target = _target(saved) if saved is not None else None
            tip = compression_tip(conn, target or str(session_id))
        return (SessionId(owner) if target else None), SessionId(tip)

    def boot_session_ids(self) -> list[SessionId]:
        """The receipts boot restores: an open target (or one compressed away), unsettled input or a stored close."""
        with translated(), self._store.connection() as conn:
            stored = _receipts(conn)
            targets = [t for _owner, raw in stored if isinstance(t := _target(raw), str)]
            ended = {sid: reason for sid, reason in conn.execute(
                "SELECT id, end_reason FROM sessions WHERE id = ANY(%s) AND ended_at IS NOT NULL", (targets,)).fetchall()}
            busy = {row[0] for row in conn.execute(_OPEN_ADMISSIONS).fetchall()}
            closed = {key[len(VIEWER_CLOSE_PREFIX):] for (key,) in conn.execute(
                "SELECT key FROM state_meta WHERE starts_with(key, %s)", (VIEWER_CLOSE_PREFIX,)).fetchall()}
        return [SessionId(owner) for owner, raw in stored
                if ended.get(_target(raw)) in (None, "compression") or owner in busy or owner in closed]
