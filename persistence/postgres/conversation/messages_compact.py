"""In-place compaction of the Postgres message repository: the compaction commit, the held-row staleness compare and the in-place
prune rewrite."""

from __future__ import annotations

from dataclasses import fields, replace
from typing import Mapping, Optional, Sequence

import psycopg

from persistence import HeldRowRewritten, PruneRowUnresolved, RowVisibility
from persistence.conversation.messages import (
    CompactionResult, HeldCoverage, HeldMessage, NewMessage, PrunedRowChange, PruneRewriteResult, Watermark,
)
from persistence.core.identity import JsonValue, MessageId, SessionId

from .._backend import PostgresStore
from .._errors import translated
from . import _message_rows as store
from ._common import lock_ids
from ._message_codec import StoredRow, payload, row_snapshot, row_stamp
from ._message_coverage import PRUNE_FIXED, carried_ids, held_mismatches, proved_ids, pruned_target, superseded
from ._message_display import display_identity, display_key
from ._message_guards import merge_model_config, require_session, session_exists, verify_lease, verify_turn_lease

__all__ = ["MessageCompaction", "compact_on"]


def compact_on(conn: psycopg.Connection, session_id: SessionId, replacement: Sequence[NewMessage], *, watermark: Optional[Watermark] = None,
               carried_tail_count: int = 0, lock_holder: Optional[str] = None, model_config_patch: Optional[Mapping[str, JsonValue]] = None,
               carried: Sequence[HeldMessage] = (), coverage: Optional[HeldCoverage] = None,
               held_for_cas: Optional[Sequence[HeldMessage]] = None) -> CompactionResult:
    """The compaction commit inside the caller's transaction."""
    lock_ids(conn, [session_id])
    verify_lease(conn, session_id, lock_holder)
    if model_config_patch is not None and not session_exists(conn, session_id):
        raise ValueError(f"Session not found: {session_id}")
    session_rows = store.load_session(conn, session_id)
    if held_for_cas and held_mismatches(session_rows, held_for_cas):
        raise HeldRowRewritten(session_id)
    if replacement:
        require_session(conn, session_id)
    active = [row for row in session_rows if row.visibility is RowVisibility.ACTIVE]
    floor = None if watermark is None else int(watermark.last_active or 0)
    rewound, tail = superseded(active, replacement, carried_tail_count, carried_ids(active, carried),
                               proved_ids(active, coverage, floor), watermark)
    for row in active:
        row.visibility = RowVisibility.REWOUND if row.id in rewound else RowVisibility.COMPACTION_ARCHIVED
    store.set_visibility(conn, active)
    inserted = store.insert_rows(conn, session_id, replacement)
    store.clone_rows(conn, session_id, tail)
    store.recount(conn, session_id)
    if model_config_patch is not None:
        merge_model_config(conn, session_id, model_config_patch)
    store.sync_display(conn, session_id)
    count = int(conn.execute("SELECT COUNT(*) FROM messages WHERE session_id = %s AND active = 1", (session_id,)).fetchone()[0])
    return CompactionResult(active_count=count, rows=tuple(row_stamp(row) for row in inserted))


class MessageCompaction:
    """The compaction commit and the prune rewrite."""

    def __init__(self, store_: PostgresStore) -> None:
        self._store = store_

    def compact(self, session_id: SessionId, replacement: Sequence[NewMessage], *, watermark: Optional[Watermark] = None,
                carried_tail_count: int = 0, lock_holder: Optional[str] = None, model_config_patch: Optional[Mapping[str, JsonValue]] = None,
                carried: Sequence[HeldMessage] = (), coverage: Optional[HeldCoverage] = None,
                held_for_cas: Optional[Sequence[HeldMessage]] = None) -> CompactionResult:
        with translated(), self._store.connection() as conn:
            return compact_on(conn, session_id, replacement, watermark=watermark, carried_tail_count=carried_tail_count, lock_holder=lock_holder,
                              model_config_patch=model_config_patch, carried=carried, coverage=coverage, held_for_cas=held_for_cas)

    def rewritten_held_row_ids(self, session_id: SessionId, held: Sequence[HeldMessage]) -> tuple[MessageId, ...]:
        with translated(), self._store.connection() as conn:
            return tuple(MessageId(i) for i in held_mismatches(store.load_session(conn, session_id), held))

    def rewrite_pruned_rows(self, session_id: SessionId, changes: Sequence[PrunedRowChange], *,
                            model_config_patch: Optional[Mapping[str, JsonValue]] = None, turn_lease_holder: Optional[str] = None,
                            turn_lease_ttl_seconds: float = 300.0) -> PruneRewriteResult:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            # The turn lease is checked first and renewed only once every refusal has passed.
            verify_turn_lease(conn, session_id, turn_lease_holder, turn_lease_ttl_seconds, renew=False)
            if model_config_patch is not None and not session_exists(conn, session_id):
                raise ValueError(f"Session not found: {session_id}")
            session_rows = store.load_session(conn, session_id)
            planned = [self._plan(session_rows, change, session_id) for change in changes]
            verify_turn_lease(conn, session_id, turn_lease_holder, turn_lease_ttl_seconds)
            snapshots = [None if entry is None else self._rewrite(conn, session_id, *entry) for entry in planned]
            if model_config_patch is not None:
                merge_model_config(conn, session_id, model_config_patch)
            if any(entry is not None for entry in planned):
                store.sync_display(conn, session_id)
        return PruneRewriteResult(rewritten=len(changes) - snapshots.count(None), snapshots=tuple(snapshots))

    @staticmethod
    def _plan(session_rows: Sequence[StoredRow], change: PrunedRowChange, session_id: SessionId) -> Optional[tuple[StoredRow, NewMessage]]:
        """The row a prune change names and what it becomes, ``None`` for a change that alters nothing. Refusals before any write."""
        row = pruned_target(session_rows, change.original, session_id)
        if change.replacement.role != row.message.role:
            raise PruneRowUnresolved(session_id, "a prune replacement changed the message role")
        # Only what the prune changed against the row as written is overwritten; the rest stays as stored.
        keep = row.message.role == "assistant"
        before, after = payload(change.before, keep_reasoning=keep), payload(change.replacement, keep_reasoning=keep)
        changed = {f.name: getattr(after, f.name) for f in fields(NewMessage)
                   if f.name not in PRUNE_FIXED and getattr(after, f.name) != getattr(before, f.name)}
        return (row, replace(row.message, **changed)) if changed else None

    @staticmethod
    def _rewrite(conn: psycopg.Connection, session_id: str, row: StoredRow, rewritten: NewMessage) -> str:
        """The archived twin keeps the pre-prune body; both keep the logical message's display slot, the live row showing the stub
        in place."""
        slot = row.display_slot if row.display_slot is not None else row.id
        store.insert_twin(conn, session_id, row.message, slot, row.display_identity)
        row.message, row.display_slot = rewritten, slot
        row.display_identity = display_identity(display_key(row))
        store.write_row(conn, row)
        store.bump_revision(conn, session_id)
        return row_snapshot(rewritten)
