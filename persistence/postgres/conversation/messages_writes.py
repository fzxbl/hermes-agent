"""Transcript writes of the Postgres message repository: appends, detached results, replace, in-place row edits, reactions and the
compression-failure cooldown. Every write runs in one transaction under the session's advisory lock."""

from __future__ import annotations

import copy
import time
from dataclasses import replace
from typing import Any, Callable, Mapping, Optional, Sequence

import psycopg

from persistence import CooldownRestoreRefused, RowVisibility
from persistence.conversation.messages import (
    BatchAppendProgress, BatchAppendResult, CooldownSnapshot, DelegationDelivery, MarkerPurgeReport, NewMessage, Reaction,
    ReplaceMode, ReplaceResult, RowDisposition, RowOutcome, RowUids, UnseenReaction,
)
from persistence.core.identity import JsonValue, MessageId, SessionId
from session_rules import turns

from .._backend import PostgresStore
from .._errors import translated
from . import _message_rows as store
from ._common import lock_ids, rows
from ._message_batch import merge_patch, prestamped, repair_target, resolve_target, restored_row
from ._message_codec import StoredRow, encode_content, from_columns, payload, row_outcome, row_stamp
from ._message_coverage import row_identity
from ._message_guards import write_guards
from ._message_lineage import compression_ancestors, resume_lineage

__all__ = ["MessageWrites"]

_DELIVERY_KINDS = ("async_delegation_complete", "hidden")


def _active(row: Optional[StoredRow], role: Optional[str] = None) -> Optional[StoredRow]:
    if row is None or row.visibility is not RowVisibility.ACTIVE or (role is not None and row.message.role != role):
        return None
    return row


class MessageWrites:
    """Appends, detached results, replace, row edits, reactions and the cooldown."""

    def __init__(self, store_: PostgresStore) -> None:
        self._store = store_

    # ── appends ──

    def append(self, session_id: SessionId, message: NewMessage, *,
               turn_lease_holder: Optional[str] = None, turn_lease_ttl_seconds: float = 300.0) -> MessageId:
        # Only the fields ``append_message`` takes are stored: given tool-call uids, absorbed uids and ``data_use`` are dropped.
        message = replace(message, tool_call_uids=None, tool_call_uid=None, absorbed_message_uids=(), data_use=())
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            write_guards(conn, session_id, turn_lease_holder=turn_lease_holder, ttl=turn_lease_ttl_seconds)
            return MessageId(store.insert_rows(conn, session_id, [message], keep_reasoning=True)[0].id)

    def append_batch(self, session_id: SessionId, messages: Sequence[NewMessage], *, turn_lease_holder: Optional[str] = None,
                     chunk_rows: Optional[int] = None, turn_lease_ttl_seconds: float = 300.0) -> BatchAppendResult:
        if not messages:
            return BatchAppendResult(outcomes=())
        stamped, chunks = list(messages), [messages]
        if chunk_rows is not None and len(messages) > chunk_rows:
            stamped = prestamped(messages)
            chunks = [stamped[start:start + chunk_rows] for start in range(0, len(stamped), chunk_rows)]
        outcomes: list[RowOutcome] = []
        try:
            for chunk in chunks:
                with translated(), self._store.connection() as conn:
                    outcomes.extend(self._append_chunk(conn, session_id, chunk, turn_lease_holder, turn_lease_ttl_seconds))
        except BaseException as exc:
            committed = [RowUids(o.message_uid, o.tool_call_uids, o.tool_call_uid) for o in outcomes]
            pending = [RowUids(m.message_uid, m.tool_call_uids, m.tool_call_uid) for m in stamped[len(outcomes):]]
            exc.batch_progress = BatchAppendProgress(outcomes=tuple(outcomes), uids=(*committed, *pending))  # type: ignore[attr-defined]
            raise
        return BatchAppendResult(outcomes=tuple(outcomes))

    @staticmethod
    def _append_chunk(conn: psycopg.Connection, session_id: str, messages: Sequence[NewMessage], holder: Optional[str],
                      ttl: float) -> list[RowOutcome]:
        """One batch transaction: the guards, every row resolved onto the row it names, then the fresh rows inserted in batch order."""
        lock_ids(conn, [session_id])
        write_guards(conn, session_id, turn_lease_holder=holder, ttl=ttl)
        needs_rows = any(m.repair_target is not None or m.restored_from_store for m in messages)
        existing = store.load_session(conn, session_id) if needs_rows else []
        resolved: list[Optional[RowOutcome]] = []
        fresh: list[NewMessage] = []
        rewritten = False
        for message in messages:
            target = repair_target(existing, message)
            if target is None and (restored := restored_row(existing, message)) is not None:
                resolved.append(row_outcome(restored, RowDisposition.REPAIRED))  # the writer's own durable row handed back
                continue
            if target is None:
                resolved.append(None)
                fresh.append(message)
                continue
            before = target.message
            resolved.append(resolve_target(target, message))
            if target.message is not before:
                store.write_row(conn, target)
                store.bump_revision(conn, session_id)
                rewritten = True
        if rewritten:
            store.sync_display(conn, session_id)
        inserted = iter(store.insert_rows(conn, session_id, fresh))
        return [outcome if outcome is not None else row_outcome(next(inserted), RowDisposition.APPENDED) for outcome in resolved]

    def _append_detached(self, session_id: SessionId, content: str, display_kind: str, metadata: Mapping[str, JsonValue],
                         clause: str, params: tuple, match: Callable[[NewMessage], bool]) -> MessageId:
        """A result that arrived between turns recorded once as a user row: a row ``match`` finds in the session or its compression
        ancestors, any visibility, is returned instead; a new insert refuses under a live turn lease or on a session closed by
        compression."""
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            for _sid, row in store.load(conn, compression_ancestors(conn, session_id), clause, params):
                if match(row.message):
                    return MessageId(row.id)
            message = NewMessage(role="user", content=content, timestamp=time.time(), display_kind=display_kind,
                                 display_metadata=dict(metadata))
            write_guards(conn, session_id, reject_live=("turn",))
            return MessageId(store.insert_rows(conn, session_id, [message], keep_reasoning=True)[0].id)

    def append_delegation_delivery(self, session_id: SessionId, delivery: DelegationDelivery) -> MessageId:
        delegation_id, notice = delivery.identity
        kind = "hidden" if delivery.metadata.get("presentation_suppressed") else "async_delegation_complete"

        def match(message: NewMessage) -> bool:
            meta = message.display_metadata or {}
            stored_notice = meta.get("delivery_notice")
            return (message.display_kind in _DELIVERY_KINDS and meta.get("delegation_id") == delegation_id
                    and ("" if stored_notice is None else stored_notice) == notice)

        return self._append_detached(session_id, delivery.content, kind, delivery.metadata,
                                     " AND display_kind = ANY(%s)", (list(_DELIVERY_KINDS),), match)

    def append_completion_note(self, session_id: SessionId, admission_id: str, content: str, display_kind: str,
                               metadata: Mapping[str, JsonValue]) -> MessageId:
        return self._append_detached(
            session_id, content, display_kind, {**metadata, "completion_admission": admission_id},
            " AND display_metadata LIKE %s", ("%completion_admission%",),
            lambda message: (message.display_metadata or {}).get("completion_admission") == admission_id)

    # ── replace and clear ──

    def replace_transcript(self, session_id: SessionId, messages: Sequence[NewMessage], mode: ReplaceMode, *,
                           reject_active_turn_lease: bool = False) -> ReplaceResult:
        with translated(), self._store.connection() as conn:
            kept, inserted = self.replace_in_transaction(conn, session_id, messages, mode, reject_active_turn_lease=reject_active_turn_lease)
        # A kept row is stamped with only its stored id and uid: its stamp has no snapshot.
        return ReplaceResult(rows=(*(replace(row_stamp(row), db_row_snapshot=None) for row in kept), *(row_stamp(row) for row in inserted)))

    @classmethod
    def replace_in_transaction(cls, conn: psycopg.Connection, session_id: str, messages: Sequence[NewMessage], mode: ReplaceMode, *,
                               reject_active_turn_lease: bool = False) -> tuple[list[StoredRow], list[StoredRow]]:
        """The replace write on the caller's transaction: ``(kept, inserted)`` rows."""
        lock_ids(conn, [session_id])
        write_guards(conn, session_id, reject_live=("compaction", "turn") if reject_active_turn_lease else (), insert=bool(messages))
        kept: list[StoredRow] = []
        if mode is ReplaceMode.DESTRUCTIVE:
            store.delete_session_rows(conn, session_id)
        elif mode is ReplaceMode.PRESERVE_EXISTING_ARCHIVE:
            store.delete_session_rows(conn, session_id, active_only=True)
        else:
            kept = cls._rewind_divergent(conn, session_id, messages)
        inserted = store.insert_rows(conn, session_id, messages[len(kept):])
        store.recount(conn, session_id)
        store.sync_display(conn, session_id)
        return kept, inserted

    @staticmethod
    def _rewind_divergent(conn: psycopg.Connection, session_id: str, messages: Sequence[NewMessage]) -> list[StoredRow]:
        """Keep the leading live rows the replacement repeats; the rest of the live rows are rewound. Returns the kept rows."""
        live = [row for row in store.load_session(conn, session_id) if row.visibility is RowVisibility.ACTIVE]
        kept: list[StoredRow] = []
        for row, message in zip(live, messages):
            m = row.message
            if row_identity(m.role, m.content, m.tool_call_id, m.tool_calls) != row_identity(
                    message.role, message.content, message.tool_call_id, message.tool_calls):
                break
            kept.append(row)
        dropped = live[len(kept):]
        for row in dropped:
            row.visibility = RowVisibility.REWOUND
        store.set_visibility(conn, dropped)
        return kept

    def clear_transcript(self, session_id: SessionId) -> None:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            store.delete_session_rows(conn, session_id)
            store.recount(conn, session_id)

    # ── in-place row edits ──

    def set_user_message_content(self, session_id: SessionId, message_id: MessageId, content: JsonValue,
                                 display_metadata: Optional[Mapping[str, JsonValue]] = None) -> bool:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            row = _active(store.load_row(conn, session_id, message_id), "user")
            if row is None:
                return False
            if display_metadata is None:
                row.message = replace(row.message, content=payload(replace(row.message, content=content)).content)
            else:
                merged = merge_patch(row.message.display_metadata or {}, display_metadata)
                stored = payload(replace(row.message, content=content, display_metadata=merged))
                row.message = replace(row.message, content=stored.content, display_metadata=stored.display_metadata, api_content=None)
            self._rewritten(conn, session_id, row)
            return True

    @staticmethod
    def _rewritten(conn: psycopg.Connection, session_id: str, row: StoredRow, *, refold: bool = True) -> None:
        """Persist an in-place rewrite of one row: its columns, the revision bump and the display re-fold."""
        store.write_row(conn, row)
        store.bump_revision(conn, session_id)
        if refold:
            store.sync_display(conn, session_id)

    def deactivate_message(self, session_id: SessionId, message_id: MessageId) -> bool:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            row = store.load_row(conn, session_id, message_id)
            if row is None:
                return False
            if row.visibility is RowVisibility.ACTIVE:
                self._deactivate(conn, session_id, [row])
            return True

    @staticmethod
    def _deactivate(conn: psycopg.Connection, session_id: str, targets: Sequence[StoredRow]) -> None:
        """Mark active rows rewound; the counters keep counting them."""
        for row in targets:
            row.visibility = RowVisibility.REWOUND
        store.set_visibility(conn, targets)
        store.sync_display(conn, session_id)

    def deactivate_messages_by_display_kind(self, session_id: SessionId, display_kind: str) -> int:
        if not display_kind:
            return 0
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            matched = [row for _sid, row in store.load(conn, [session_id], " AND active = 1 AND display_kind = %s", (display_kind,))]
            if matched:
                self._deactivate(conn, session_id, matched)
            return len(matched)

    def set_latest_matching_message_display_kind(self, session_id: SessionId, *, role: str, content: str, display_kind: str,
                                                 display_metadata: Optional[Mapping[str, JsonValue]] = None) -> bool:
        if not session_id or not content or not display_kind:
            return False
        stored = encode_content(payload(NewMessage(role=role, content=content)).content)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            found = rows(conn, "SELECT * FROM messages WHERE session_id = %s AND active = 1 AND role = %s AND content = %s "
                               "ORDER BY id DESC LIMIT 1", (session_id, role, stored))
            if not found:
                return False
            row = from_columns(found[0])
            metadata = copy.deepcopy(dict(display_metadata)) if display_metadata else None
            row.message = replace(row.message, display_kind=display_kind, display_metadata=metadata)
            self._rewritten(conn, session_id, row)
            return True

    def set_latest_user_api_content(self, session_id: SessionId, content: JsonValue, api_content: str) -> bool:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            found = rows(conn, "SELECT * FROM messages WHERE session_id = %s AND active = 1 AND role = 'user' "
                               "ORDER BY id DESC LIMIT 1", (session_id,))
            return bool(found) and self._stamp_api_content(conn, session_id, from_columns(found[0]), content, api_content)

    def set_message_api_content(self, session_id: SessionId, message_id: MessageId, content: JsonValue, api_content: str) -> bool:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            row = _active(store.load_row(conn, session_id, message_id), "user")
            return row is not None and self._stamp_api_content(conn, session_id, row, content, api_content)

    def _stamp_api_content(self, conn: psycopg.Connection, session_id: str, row: StoredRow, content: JsonValue, api_content: str) -> bool:
        """Stamp the sidecar when the row still holds ``content`` as the store compares it (both sides encoded)."""
        if row.message.content != payload(NewMessage(role="user", content=content)).content:
            return False
        row.message = replace(row.message, api_content=api_content)
        self._rewritten(conn, session_id, row, refold=False)
        return True

    def purge_stale_tool_call_markers(self, *, dry_run: bool = False, backup: bool = True) -> MarkerPurgeReport:
        with translated(), self._store.connection() as conn:
            owned = self._marker_rows(conn)
            if not dry_run and owned:
                # Lock the owning sessions, then read again: the rows a concurrent writer changed before the lock are seen as
                # they are now, and only the ``content`` cell is written, so no other column of a row is overwritten.
                lock_ids(conn, [sid for sid, _row in owned])
                owned = self._marker_rows(conn)
                for sid, row in owned:
                    conn.execute("UPDATE messages SET content = '' WHERE id = %s", (row.id,))
                    store.bump_revision(conn, sid)
                for sid in dict.fromkeys(sid for sid, _row in owned):
                    store.sync_display(conn, sid)
        # No physical snapshot facility on this backend: ``backup_path`` is None whatever ``backup`` says.
        return MarkerPurgeReport(dry_run=dry_run, rows_affected=len(owned), row_ids=tuple(MessageId(r.id) for _sid, r in owned),
                                 backup_path=None)

    @staticmethod
    def _marker_rows(conn: psycopg.Connection) -> list[tuple[str, StoredRow]]:
        """The tool-calling assistant rows whose whole content is a bare marker, with their sessions, in id order."""
        found = rows(conn, "SELECT * FROM messages WHERE role = 'assistant' AND tool_calls IS NOT NULL AND content IS NOT NULL ORDER BY id")
        owned = [(cells["session_id"], from_columns(cells)) for cells in found]
        return [(sid, row) for sid, row in owned if row.message.tool_calls and isinstance(row.message.content, str)
                and turns.STALE_TOOL_CALL_MARKER_RE.fullmatch(row.message.content.strip())]

    # ── reactions ──

    def set_reaction(self, session_id: SessionId, message_id: MessageId, emoji: Optional[str], *, author: str) -> Optional[tuple[Reaction, ...]]:
        if not session_id:
            return None
        with translated(), self._store.connection() as conn:
            lineage = resume_lineage(conn, session_id)
            lock_ids(conn, lineage)
            owned = [(sid, row) for sid, row in store.load(conn, lineage, " AND id = %s", (int(message_id),))]
            if not owned or owned[0][1].visibility is RowVisibility.REWOUND:
                return None
            owner, row = owned[0]
            previous = next((r for r in row.reactions if r.get("author") == author), None)
            kept = [r for r in row.reactions if r.get("author") != author]
            if emoji and (previous is None or previous.get("emoji") != emoji):
                kept.append({"emoji": emoji, "author": author, "at": time.time()})
            row.reactions = kept
            # A display_metadata rewrite moves the owning segment's transcript revision.
            self._rewritten(conn, owner, row, refold=False)
        return tuple(Reaction(emoji=str(r.get("emoji") or ""), author=str(r.get("author") or ""), at=float(r.get("at") or 0.0),
                              seen=bool(r.get("seen"))) for r in kept)

    def take_unseen_reactions(self, session_id: SessionId, *, author: str = "user") -> tuple[UnseenReaction, ...]:
        if not session_id:
            return ()
        taken: list[UnseenReaction] = []
        with translated(), self._store.connection() as conn:
            lineage = resume_lineage(conn, session_id)
            lock_ids(conn, lineage)
            for sid, row in store.load(conn, lineage, " AND display_metadata LIKE %s", ("%reactions%",)):
                if row.visibility is RowVisibility.REWOUND or not row.reactions:
                    continue
                marked: list[dict[str, Any]] = []
                for reaction in row.reactions:
                    if reaction.get("author") == author and not reaction.get("seen"):
                        content = row.message.content
                        taken.append(UnseenReaction(row_id=MessageId(row.id), role=row.message.role, emoji=str(reaction.get("emoji") or ""),
                                                    text=content if isinstance(content, str) else ""))
                        reaction = {**reaction, "seen": True}
                    marked.append(reaction)
                if marked != row.reactions:
                    row.reactions = marked
                    self._rewritten(conn, sid, row, refold=False)
        return tuple(taken)

    # ── the compression-failure cooldown ──

    def record_compression_cooldown(self, session_id: SessionId, until: float, error: Optional[str] = None) -> None:
        if not session_id:
            return
        with translated(), self._store.connection() as conn:
            conn.execute(
                "UPDATE sessions SET compression_failure_cooldown_until = CASE WHEN compression_failure_cooldown_until IS NOT NULL "
                "AND compression_failure_cooldown_until > %s THEN compression_failure_cooldown_until ELSE %s END, "
                "compression_failure_error = %s WHERE id = %s", (until, until, error, session_id))

    def clear_compression_cooldown(self, session_id: SessionId) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("UPDATE sessions SET compression_failure_cooldown_until = NULL, compression_failure_error = NULL WHERE id = %s",
                         (session_id,))

    def restore_compression_cooldown(self, session_id: SessionId, snapshot: CooldownSnapshot) -> None:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            present = conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,)).fetchone() is not None
            if not snapshot.present:
                if present:
                    raise CooldownRestoreRefused(session_id, "cannot restore absent compression cooldown row: session now exists")
                return
            if present:
                conn.execute("UPDATE sessions SET compression_failure_cooldown_until = %s, compression_failure_error = %s WHERE id = %s",
                             (snapshot.until, snapshot.error, session_id))

