"""The carrier-aware user-turn rewind of the Postgres message repository: the plan (every read and check) and the one write that
pins it."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Mapping, Optional, Sequence

import psycopg

from persistence import RewindRefused, RowVisibility
from persistence.conversation.messages import (
    CONTENT_REFUSED_DISPLAY_KIND, CONTENT_REFUSED_METADATA_KEY, DB_PERSISTED_MARKER_KEY, ConversationRequest, NewMessage,
    RewindPlan, RewindTargetUnavailable, UserTurnRewind,
)
from persistence.core.identity import MessageId, SessionId
from hermes_cli.timefmt import coerce_epoch
from session_rules import turns

from .._backend import PostgresStore
from .._errors import translated
from . import _message_rows as store
from ._common import lock_ids
from ._message_codec import StoredRow
from ._message_display import loaded_view
from ._message_guards import drop_stale, refuse_compression_closed, refuse_live_leases

__all__ = ["MessageTurns"]


def _scaffold_message(scaffold: Mapping[str, Any]) -> NewMessage:
    """The handoff scaffold dict as the row the rewind inserts as the new head."""
    metadata = scaffold.get("display_metadata")
    stamp = coerce_epoch(scaffold.get("timestamp"), field="message timestamp")
    return NewMessage(
        role=str(scaffold.get("role") or "unknown"), content=scaffold.get("content"), timestamp=None if stamp is None else float(stamp),
        display_kind=scaffold.get("display_kind"), display_metadata=dict(metadata) if isinstance(metadata, dict) else None,
        compressed_summary=bool(scaffold.get("_compressed_summary")), message_uid=scaffold.get("message_uid") or None)


def _split_target(row: StoredRow, expected_content: Any, preserve_handoff: bool) -> Optional[NewMessage]:
    """Check an active rewind target and return the scaffold row to keep, if any."""
    if row.visibility is not RowVisibility.ACTIVE:
        raise RewindTargetUnavailable("rewind target is not active")
    m = row.message
    handoff, live = turns.split_user_originated_turn(
        {"role": m.role, "content": m.content, "display_kind": m.display_kind, "display_metadata": m.display_metadata,
         "_compressed_summary": m.compressed_summary})
    if live is None:
        raise RewindTargetUnavailable("rewind target is not a user-originated turn")
    if expected_content is not None and loaded_view("user", live.get("content")) != expected_content:
        raise RewindRefused(SessionId(""), "target_changed")
    if preserve_handoff and handoff is None:
        raise RewindTargetUnavailable("preserve_compaction_handoff requires an active composite carrier")
    return _scaffold_message(handoff) if preserve_handoff and handoff is not None else None


class MessageTurns:
    """``plan_user_turn_rewind``, ``rewind_user_turn`` and ``retain_refused_turn_for_display``."""

    def __init__(self, store_: PostgresStore, repository: Any) -> None:
        self._store = store_
        # The repository, not its collaborators: the plan reads through its public verbs and the pinned write goes through its
        # ``_rewind_to`` seam, so a caller that wraps either on the repository sees every rewind.
        self._repo = repository

    def _durable(self, session_id: SessionId, *, repair: bool) -> list[dict[str, Any]]:
        read = self._repo.read_conversation(session_id, ConversationRequest(include_row_ids=True, repair_alternation=repair))
        return [message.as_openai_message() for message in read]

    def plan_user_turn_rewind(self, session_id: SessionId, user_ordinal: int, *, warm_history: Optional[Sequence[Mapping[str, Any]]] = None,
                              require_retryable: bool = False, require_composite: bool = False) -> RewindPlan:
        expected_active_ids = self._repo.active_message_ids(session_id)
        stored = self._durable(session_id, repair=False)
        # Turns are addressed on the repaired projection live replay uses: a stored user;user pair is one turn there.
        durable = self._durable(session_id, repair=True)
        durable_user = turns.user_indices(durable)
        if user_ordinal < 0:
            user_ordinal = max(len(durable_user) + user_ordinal, 0)
        if user_ordinal >= len(durable_user):
            raise RewindTargetUnavailable("target user message is no longer in session history")
        target = durable[durable_user[user_ordinal]]
        durable_prefix, live_view = turns.history_before_user_originated_turn(durable, durable_user[user_ordinal])
        scaffold, _live = turns.split_user_originated_turn(target)
        if require_composite and scaffold is None:
            raise RewindTargetUnavailable("target user message is not a compaction carrier")
        prefix = durable_prefix
        if warm_history is not None:
            warm = [dict(m) for m in warm_history if not turns.is_ephemeral_scaffolding(m)]
            warm_user = turns.user_indices(warm)
            if len(warm_user) != len(durable_user):
                raise RewindRefused(session_id, "history_changed")
            prefix, warm_live_view = turns.history_before_user_originated_turn(warm, warm_user[user_ordinal])
            if turns.comparison_content(live_view) != turns.comparison_content(warm_live_view):
                raise RewindRefused(session_id, "history_changed")
        live_text = str(turns.retryable_user_text(live_view.get("content"))) if require_retryable else None
        target_row_id = target.get("_row_id")
        if not isinstance(target_row_id, int):
            raise RewindRefused(session_id, "target_unidentified")
        # The write pins the stored row, which for a merged turn holds only the first ask.
        stored_view = next((turns.user_originated_turn_view(m) for m in stored if m.get("_row_id") == target_row_id), None)
        if stored_view is None:
            raise RewindRefused(session_id, "history_changed")
        return RewindPlan(target_row_id=MessageId(target_row_id), expected_active_ids=expected_active_ids,
                          expected_target_content=stored_view.get("content"), scaffold=scaffold, prefix=tuple(prefix),
                          durable_prefix=tuple(durable_prefix), live_view=live_view, live_text=live_text, durable_user=tuple(durable_user),
                          user_ordinal=user_ordinal)

    @staticmethod
    def _rewind_rows(conn: psycopg.Connection, session_id: str, target_row_id: int, expected_active_ids: tuple[MessageId, ...], *,
                     expected_content: Any = None, preserve_handoff: bool = False) -> tuple[int, Optional[StoredRow], StoredRow]:
        """The pinned rewind write: guards, the active-id pin, the target checks, then every active row from the target on rewound,
        the scaffold inserted, the counters recounted. The target's content is pinned only when ``expected_content`` is given, and
        checked as a user-originated turn only then or with ``preserve_handoff``."""
        lock_ids(conn, [session_id])
        stale = refuse_live_leases(conn, session_id, ("compaction", "turn"))
        refuse_compression_closed(conn, session_id)
        session_rows = store.load_session(conn, session_id)
        active = [row for row in session_rows if row.visibility is RowVisibility.ACTIVE]
        if tuple(MessageId(row.id) for row in active) != expected_active_ids:
            raise RewindRefused(session_id, "history_changed", "active transcript changed before the rewind could be persisted")
        target = next((row for row in session_rows if row.id == target_row_id), None)
        if target is None:
            raise RewindTargetUnavailable(f"message {target_row_id} not found in session {session_id}")
        if target.message.role != "user":
            raise RewindTargetUnavailable(f"rewind target must be a 'user' message (got role={target.message.role!r}, id={target_row_id})")
        replacement = None
        if preserve_handoff or expected_content is not None:
            try:
                replacement = _split_target(target, expected_content, preserve_handoff)
            except RewindRefused:
                raise RewindRefused(SessionId(session_id), "target_changed") from None
        drop_stale(conn, stale)  # stale leases are reclaimed only once every refusal has passed
        rewound = [row for row in active if row.id >= target.id]
        for row in rewound:
            row.visibility = RowVisibility.REWOUND
        store.set_visibility(conn, rewound)
        scaffold = store.insert_rows(conn, session_id, [replacement])[0] if replacement is not None else None
        conn.execute("UPDATE sessions SET rewind_count = rewind_count + 1 WHERE id = %s", (session_id,))
        store.recount(conn, session_id)
        store.sync_display(conn, session_id)
        return len(rewound), scaffold, target

    def rewind_to(self, session_id: SessionId, plan: RewindPlan) -> tuple[int, Optional[StoredRow]]:
        """The pinned rewind write of a plan: the rows rewound and the scaffold row installed in the target's place."""
        with translated(), self._store.connection() as conn:
            rewound, scaffold, _target = self._rewind_rows(conn, session_id, int(plan.target_row_id), plan.expected_active_ids,
                                                           expected_content=plan.expected_target_content,
                                                           preserve_handoff=plan.scaffold is not None)
        return rewound, scaffold

    def retain_refused_turn_for_display(self, session_id: SessionId, *, notice: str, boundary_row_id: Optional[MessageId] = None) -> bool:
        with translated(), self._store.connection() as conn:
            boundary = store.load_row(conn, session_id, boundary_row_id) if isinstance(boundary_row_id, int) and boundary_row_id > 0 else None
            expected = tuple(MessageId(i) for i in self._active_ids(conn, session_id))
        if boundary is not None and boundary.message.role == "user" and boundary.visibility is RowVisibility.ACTIVE:
            m = boundary.message
            handoff, _live = turns.split_user_originated_turn({"role": "user", "content": m.content, "display_metadata": m.display_metadata})
            target_row_id, preserve_handoff, expected_active_ids = boundary.id, handoff is not None, expected
        else:
            try:
                plan = self._repo.plan_user_turn_rewind(session_id, -1)
            except RewindTargetUnavailable:
                return False
            target_row_id, preserve_handoff, expected_active_ids = int(plan.target_row_id), plan.scaffold is not None, plan.expected_active_ids
        with translated(), self._store.connection() as conn:
            _rewound, _scaffold, target = self._rewind_rows(conn, session_id, target_row_id, expected_active_ids,
                                                            preserve_handoff=preserve_handoff)
            # The rewound target is shown again as compacted history; the model never reads it.
            metadata = dict(target.message.display_metadata or {})
            metadata[CONTENT_REFUSED_METADATA_KEY] = {"notice": notice}
            target.message = replace(target.message, display_kind=CONTENT_REFUSED_DISPLAY_KIND, display_metadata=metadata)
            target.visibility = RowVisibility.COMPACTION_ARCHIVED
            store.write_row(conn, target)
            store.bump_revision(conn, session_id)
            store.sync_display(conn, session_id)
        return True

    @staticmethod
    def _active_ids(conn: psycopg.Connection, session_id: str) -> list[int]:
        return [row[0] for row in conn.execute("SELECT id FROM messages WHERE session_id = %s AND active = 1 ORDER BY id", (session_id,))]

    def rewind_user_turn(self, session_id: SessionId, user_ordinal: int, *, warm_history: Optional[Sequence[Mapping[str, Any]]] = None,
                         require_retryable: bool = False, require_composite: bool = False, adopt_row_ids: bool = False) -> UserTurnRewind:
        plan = self.plan_user_turn_rewind(session_id, user_ordinal, warm_history=warm_history,
                                          require_retryable=require_retryable, require_composite=require_composite)
        rewound, scaffold = self._repo._rewind_to(session_id, plan)
        durable_prefix = [dict(m) for m in plan.durable_prefix]
        prefix = durable_prefix if warm_history is None else [dict(m) for m in plan.prefix]
        if plan.scaffold is not None:
            if scaffold is None or not durable_prefix:
                raise RewindRefused(session_id, "handoff_lost")
            # The installed scaffold is the replacement row: it carries that row's identity.
            durable_prefix[-1].update({"_row_id": scaffold.id, DB_PERSISTED_MARKER_KEY: True, "message_uid": scaffold.message.message_uid})
            prefix[-1] = durable_prefix[-1]
        if adopt_row_ids and warm_history is not None and len(prefix) == len(durable_prefix) and all(
            warm.get("role") == durable.get("role") and bool(warm.get("display_kind")) == bool(durable.get("display_kind"))
            and turns.comparison_content(warm) == turns.comparison_content(durable)
            for warm, durable in zip(prefix, durable_prefix)
        ):
            # Clients address follow-ups by durable row: the richer warm content stays, the identities are adopted.
            for warm, durable in zip(prefix, durable_prefix):
                if isinstance(row_id := durable.get("_row_id"), int):
                    warm["_row_id"] = row_id
                if isinstance(uid := durable.get("message_uid"), str) and uid:
                    warm["message_uid"] = uid
        live_view = dict(plan.live_view)
        return UserTurnRewind(prefix=tuple(prefix), live_view=live_view,
                              live_text=plan.live_text if plan.live_text is not None else str(turns.flatten_message_text(live_view.get("content"))),
                              rewound_count=rewound, turns_undone=len(plan.durable_user) - plan.user_ordinal)
