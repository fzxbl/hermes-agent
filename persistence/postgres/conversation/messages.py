"""``MessageRepository`` on Postgres: the ``messages`` rows of the bound profile's schema.

The verbs are split by topic across ``messages_writes`` (appends, replace, row edits, reactions, the cooldown), ``messages_reads``
(replay and stored-row reads, probes), ``messages_stored`` (one read generation, the display index, the poller's cursor state),
``messages_turns`` (the user-turn rewind) and ``messages_compact`` (the compaction commit and the prune rewrite); the repository
class here forwards each verb to the collaborator that owns it.

Every verb runs in one transaction on a pooled connection with ``search_path`` pinned to the profile schema, inside ``translated``,
under the session's advisory lock when it writes. The sqlite store's triggers are not ported: the writes in ``_message_rows`` keep
``message_uid``, ``display_order``, ``display_identity``, ``transcript_revision`` and the session counters themselves, in the
write's own transaction. ``read_snapshot`` and ``terminal_tool_call_payloads`` have no awaitable form (``persistence.core.aio``).
"""

from __future__ import annotations

from typing import Any

from .._backend import PostgresStore, register_repository
from .messages_compact import MessageCompaction
from .messages_reads import MessageReads
from .messages_stored import StoredReads
from .messages_turns import MessageTurns
from .messages_writes import MessageWrites

__all__ = ["PostgresMessageRepository"]

# Each verb the repository forwards, by the collaborator that owns it.
_OWNERS: dict[str, tuple[str, ...]] = {
    "_writes": (
        "append", "append_batch", "append_delegation_delivery", "append_completion_note", "replace_transcript", "clear_transcript",
        "set_user_message_content", "deactivate_message", "deactivate_messages_by_display_kind",
        "set_latest_matching_message_display_kind", "set_latest_user_api_content", "set_message_api_content",
        "purge_stale_tool_call_markers", "set_reaction", "take_unseen_reactions", "record_compression_cooldown",
        "clear_compression_cooldown", "restore_compression_cooldown"),
    "_reads": (
        "read_transcript", "active_message_ids", "active_watermark", "count_all", "display_count", "conversation_revision",
        "read_conversation", "read_resume_conversations", "assert_resume_safe", "read_around", "read_anchored_view",
        "find_pr_url_hits", "latest_todo_result", "read_session_timeline", "read_prompt_page", "latest_conversation_role",
        "latest_dialogue_message", "message_storage_state", "latest_row_id", "message_role", "resolve_active_row_id",
        "has_platform_message_id", "has_gateway_input_owner", "latest_conversation_boundary", "read_compression_cooldown",
        "read_compression_cooldown_snapshot", "terminal_tool_call_payloads", "blocked_tool_result_payloads", "has_any_message",
        "spillover_reference_rows"),
    "_stored": (
        "read_snapshot", "display_index_complete", "ensure_display_index", "display_generations", "transcript_segment_page",
        "transcript_handoff_rows", "transcript_handoffs_shown_before", "transcript_tool_calls_before", "transcript_cursor_state"),
    "_turns": ("plan_user_turn_rewind", "rewind_user_turn", "retain_refused_turn_for_display"),
    "_compaction": ("compact", "rewritten_held_row_ids", "rewrite_pruned_rows"),
}


def _forward(owner: str, name: str) -> Any:
    def verb(self: PostgresMessageRepository, *args: Any, **kwargs: Any) -> Any:
        return getattr(getattr(self, owner), name)(*args, **kwargs)
    verb.__name__ = name
    return verb


class PostgresMessageRepository:
    """Transcript rows of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._writes = MessageWrites(store)
        self._reads = MessageReads(store)
        self._stored = StoredReads(store)
        self._turns = MessageTurns(store, self)
        self._compaction = MessageCompaction(store)


# The pinned rewind write is a seam of the repository itself: ``rewind_user_turn`` calls it through ``self``.
PostgresMessageRepository._rewind_to = _forward("_turns", "rewind_to")

for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresMessageRepository, _name, _forward(_owner, _name))

register_repository("messages", PostgresMessageRepository)
