"""How one ``append_batch`` row resolves onto the stored row it names: repair in place, adopt the durable version, or insert fresh."""

from __future__ import annotations

import copy
from dataclasses import replace
from typing import Mapping, Optional, Sequence

from persistence import RowVisibility
from persistence.conversation.messages import NewMessage, RowDisposition, RowOutcome
from persistence.core.identity import JsonValue
from session_rules import turns

from ._message_codec import (
    IDENTITY_FIELDS, METADATA_FIELDS, OWNED_FIELDS, StoredRow, decoded_row, payload, row_outcome, row_snapshot,
    stamp_tool_call_uids, stored_content,
)
from ._message_display import loaded_view

__all__ = ["merge_patch", "prestamped", "repair_target", "resolve_target", "restored_row"]

_LIVE_MISSING_METADATA = ("display_kind", "display_metadata")
# What a restore may leave off a copy of a stored row: the row's value stands in for a falsy one.
_RESTORE_MAY_OMIT = ("token_count", "compressed_summary", "tool_call_uids", "absorbed_message_uids")
# The columns a restored copy must replay exactly: the owned payload, its uid maps and the replay sidecars.
_REPLAY_FIELDS = (*OWNED_FIELDS, "tool_call_uids", "absorbed_message_uids", "api_content", "codex_reasoning_items")


def resolve_target(target: StoredRow, message: NewMessage) -> RowOutcome:
    """One batch row resolved onto the stored row it names."""
    message = copy.deepcopy(message)
    if message.db_row_snapshot is not None:
        if row_snapshot(target.message) != message.db_row_snapshot:
            # Another writer changed the payload after the caller's flush: adopt its durable version, write nothing.
            return row_outcome(target, RowDisposition.ADOPTED, decoded_row(target.message))
        # Still what the caller committed: the caller's owned payload wins; the stored timestamp, other writers' metadata and the
        # identity columns the caller does not carry stay.
        kept = {name: getattr(target.message, name) for name in METADATA_FIELDS}
        kept.update({name: getattr(message, name) or getattr(target.message, name) for name in IDENTITY_FIELDS})
        # The typed-ask stamp names the content it was taken from: new content the caller sends without it removes it.
        stamped = kept["display_metadata"] or {}
        if (stamped.get(turns.TYPED_ASK) is not None and payload(message).content != target.message.content
                and (message.display_metadata or {}).get(turns.TYPED_ASK) is None):
            kept["display_metadata"] = {k: v for k, v in stamped.items() if k != turns.TYPED_ASK} or None
        target.message = replace(payload(message, keep_reasoning=message.role == "assistant"), role=target.message.role,
                                 timestamp=target.message.timestamp, **kept)
        lent: dict[str, JsonValue] = {name: getattr(target.message, name) for name in _LIVE_MISSING_METADATA
                                      if getattr(message, name) is None and getattr(target.message, name) is not None}
        return row_outcome(target, RowDisposition.REPAIRED, {**lent, "_metadata_only": True} if lent else None)
    if message.role == "assistant" and turns.is_content_blank(target.message.content):
        # The provider streamed nothing before the first flush: fill the blank row's content in place, counters untouched.
        target.message = replace(target.message, content=message.content)
        return row_outcome(target, RowDisposition.REPAIRED)
    if message.role == "assistant":
        # A concurrent winner already holds content the model saw: adopt its content only, never overwrite.
        return row_outcome(target, RowDisposition.ADOPTED, {"content": target.message.content, "_content_only": True})
    return row_outcome(target, RowDisposition.REPAIRED)


def merge_patch(target: Mapping[str, JsonValue], patch: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
    """``patch`` merged into ``target`` as a JSON merge patch (RFC 7396): its keys win, a ``None`` value removes the key, nested
    objects merge."""
    merged = dict(target)
    for key, value in patch.items():
        if value is None:
            merged.pop(key, None)
        elif isinstance(value, Mapping):
            merged[key] = merge_patch(merged[key] if isinstance(merged.get(key), Mapping) else {}, value)
        else:
            merged[key] = value
    return merged


def repair_target(rows: Sequence[StoredRow], message: NewMessage) -> Optional[StoredRow]:
    """The same-role row ``message.repair_target`` names: itself while active, else the one active clone a compaction made of it,
    else the addressed row; ``None`` inserts fresh."""
    if message.repair_target is None:
        return None
    original = next((row for row in rows if row.id == int(message.repair_target)), None)
    if original is None or original.message.role != message.role:
        return None
    if original.visibility is RowVisibility.ACTIVE:
        return original
    clones = [r for r in rows if r.visibility is RowVisibility.ACTIVE and r.id != original.id and r.message == original.message]
    return clones[0] if len(clones) == 1 else original


def _same_as_stored(message: NewMessage, stored: NewMessage) -> bool:
    """``message`` stored now would replay exactly as ``stored``: the stored content seen as a load returns it, and the stored
    values standing in for what a restore may leave off."""
    candidate = payload(message, keep_reasoning=message.role == "assistant")
    standing_in = {name: getattr(stored, name) for name in _RESTORE_MAY_OMIT if not getattr(message, name)}
    if candidate.content == stored_content(loaded_view(stored.role, stored.content)):
        standing_in["content"] = stored.content
    candidate = replace(candidate, **standing_in)
    return all(getattr(candidate, name) == getattr(stored, name) for name in _REPLAY_FIELDS)


def restored_row(rows: Sequence[StoredRow], message: NewMessage) -> Optional[StoredRow]:
    """The active row a restored batch row is a copy of: a ``restored_from_store`` row without a row address or version whose uid
    names an active row it replays exactly like; the newest active row of its role with that uid stands for it."""
    if not message.restored_from_store or message.repair_target is not None or message.db_row_snapshot is not None or not message.message_uid:
        return None
    active = [row for row in rows if row.visibility is RowVisibility.ACTIVE and row.message.message_uid == message.message_uid]
    if not any(_same_as_stored(message, row.message) for row in active):
        return None
    same_role = [row for row in active if row.message.role == message.role]
    return same_role[-1] if same_role else None


def prestamped(messages: Sequence[NewMessage]) -> list[NewMessage]:
    """Tool-call uids stamped over the whole batch before it is chunked, so a result pairs with its call across a chunk boundary."""
    index: dict[str, str] = {}
    return [stamp_tool_call_uids(message, index) for message in messages]
