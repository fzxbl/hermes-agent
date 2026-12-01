"""Display and replay projections of stored message rows: the display identity and slots, the generation dedupe and the replay
dicts. Pure functions over ``StoredRow`` lists in id order; the store's display columns hold what ``reconcile`` computes here."""

from __future__ import annotations

import copy
import hashlib
import json
from typing import Any, Optional, Sequence

from persistence import RowVisibility
from persistence.conversation.messages import DB_PERSISTED_MARKER_KEY
from session_rules import turns

from ._message_codec import SIDECARS, StoredRow, identity_keys, replayed_sidecar, row_snapshot

__all__ = [
    "conversation_dicts",
    "dedupe_display",
    "display_identity",
    "display_key",
    "display_slots",
    "fold_summary_carrier",
    "placed",
    "reconcile",
]

_MODEL_ONLY = turns.MODEL_ONLY_DISPLAY_METADATA_KEY


def _hashable(value: Any) -> Any:
    """A column value as stored for identity: scalars as they are, structured values by their serialized text."""
    return value if isinstance(value, (str, int, float, bytes, type(None))) else json.dumps(value)


def display_key(row: StoredRow) -> tuple[Any, ...]:
    """A row's display identity: a tool-calling assistant row by its call ids, a user carrier by its live view, every other row by
    role, content, timestamp and tool columns."""
    m = row.message
    call_ids = tuple(turns.coalesce_tool_call_id(call) for call in m.tool_calls)
    if m.role == "assistant" and call_ids and all(call_ids):
        return ("assistant", None, m.timestamp, m.tool_call_id, call_ids, m.tool_name)
    content: Any = m.content
    if m.role == "user":
        handoff, live = turns.split_user_originated_turn(
            {"role": "user", "content": m.content, "display_kind": m.display_kind, "display_metadata": m.display_metadata})
        if handoff is not None and live is not None:
            content = live.get("content")
    return (m.role, _hashable(content), m.timestamp, m.tool_call_id, _hashable(list(m.tool_calls)) if m.tool_calls else None, m.tool_name)


def display_identity(key: tuple[Any, ...]) -> bytes:
    """The fixed-width durable form of a display key, as the ``display_identity`` column holds it."""
    return hashlib.sha256(repr(key).encode("utf-8", "surrogatepass")).digest()


def fold_summary_carrier(row: StoredRow, key: Any, first_by_uid: dict[str, Any]) -> Any:
    """A compaction carrier keeps its message's uid but not its content, so it shows as the first row with that uid."""
    uid = row.message.message_uid
    if not uid:
        return key
    if row.message.compressed_summary:
        return first_by_uid.get(uid, key)
    first_by_uid.setdefault(uid, key)
    return key


def model_only(row: StoredRow) -> bool:
    return bool((row.message.display_metadata or {}).get(_MODEL_ONLY))


def _rank(row: StoredRow) -> tuple[bool, int]:
    return (row.visibility is RowVisibility.ACTIVE, row.id)


def placed(pairs: Sequence[tuple[str, StoredRow]]) -> list[tuple[int, str, StoredRow]]:
    """``(slot, sid, row)`` for each row a display read can show, in input order; the slot is the row's identity's first row id in
    its session, or the slot the store's display order kept for it."""
    slots: dict[tuple[str, tuple[Any, ...]], int] = {}
    first_by_uid: dict[str, dict[str, tuple[Any, ...]]] = {}
    out = []
    for sid, row in pairs:
        if row.visibility is RowVisibility.REWOUND or model_only(row):
            continue
        key = fold_summary_carrier(row, display_key(row), first_by_uid.setdefault(sid, {}))
        out.append((slots.setdefault((sid, key), row.display_slot if row.display_slot is not None else row.id), sid, row))
    return out


def _later_tool_copies(rows: Sequence[tuple[int, str, StoredRow]]) -> set[int]:
    """Ids of the tool rows a display read skips so a compacted tool result paints once: a copy in a later slot than its archived
    original (a compaction-archived tool row of the same session, uid and timestamp)."""
    def owner(sid: str, row: StoredRow) -> Optional[tuple[str, str, float]]:
        m = row.message
        return (sid, m.message_uid, m.timestamp) if m.role == "tool" and m.message_uid and m.timestamp is not None else None

    first: dict[tuple[str, str, float], int] = {}
    for slot, sid, row in rows:
        if (key := owner(sid, row)) and row.visibility is RowVisibility.COMPACTION_ARCHIVED:
            first[key] = min(first.get(key, slot), slot)
    return {row.id for slot, sid, row in rows if (key := owner(sid, row)) and first.get(key, slot) < slot}


def display_slots(pairs: Sequence[tuple[str, StoredRow]]) -> list[tuple[int, tuple[str, StoredRow]]]:
    """One session's display set as the display index serves it: each logical message once in its slot, the live row preferred, then
    the newest; ``(slot, pair)`` in slot order. A later copy of a compacted tool result is not shown."""
    chosen: dict[int, tuple[str, StoredRow]] = {}
    rows = placed(pairs)
    later = _later_tool_copies(rows)
    for slot, sid, row in rows:
        if row.id in later:
            continue
        current = chosen.get(slot)
        if current is None or _rank(row) > _rank(current[1]):
            chosen[slot] = (sid, row)
    return [(slot, chosen[slot]) for slot in sorted(chosen)]


def dedupe_display(pairs: Sequence[tuple[str, StoredRow]], *, drop_removed: bool = True,
                   first_ids: Optional[dict[int, int]] = None) -> list[tuple[str, StoredRow]]:
    """Generations collapsed by display identity: rows in id order in, each logical message once out (live row preferred, then
    newest, ordered by its first row). With ``drop_removed`` the input holds every visibility, a message whose newest copy was
    removed by a rewind or a replacement is left out and a later copy of a compacted tool result is not shown. ``first_ids`` gets
    each kept row's id -> its message's first durable row id, a removed copy's included."""
    seen: dict[tuple[Any, ...], tuple[str, StoredRow]] = {}
    first_id: dict[tuple[Any, ...], int] = {}
    first_by_uid: dict[str, tuple[Any, ...]] = {}
    removed: dict[Any, bool] = {}
    removed_first: dict[Any, int] = {}
    identities: dict[tuple[Any, ...], tuple[Any, ...]] = {}
    later = _later_tool_copies(placed(pairs)) if drop_removed else set()
    for sid, row in pairs:
        gone = row.visibility is RowVisibility.REWOUND
        m = row.message
        copies = (("key", display_key(row)), *(("uid", uid) for uid in (m.message_uid, *m.absorbed_message_uids) if uid))
        if drop_removed:
            removed.update(dict.fromkeys(copies, gone))
            if gone:
                for copy_key in copies:
                    removed_first.setdefault(copy_key, row.id)
                continue
        if model_only(row) or row.id in later:
            continue
        key = fold_summary_carrier(row, display_key(row), first_by_uid)
        current = seen.get(key)
        if current is None or _rank(row) > _rank(current[1]):
            seen[key] = (sid, row)
            identities[key] = copies
        first_id[key] = min(first_id.get(key, row.id), row.id)
    keys = [key for key in sorted(seen, key=first_id.__getitem__) if not (drop_removed and any(removed[c] for c in identities[key]))]
    if first_ids is not None:
        first_ids.update((seen[key][1].id, min([first_id[key], *(removed_first[c] for c in identities[key] if c in removed_first)]))
                         for key in keys)
    return [seen[key] for key in keys]


def reconcile(rows: Sequence[StoredRow]) -> list[StoredRow]:
    """Recompute the display identity and order of one session's rows (id order, every visibility) and return the rows that
    changed. A row already holding its identity keeps its stored slot (an in-place prune changes a row's content, not its place);
    otherwise the slot is the identity's first row. A model-only row is its own slot; a rewound row keeps its slot and gets an
    identity only when it has none."""
    first_slot: dict[bytes, int] = {}
    uid_identity: dict[str, bytes] = {}
    changed = []
    for row in rows:
        if row.visibility is RowVisibility.REWOUND:
            if row.display_identity is None:
                row.display_identity = display_identity(display_key(row))
                changed.append(row)
            continue
        identity = fold_summary_carrier(row, display_identity(display_key(row)), uid_identity if not model_only(row) else {})
        kept = row.display_slot if row.display_identity == identity else None
        slot = row.id if kept is None else kept
        if not model_only(row):
            slot = first_slot.setdefault(identity, slot)
        if slot != row.display_slot or identity != row.display_identity:
            row.display_slot, row.display_identity = slot, identity
            changed.append(row)
    return changed


# ── the replay projection ──


def _replay_dict(row: StoredRow, *, include_row_ids: bool, include_summary_markers: bool, stamp_snapshot: bool) -> dict[str, Any]:
    """One stored row as the replay dict: born durable, present keys only, reasoning on assistant rows."""
    m = copy.deepcopy(row.message)
    msg: dict[str, Any] = {"role": m.role, "content": _loaded_view(m.role, m.content), DB_PERSISTED_MARKER_KEY: True}
    if stamp_snapshot:
        msg["_db_row_snapshot"] = row_snapshot(m)
    if include_row_ids:
        msg["_row_id"] = row.id
    msg.update(identity_keys(m))
    msg.update((key, getattr(m, key)) for key in ("api_content", "display_kind") if getattr(m, key))
    if m.display_metadata:
        msg["display_metadata"] = dict(m.display_metadata)
        if m.display_metadata.get("data_use"):
            msg["data_use"] = list(m.display_metadata["data_use"])
    if include_summary_markers and m.compressed_summary:
        msg["_compressed_summary"] = True
    msg.update((key, getattr(m, key)) for key in ("timestamp", "tool_call_id", "tool_name", "effect_disposition") if getattr(m, key))
    if m.tool_calls:
        msg["tool_calls"] = list(m.tool_calls)
    if m.platform_message_id:
        msg["message_id"] = m.platform_message_id
    if m.observed:
        msg["observed"] = True
    if m.role == "assistant":
        msg.update((key, getattr(m, key)) for key in ("finish_reason", "reasoning") if getattr(m, key))
        if m.reasoning_content is not None:
            msg["reasoning_content"] = m.reasoning_content
        msg.update((key, replayed_sidecar(getattr(m, key))) for key in SIDECARS if getattr(m, key))
    return msg


def _loaded_view(role: Any, content: Any) -> Any:
    """Content as a replay load hands it out: user/assistant strings sanitized and stripped."""
    if role in {"user", "assistant"} and isinstance(content, str):
        return str(turns.sanitize_context(content)).strip()
    return content


def loaded_view(role: Any, content: Any) -> Any:
    return _loaded_view(role, content)


def conversation_dicts(rows: Sequence[StoredRow], *, include_lineage: bool, repair_alternation: bool, include_row_ids: bool,
                       include_summary_markers: bool) -> list[dict[str, Any]]:
    """Rows (id order, already filtered) as the replay projection, after the shared projection policy: a result row without a
    stored tool-call uid takes the one its assistant row named, a lineage read drops replayed user copies, the review harness and
    stale markers go, and live replay repairs role alternation."""
    from ._message_replay import dedupe_replayed_user, strip_background_review_harness, strip_stale_tool_call_markers

    stamp_snapshot = repair_alternation and not include_row_ids
    messages: list[dict[str, Any]] = []
    clones: dict[Any, dict[str, Any]] = {}
    index: dict[str, str] = {}
    owners: list[dict[str, Any]] = []
    for row in rows:
        msg = _replay_dict(row, include_row_ids=include_row_ids, include_summary_markers=include_summary_markers, stamp_snapshot=stamp_snapshot)
        role = row.message.role
        if role == "assistant" and msg.get("tool_calls"):
            owners.append(msg)
        elif role == "user":
            index.clear()
            owners.clear()
        elif role == "tool" and not row.message.tool_call_uid and row.message.tool_call_id:
            for owner in owners:
                turns.index_tool_call_uids(index, owner)
            owners.clear()
            uid = turns.resolve_tool_call_uid(index, row.message.tool_call_id)
            if isinstance(uid, str) and uid:
                msg["_tool_call_uid"] = uid
        if include_lineage:
            skip, clone_key = dedupe_replayed_user(messages, msg, clones)
            if skip:
                continue
            if clone_key is not None:
                clones[clone_key] = msg
        messages.append(msg)
    messages = strip_stale_tool_call_markers(strip_background_review_harness(messages))
    if repair_alternation and messages:
        turns.repair_message_sequence(None, messages)
    return messages
