"""The stored message row of the Postgres message repository: the row model, its column codecs and the ownership version.

A row is held as a ``NewMessage`` payload (the typed form every verb compares and rewrites) plus its visibility and display
columns. Content that is not plain text, and text a ``text`` column cannot hold (a NUL byte) or that imitates the reserved
prefix, is stored behind ``JSON_PREFIX`` as JSON; every other column is the plain value or its JSON text. The three JSON
sidecars are normalized to their text form when a row is built, so a payload compares equal to the row it was stored as.

Flag columns are ``bigint`` 0/1 and are bound as ``int``, never ``bool``.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import re
from dataclasses import dataclass, field, fields, replace
from typing import Any, Mapping, Optional, Sequence

from persistence import RowVisibility
from persistence.conversation.messages import (
    MessageRecord, NewMessage, RowDisposition, RowOutcome, RowStamp, TranscriptRow,
)
from persistence.core.identity import JsonValue, MessageId, SessionId
from session_rules import turns

__all__ = [
    "COLUMNS",
    "JSON_PREFIX",
    "StoredRow",
    "decode_content",
    "decoded_row",
    "encode_content",
    "from_columns",
    "identity_keys",
    "payload",
    "row_outcome",
    "row_snapshot",
    "row_stamp",
    "stamp_tool_call_uids",
    "stored_content",
    "text_length",
    "to_values",
    "visibility_flags",
]

# NUL cannot live in a Postgres text cell, so the prefix of structured content is the next control character.
JSON_PREFIX = "\x01json:"
SIDECARS = ("reasoning_details", "codex_reasoning_items", "codex_message_items")
REASONING_FIELDS = ("reasoning", "reasoning_content", *SIDECARS)
# Columns other same-process writers stamp after a flush, and the identity columns minted at insert: neither is part of the
# ownership version, and a snapshot-matched rewrite keeps the stored values.
METADATA_FIELDS = ("display_kind", "display_metadata", "api_content", "codex_reasoning_items", "platform_message_id")
IDENTITY_FIELDS = ("message_uid", "absorbed_message_uids", "tool_call_uids", "tool_call_uid")
_UNOWNED_FIELDS = frozenset({"role", "timestamp", "repair_target", "db_row_snapshot", "data_use", "restored_from_store",
                             *METADATA_FIELDS, *IDENTITY_FIELDS})
OWNED_FIELDS = tuple(f.name for f in fields(NewMessage) if f.name not in _UNOWNED_FIELDS)

# The ``messages`` columns a row writes, in the order ``to_values`` binds them.
COLUMNS = (
    "role", "content", "tool_call_id", "tool_calls", "tool_name", "effect_disposition", "timestamp", "token_count",
    "finish_reason", "reasoning", "reasoning_content", "reasoning_details", "codex_reasoning_items", "codex_message_items",
    "platform_message_id", "observed", "_compressed_summary", "active", "compacted", "api_content", "display_kind",
    "display_metadata", "message_uid", "absorbed_message_uids", "tool_call_uids", "tool_call_uid")

_SURROGATES = re.compile(r"[\ud800-\udfff]")
_FLAGS = {RowVisibility.ACTIVE: (1, 0), RowVisibility.COMPACTION_ARCHIVED: (0, 1), RowVisibility.REWOUND: (0, 0)}


def visibility_flags(visibility: RowVisibility) -> tuple[int, int]:
    """The ``(active, compacted)`` cells of a visibility."""
    return _FLAGS[visibility]


def _visibility(active: Any, compacted: Any) -> RowVisibility:
    if active:
        return RowVisibility.ACTIVE
    return RowVisibility.COMPACTION_ARCHIVED if compacted else RowVisibility.REWOUND


@dataclass
class StoredRow:
    """One stored row: its payload, visibility and display columns (``display_slot`` the display order, ``display_identity`` the
    hashed display key)."""

    id: int
    message: NewMessage
    visibility: RowVisibility = RowVisibility.ACTIVE
    display_slot: Optional[int] = None
    display_identity: Optional[bytes] = field(default=None, repr=False)

    @property
    def reactions(self) -> list[dict[str, Any]]:
        stored = (self.message.display_metadata or {}).get("reactions")
        return [item for item in stored if isinstance(item, dict)] if isinstance(stored, list) else []

    @reactions.setter
    def reactions(self, values: list[dict[str, Any]]) -> None:
        metadata = dict(self.message.display_metadata or {})
        if values:
            metadata["reactions"] = values
        else:
            metadata.pop("reactions", None)
        self.message = replace(self.message, display_metadata=metadata or None)

    @property
    def epoch(self) -> float:
        return float(self.message.timestamp or 0.0)

    def as_record(self) -> MessageRecord:
        m = copy.deepcopy(self.message)
        return MessageRecord(
            id=MessageId(self.id), role=m.role, content=m.content, timestamp=self.epoch,
            tool_calls=m.tool_calls, tool_name=m.tool_name, tool_call_id=m.tool_call_id,
            display_kind=m.display_kind, compressed_summary=m.compressed_summary, visibility=self.visibility,
            api_content=m.api_content,
            display_metadata={key: value for key, value in (m.display_metadata or {}).items() if key != "reactions"} or None,
            platform_message_id=m.platform_message_id, observed=m.observed,
            effect_disposition=m.effect_disposition, finish_reason=m.finish_reason,
            reasoning=m.reasoning, reasoning_content=m.reasoning_content,
            reasoning_details=_record_sidecar(m.reasoning_details),
            codex_reasoning_items=_record_sidecar(m.codex_reasoning_items),
            codex_message_items=_record_sidecar(m.codex_message_items),
            message_uid=m.message_uid)

    def as_transcript_row(self, session_id: str) -> TranscriptRow:
        m = copy.deepcopy(self.message)
        return TranscriptRow(
            id=MessageId(self.id), session_id=SessionId(session_id), role=m.role, content=m.content,
            timestamp=self.epoch, visibility=self.visibility,
            tool_call_id=m.tool_call_id, tool_calls=list(m.tool_calls) if m.tool_calls else None,
            tool_name=m.tool_name, effect_disposition=m.effect_disposition, token_count=m.token_count,
            finish_reason=m.finish_reason, reasoning=m.reasoning, reasoning_content=m.reasoning_content,
            reasoning_details=m.reasoning_details, codex_reasoning_items=m.codex_reasoning_items,
            codex_message_items=m.codex_message_items, platform_message_id=m.platform_message_id,
            observed=m.observed, compressed_summary=m.compressed_summary, api_content=m.api_content,
            display_kind=m.display_kind, display_metadata=dict(m.display_metadata) if m.display_metadata else None,
            message_uid=m.message_uid,
            absorbed_message_uids=json.dumps(list(m.absorbed_message_uids)) if m.absorbed_message_uids else None,
            tool_call_uids=json.dumps(dict(m.tool_call_uids), sort_keys=True) if m.tool_call_uids else None,
            tool_call_uid=m.tool_call_uid)


# ── content and sidecar codecs ──


def stored_content(content: Any) -> Any:
    """Content as the store keeps it: lone surrogates replaced, structured values copied, other scalars as their text
    spelling (a float as the shortest text that reads back as the same double, NaN as NULL)."""
    if isinstance(content, str):
        return _SURROGATES.sub("\ufffd", content)
    if isinstance(content, (dict, list, tuple)):
        return json.loads(json.dumps(content))
    if isinstance(content, bool):
        return str(int(content))
    if isinstance(content, int):
        return str(content)
    if isinstance(content, float):
        return _float_text(content)
    return content


def _float_text(value: float) -> Optional[str]:
    """A float as the text the store spells it, the same on every backend: the shortest text that reads back as the same double,
    always with a fraction (``1.0e+20``), ``Inf`` and ``-Inf`` for the infinities, ``0.0`` for either zero, NULL for NaN."""
    if value != value:
        return None
    if value in (math.inf, -math.inf):
        return "Inf" if value > 0 else "-Inf"
    if value == 0:
        return "0.0"
    mantissa, marker, exponent = repr(value).partition("e")
    return f"{mantissa if '.' in mantissa else mantissa + '.0'}{marker}{exponent}"


def encode_content(content: Any) -> Optional[str]:
    """The ``content`` cell of a stored value: text as is unless it holds NUL or imitates the prefix, else prefixed JSON."""
    if content is None:
        return None
    if isinstance(content, str) and "\x00" not in content and not content.startswith(JSON_PREFIX):
        return content
    return JSON_PREFIX + json.dumps(content)


def decode_content(cell: Any) -> Any:
    """Reverse ``encode_content``; a prefixed cell that is not JSON reads back verbatim."""
    if isinstance(cell, str) and cell.startswith(JSON_PREFIX):
        try:
            return json.loads(cell[len(JSON_PREFIX):])
        except ValueError:
            return cell
    return cell


def _sidecar_text(value: Any) -> Optional[str]:
    """A JSON sidecar as its stored text: absent when falsy, a string kept as given."""
    if not value:
        return None
    return value if isinstance(value, str) else json.dumps(value)


def _record_sidecar(value: Any) -> Any:
    """A stored sidecar on the typed row record: text parsed, undecodable text carried as stored."""
    if not value:
        return None
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def replayed_sidecar(value: Any) -> Any:
    """A stored sidecar as the replay decodes it: text parsed, undecodable text ``None``."""
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return None
    return value


def payload(message: NewMessage, *, keep_reasoning: bool = True) -> NewMessage:
    """The stored form of a written row, a copy that shares no value with the caller's: content normalized, ``data_use`` folded
    into ``display_metadata``, empty sidecars absent, reasoning dropped unless kept, and the caller's resolution bookkeeping
    (target id, snapshot, restored mark) never stored."""
    message = copy.deepcopy(message)
    metadata = dict(message.display_metadata) if isinstance(message.display_metadata, dict) and message.display_metadata else None
    if message.data_use:
        metadata = {**(metadata or {}), "data_use": list(message.data_use)}
    reasoning: dict[str, Any] = {name: None for name in REASONING_FIELDS} if not keep_reasoning else {
        name: _sidecar_text(getattr(message, name)) for name in SIDECARS}
    return replace(message, content=stored_content(message.content), display_metadata=metadata, data_use=(),
                   repair_target=None, db_row_snapshot=None, restored_from_store=False, **reasoning)


def text_length(content: Any) -> int:
    """SQL ``length()`` of the stored content: characters before the first NUL of text, 0 for NULL and for structured content."""
    if content is None or isinstance(content, (list, dict)):
        return 0
    text = content if isinstance(content, str) else str(content)
    return len(text.split("\x00", 1)[0])


# ── columns ──


def _json_text(value: Any) -> Optional[str]:
    return json.dumps(value) if value else None


def to_values(message: NewMessage, visibility: RowVisibility) -> tuple[Any, ...]:
    """The bound cells of one row in ``COLUMNS`` order."""
    active, compacted = visibility_flags(visibility)
    return (
        message.role, encode_content(message.content), message.tool_call_id, _json_text(list(message.tool_calls)),
        message.tool_name, message.effect_disposition, message.timestamp, message.token_count, message.finish_reason,
        message.reasoning, message.reasoning_content, _sidecar_text(message.reasoning_details),
        _sidecar_text(message.codex_reasoning_items), _sidecar_text(message.codex_message_items),
        message.platform_message_id, int(bool(message.observed)), int(bool(message.compressed_summary)), active, compacted,
        message.api_content, message.display_kind, _json_text(message.display_metadata), message.message_uid,
        _json_text(list(message.absorbed_message_uids)),
        json.dumps(dict(message.tool_call_uids), sort_keys=True) if message.tool_call_uids else None, message.tool_call_uid)


def _parsed(text: Any, kind: type, empty: Any) -> Any:
    if not isinstance(text, str) or not text:
        return empty
    try:
        value = json.loads(text)
    except ValueError:
        return empty
    return value if isinstance(value, kind) else empty


def from_columns(cells: Mapping[str, Any]) -> StoredRow:
    """The row of one ``messages`` record (a column dict)."""
    metadata = _parsed(cells["display_metadata"], dict, None)
    message = NewMessage(
        role=cells["role"], content=decode_content(cells["content"]), timestamp=cells["timestamp"],
        tool_calls=tuple(_parsed(cells["tool_calls"], list, ())), tool_name=cells["tool_name"],
        tool_call_id=cells["tool_call_id"], display_kind=cells["display_kind"], compressed_summary=bool(cells["_compressed_summary"]),
        api_content=cells["api_content"], display_metadata=metadata or None, platform_message_id=cells["platform_message_id"],
        observed=bool(cells["observed"]), effect_disposition=cells["effect_disposition"], finish_reason=cells["finish_reason"],
        reasoning=cells["reasoning"], reasoning_content=cells["reasoning_content"],
        reasoning_details=cells["reasoning_details"], codex_reasoning_items=cells["codex_reasoning_items"],
        codex_message_items=cells["codex_message_items"], message_uid=cells["message_uid"],
        absorbed_message_uids=tuple(_parsed(cells["absorbed_message_uids"], list, ())),
        tool_call_uids=_parsed(cells["tool_call_uids"], dict, None) or None, tool_call_uid=cells["tool_call_uid"],
        token_count=cells["token_count"])
    identity = cells.get("display_identity")
    return StoredRow(id=int(cells["id"]), message=message, visibility=_visibility(cells["active"], cells["compacted"]),
                     display_slot=cells.get("display_order"), display_identity=None if identity is None else bytes(identity))


# ── ownership version, identity and outcomes ──


def row_snapshot(message: NewMessage) -> str:
    """The opaque ownership version: a digest of the owned payload only."""
    owned = [[name, getattr(message, name)] for name in OWNED_FIELDS]
    encoded = json.dumps(owned, sort_keys=True, default=repr, ensure_ascii=False).encode("utf-8", "surrogatepass")
    return hashlib.blake2b(encoded, digest_size=16).hexdigest()


def identity_keys(message: NewMessage) -> dict[str, JsonValue]:
    """The stored identity columns under their live keys."""
    out: dict[str, JsonValue] = {}
    if message.message_uid:
        out["message_uid"] = message.message_uid
    if message.tool_call_uids:
        out["_tool_call_uids"] = dict(message.tool_call_uids)
    if message.tool_call_uid:
        out["_tool_call_uid"] = message.tool_call_uid
    if message.absorbed_message_uids:
        out["_absorbed_message_uids"] = list(message.absorbed_message_uids)
    return out


def decoded_row(message: NewMessage) -> dict[str, JsonValue]:
    """A stored row decoded for a live dict: present keys only, reasoning on assistant rows."""
    message = copy.deepcopy(message)
    row: dict[str, JsonValue] = {"role": message.role, "content": message.content}
    for key in ("tool_call_id", "tool_name", "effect_disposition", "token_count", "finish_reason"):
        if getattr(message, key) is not None:
            row[key] = getattr(message, key)
    if message.tool_calls:
        row["tool_calls"] = list(message.tool_calls)
    if message.platform_message_id is not None:
        row["message_id"] = row["platform_message_id"] = message.platform_message_id
    if message.observed:
        row["observed"] = True
    if message.compressed_summary:
        row["_compressed_summary"] = True
    row.update(identity_keys(message))
    for key in ("api_content", "display_kind", "display_metadata"):
        if getattr(message, key) is not None:
            row[key] = getattr(message, key)
    if message.role == "assistant":
        for key in ("reasoning", "reasoning_content"):
            if getattr(message, key) is not None:
                row[key] = getattr(message, key)
        for key in SIDECARS:
            if getattr(message, key):
                row[key] = replayed_sidecar(getattr(message, key))
    return row


def row_stamp(row: StoredRow) -> RowStamp:
    m = row.message
    return RowStamp(id=MessageId(row.id), timestamp=row.epoch, db_row_snapshot=row_snapshot(m), message_uid=str(m.message_uid),
                    tool_call_uids=copy.deepcopy(dict(m.tool_call_uids)) if m.tool_call_uids else None, tool_call_uid=m.tool_call_uid)


def row_outcome(row: StoredRow, disposition: RowDisposition, canonical: Optional[dict[str, JsonValue]] = None) -> RowOutcome:
    stamp = row_stamp(row)
    return RowOutcome(id=stamp.id, disposition=disposition, timestamp=stamp.timestamp, db_row_snapshot=stamp.db_row_snapshot,
                      canonical_row=copy.deepcopy(canonical), message_uid=stamp.message_uid, tool_call_uids=stamp.tool_call_uids,
                      tool_call_uid=stamp.tool_call_uid)


def stamp_tool_call_uids(message: NewMessage, index: dict[str, str]) -> NewMessage:
    """Per-occurrence tool-call identity at insert: an assistant row mints a uid for every call without one; a result row without
    one takes the uid its batch's assistant row named."""
    if message.role == "assistant" and message.tool_calls:
        uids = dict(message.tool_call_uids or {})
        for call in message.tool_calls:
            call_id = turns.coalesce_tool_call_id(call)
            if call_id and call_id not in uids:
                uids[call_id] = str(turns.mint_uid())
        turns.index_tool_call_uids(index, {"tool_calls": list(message.tool_calls), "_tool_call_uids": uids})
        return replace(message, tool_call_uids=uids or None)
    if message.role == "user":
        index.clear()
    elif message.role == "tool" and not message.tool_call_uid:
        uid = turns.resolve_tool_call_uid(index, message.tool_call_id)
        if isinstance(uid, str) and uid:
            return replace(message, tool_call_uid=uid)
    return message


def reorder(rows: Sequence[StoredRow]) -> list[StoredRow]:
    """``rows`` in id order."""
    return sorted(rows, key=lambda row: row.id)
