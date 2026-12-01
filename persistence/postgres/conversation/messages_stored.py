"""Stored-session reads of the Postgres message repository: one read generation, the display-index pages with their durable keys,
the compaction handoff lookups, the poller's cursor state and the tool calls a page's results name. None changes a stored row
except ``ensure_display_index``, which completes a session's display columns."""

from __future__ import annotations

import json
import psycopg
from typing import Any, ContextManager, Mapping, Optional, Sequence

from persistence import RowVisibility
from persistence.conversation.messages import ConversationMessage, PagedMessage, ReadCheck, SegmentPage, TranscriptRow
from persistence.core.identity import JsonValue, MessageId, SessionId

from .._backend import PostgresStore
from .._errors import translated
from . import _message_rows as store
from ._common import lock_ids, rows
from ._message_codec import StoredRow, from_columns
from ._message_display import conversation_dicts, dedupe_display, display_key, display_slots, placed
from ._message_snapshot import reader, snapshot

__all__ = ["StoredReads"]

# The text markers a stored row that can hold a compaction handoff carries (the store's ``instr`` probes).
_HANDOFF_MARKERS = ("[CONTEXT COMPACTION", "[CONTEXT SUMMARY]")
_DISPLAY_ROWS = " AND (active = 1 OR compacted = 1)"
_MISSING_INDEX_SQL = ("SELECT 1 FROM messages WHERE session_id = %s AND (active = 1 OR compacted = 1) "
                      "AND (display_order IS NULL OR display_identity IS NULL) LIMIT 1")


def _stored_text(content: Any) -> str:
    return content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)


def _holds_handoff(row: StoredRow) -> bool:
    m = row.message
    return m.role in ("user", "assistant") and (
        m.compressed_summary or any(marker in _stored_text(m.content) for marker in _HANDOFF_MARKERS))


def _paged(message: dict[str, Any], position: int, durable: int) -> PagedMessage:
    return PagedMessage(message=ConversationMessage.from_openai_message(message), position=position, durable_id=MessageId(durable))


class StoredReads:
    """The reads ``session.transcript`` and the picker make without attaching."""

    def __init__(self, store_: PostgresStore) -> None:
        self._store = store_

    def read_snapshot(self) -> ContextManager[ReadCheck]:
        return snapshot(self._store)

    def display_index_complete(self, session_id: SessionId) -> bool:
        with translated(), reader(self._store) as conn:
            return conn.execute(_MISSING_INDEX_SQL, (session_id,)).fetchone() is None

    def ensure_display_index(self, session_id: SessionId) -> bool:
        if self.display_index_complete(session_id):
            return True
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            store.sync_display(conn, session_id)
        return True

    def display_generations(self, session_id: SessionId, lineage_ids: Sequence[SessionId]) -> tuple[PagedMessage, ...]:
        with translated(), reader(self._store) as conn:
            pairs = store.load(conn, [str(s) for s in lineage_ids])
        first_ids: dict[int, int] = {}
        rows = [row for _sid, row in dedupe_display(pairs, first_ids=first_ids)]
        messages = conversation_dicts(rows, include_lineage=True, repair_alternation=False, include_row_ids=True, include_summary_markers=False)
        return tuple(_paged(m, first_ids.get(m["_row_id"], m["_row_id"]), first_ids.get(m["_row_id"], m["_row_id"])) for m in messages)

    @staticmethod
    def _durable_ids(pairs: Sequence[tuple[str, StoredRow]], slots: Sequence[tuple[int, tuple[str, StoredRow]]]) -> dict[int, int]:
        """``{row id: first durable id}`` of the shown rows: the slot, a removed original with the same identity, and for a summary
        carrier the first removed row with its uid."""
        by_key: dict[Any, int] = {}
        for _sid, row in pairs:
            if row.visibility is RowVisibility.REWOUND:
                by_key.setdefault(("key", display_key(row)), row.id)
                if row.message.message_uid:
                    by_key.setdefault(("uid", row.message.message_uid), row.id)
        out = {}
        for slot, (_sid, row) in slots:
            uid = row.message.message_uid
            carrier = by_key.get(("uid", uid), row.id) if row.message.compressed_summary and uid else row.id
            out[row.id] = min(slot, by_key.get(("key", display_key(row)), row.id), carrier)
        return out

    @staticmethod
    def _cursor_slot(pairs: Sequence[tuple[str, StoredRow]], durable: int) -> Optional[int]:
        row = next((row for _sid, row in pairs if row.id == durable), None)
        if row is None:
            return None
        shown = {r.id: slot for slot, _sid, r in placed(pairs)}
        key = display_key(row)
        copies = [r for _sid, r in pairs if r.id in shown and display_key(r) == key]
        if copies:
            return shown[max(copies, key=lambda r: (r.visibility is RowVisibility.ACTIVE, r.id)).id]
        uid = row.message.message_uid
        carriers = [r for _sid, r in pairs if uid and r.id in shown and r.visibility is RowVisibility.ACTIVE
                    and r.message.compressed_summary and r.message.message_uid == uid]
        if carriers:
            return shown[max(r.id for r in carriers)]
        return shown.get(row.id)

    def transcript_segment_page(self, session_id: SessionId, *, latest: bool, after: Optional[tuple[int, int]], count: int,
                                inclusive: bool = False) -> SegmentPage:
        with translated(), reader(self._store) as conn:
            pairs = store.load(conn, [str(session_id)])
        slots = display_slots(pairs)
        position = None
        if after is not None:
            found = self._cursor_slot(pairs, int(after[1]))
            position = int(after[0]) if found is None else found
            if inclusive:
                position += 1 if latest else -1
        past = [item for item in slots if position is None or (item[0] < position if latest else item[0] > position)]
        raw = past[::-1][:count][::-1] if latest else past[:count]
        durable = self._durable_ids(pairs, slots)
        before = [item for item in slots if raw and item[0] < raw[0][0]][-1:]
        keys = {pair[1].id: (slot, durable[pair[1].id]) for slot, pair in raw}
        context = {pair[1].id for _slot, pair in before}
        messages = [m for m in conversation_dicts([pair[1] for _slot, pair in (*before, *raw)], include_lineage=False,
                                                  repair_alternation=False, include_row_ids=True, include_summary_markers=False)
                    if m["_row_id"] not in context]
        edge = None if not raw else keys[raw[0][1][1].id if latest else raw[-1][1][1].id]
        return SegmentPage(messages=tuple(_paged(m, *keys[m["_row_id"]]) for m in messages), full=len(raw) == count,
                           edge=edge, start=raw[0][0] if raw else None)

    def transcript_handoff_rows(self, shown_ids: Sequence[MessageId], segment_ids: Sequence[SessionId]) -> Mapping[MessageId, tuple[TranscriptRow, ...]]:
        if not shown_ids:
            return {}
        segments = {str(s) for s in segment_ids}
        wanted = sorted({int(i) for i in shown_ids})
        with translated(), reader(self._store) as conn:
            shown_rows = {row.id: (sid, row) for sid, row in _by_ids(conn, wanted)}
            uids = sorted({row.message.message_uid for _sid, row in shown_rows.values() if row.message.message_uid})
            peers = store.load(conn, list(segments), " AND message_uid = ANY(%s)", (uids,)) if uids else []
        found: dict[MessageId, tuple[TranscriptRow, ...]] = {}
        for shown in wanted:
            if shown not in shown_rows:
                continue
            sid, row = shown_rows[shown]
            uid = row.message.message_uid
            held = [(s, r) for s, r in peers if uid and r.message.message_uid == uid and r.id < shown and _holds_handoff(r)]
            if sid in segments and _holds_handoff(row):
                held.append((sid, row))
            if held:
                found[MessageId(shown)] = tuple(r.as_transcript_row(s) for s, r in held)
        return found

    def transcript_handoffs_shown_before(self, session_id: SessionId, before: int,
                                         handoffs: Sequence[tuple[Optional[str], JsonValue]]) -> tuple[TranscriptRow, ...]:
        uids = {uid for uid, _ in handoffs if uid}
        contents = [content for uid, content in handoffs if not uid and isinstance(content, (str, list, dict))]
        with translated(), reader(self._store) as conn:
            pairs = store.load(conn, [str(session_id)])
        chosen = {pair[1].id: slot for slot, pair in display_slots(pairs)}
        out = []
        for sid, g in pairs:
            m = g.message
            if not _holds_handoff(g) or not ((m.message_uid in uids) or (not m.message_uid and m.content in contents)):
                continue
            if any(chosen[w.id] < before for _s, w in pairs if w.id in chosen
                   and (w.id == g.id or (m.message_uid and w.message.message_uid == m.message_uid and w.id > g.id))):
                out.append(g.as_transcript_row(sid))
        return tuple(out)

    def transcript_tool_calls_before(self, segment_ids: Sequence[SessionId], before_id: MessageId, *,
                                     limit: int = 16) -> tuple[tuple[Optional[str], Optional[str]], ...]:
        with translated(), reader(self._store) as conn:
            pairs = store.load(conn, [str(s) for s in segment_ids],
                               " AND role = 'assistant' AND tool_calls IS NOT NULL AND id < %s", (int(before_id),))
        found = [row.as_transcript_row(sid) for sid, row in pairs if row.message.tool_calls]
        return tuple((json.dumps(row.tool_calls), row.tool_call_uids) for row in found[::-1][:limit])

    def transcript_cursor_state(self, session_id: SessionId, through_id: MessageId, lineage_ids: Sequence[SessionId]) -> tuple[int, int, int]:
        ids = [str(s) for s in lineage_ids] or [str(session_id)]
        with translated(), reader(self._store) as conn:
            live, inactive = conn.execute(
                "SELECT COUNT(*) FILTER (WHERE active = 1 AND (session_id <> %s OR id <= %s)), "
                "COUNT(*) FILTER (WHERE active <> 1 OR active IS NULL) FROM messages WHERE session_id = ANY(%s)",
                (str(session_id), int(through_id), ids)).fetchone()
            revision = conn.execute("SELECT COALESCE(SUM(transcript_revision), 0) FROM sessions WHERE id = ANY(%s)",
                                    (list(dict.fromkeys(ids)),)).fetchone()[0]
        return int(live), int(inactive), int(revision)


def _by_ids(conn: psycopg.Connection, ids: Sequence[int]) -> list[tuple[str, StoredRow]]:
    """Rows by id from any session, as ``(session_id, row)``."""
    return [(cells["session_id"], from_columns(cells)) for cells in rows(conn, "SELECT * FROM messages WHERE id = ANY(%s)", (list(ids),))]
