"""Transcript reads of the Postgres message repository: the stored-row and replay projections, resume reads, anchored windows, the
prompt timeline and the probes the gateway and CLI guards read. None changes a stored row. Each read runs on the snapshot
connection of its context when a ``read_snapshot`` block is open."""

from __future__ import annotations

import json
from typing import Any, Iterator, Optional, Sequence

import psycopg
from psycopg.rows import dict_row

from persistence import RowVisibility
from persistence.conversation.messages import (
    CONTENT_JSON_PREFIX, AnchoredView, AnchoredWindow, CompressionCooldown, ConversationMessage, ConversationPeer,
    ConversationRequest, ConversationRevision, CooldownSnapshot, MessageRecord, MessageStorageState, PromptPage, PrUrlHit,
    ResumeConversations, ResumeTooLarge, SessionTimeline, TimelineEntry, TranscriptRead, TranscriptRow, TranscriptView, Watermark,
)
from persistence.core.identity import MessageId, SessionId
from session_rules.media import ARCHIVE_POINTER_MARKERS

from .._backend import PostgresStore
from .._errors import translated
from . import _message_rows as store
from ._common import one, rows
from ._message_codec import StoredRow, from_columns, decode_content, text_length
from ._message_display import conversation_dicts, dedupe_display, display_key, display_slots
from ._message_lineage import resume_lineage
from ._message_replay import prompt_preview
from ._message_snapshot import reader

__all__ = ["MessageReads", "content_text", "has_text"]

_IN_VIEW = {
    TranscriptView.ACTIVE: lambda row: row.visibility is RowVisibility.ACTIVE,
    TranscriptView.DISPLAY: lambda row: row.visibility is not RowVisibility.REWOUND,
    TranscriptView.ALL: lambda row: True,
}
# The row filter a view reads in SQL: a lineage display read also needs the removed rows its dedupe compares against.
_VIEW_CLAUSE = {TranscriptView.ACTIVE: " AND active = 1", TranscriptView.DISPLAY: " AND (active = 1 OR compacted = 1)", TranscriptView.ALL: ""}
_TODO_TOOLS = ("todo_list", "todo")


def _page(items: list[Any], *, limit: Optional[int], offset: int, latest: bool) -> list[Any]:
    """``limit`` items after skipping ``offset``, from the newest end when ``latest``, always in chronological order."""
    if latest:
        items = items[::-1][offset:]
        return (items if limit is None else items[:limit])[::-1]
    items = items[offset:]
    return items if limit is None else items[:limit]


def _messages(dicts: list[dict[str, Any]]) -> tuple[ConversationMessage, ...]:
    return tuple(ConversationMessage.from_openai_message(message) for message in dicts)


def content_text(content: Any) -> Optional[str]:
    """The content as text: text as is, structured content as its sentinel-prefixed JSON."""
    if content is None or isinstance(content, str):
        return content
    if isinstance(content, (list, dict)):
        return CONTENT_JSON_PREFIX + json.dumps(content)
    return str(content)


def has_text(content: Any) -> bool:
    """The store's ``content IS NOT NULL AND TRIM(content) != ''`` (spaces only)."""
    return content is not None and (content_text(content) or "").strip(" ") != ""


class MessageReads:
    """Every read verb of the transcript."""

    def __init__(self, store_: PostgresStore) -> None:
        self._store = store_

    # ── transcript and replay reads ──

    def read_transcript(self, session_id: SessionId, request: TranscriptRead = TranscriptRead()) -> tuple[TranscriptRow, ...]:
        with translated(), reader(self._store) as conn:
            ids = resume_lineage(conn, session_id) if request.include_lineage else [str(session_id)]
            keep = _IN_VIEW[request.view]
            merged = len(ids) > 1
            clause = "" if merged and request.view is TranscriptView.DISPLAY else _VIEW_CLAUSE[request.view]
            if request.after_id is not None:
                clause += f" AND id > {int(request.after_id)}"
            pairs = store.load(conn, ids, clause)
        if merged:
            # A merged lineage dedupes generations, then pages (per-session display slots do not compare across segments).
            display = request.view is TranscriptView.DISPLAY
            chosen = dedupe_display(pairs if display else [p for p in pairs if keep(p[1])], drop_removed=display)
        elif request.view is TranscriptView.DISPLAY:
            chosen = [pair for _slot, pair in display_slots(pairs)]
        else:
            chosen = [p for p in pairs if keep(p[1])]
        page = _page(chosen, limit=request.limit, offset=request.offset, latest=request.latest)
        return tuple(row.as_transcript_row(sid) for sid, row in page)

    def active_message_ids(self, session_id: SessionId) -> tuple[MessageId, ...]:
        with translated(), reader(self._store) as conn:
            found = conn.execute("SELECT id FROM messages WHERE session_id = %s AND active = 1 ORDER BY id", (session_id,)).fetchall()
        return tuple(MessageId(row[0]) for row in found)

    def active_watermark(self, session_id: SessionId) -> Watermark:
        ids = self.active_message_ids(session_id)
        return Watermark(last_active=ids[-1] if ids else None)

    def count_all(self) -> int:
        with translated(), reader(self._store) as conn:
            return int(conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0])

    def display_count(self, session_id: SessionId) -> int:
        with translated(), reader(self._store) as conn:
            pairs = store.load(conn, [session_id], _VIEW_CLAUSE[TranscriptView.DISPLAY])
        return len(display_slots(pairs))

    def conversation_revision(self, session_id: SessionId, *, include_lineage: bool = False) -> ConversationRevision:
        with translated(), reader(self._store) as conn:
            ids = resume_lineage(conn, session_id) if include_lineage else [str(session_id)]
            count, newest = conn.execute("SELECT COUNT(*), COALESCE(MAX(id), 0) FROM messages WHERE session_id = ANY(%s) AND active = 1",
                                         (ids,)).fetchone()
            revision = conn.execute("SELECT COALESCE(SUM(transcript_revision), 0) FROM sessions WHERE id = ANY(%s)",
                                    (list(dict.fromkeys(ids)),)).fetchone()[0]
        return ConversationRevision(lineage_ids=tuple(SessionId(sid) for sid in ids), active_count=int(count),
                                    max_active_id=int(newest), transcript_revision=int(revision))

    def read_conversation(self, session_id: SessionId, request: ConversationRequest = ConversationRequest()) -> tuple[ConversationMessage, ...]:
        with translated(), reader(self._store) as conn:
            ids = resume_lineage(conn, session_id) if request.include_lineage else [str(session_id)]
            view = request.view
            pairs = store.load(conn, ids, "" if view is TranscriptView.DISPLAY and len(ids) > 1 else _VIEW_CLAUSE[view])
        if view is TranscriptView.DISPLAY:
            chosen = [row for _sid, row in dedupe_display(pairs)]
        else:
            chosen = [row for _sid, row in pairs if _IN_VIEW[view](row)]
        return _messages(conversation_dicts(chosen, include_lineage=request.include_lineage, repair_alternation=request.repair_alternation,
                                            include_row_ids=request.include_row_ids, include_summary_markers=request.repair_alternation))

    def read_resume_conversations(self, session_id: SessionId) -> ResumeConversations:
        with translated(), reader(self._store) as conn:
            pairs = store.load(conn, resume_lineage(conn, session_id))
        # The model projection is the tip's working context: active rows, without the gateway's session_meta bookkeeping row.
        model = [row for sid, row in pairs if sid == str(session_id) and row.visibility is RowVisibility.ACTIVE and row.message.role != "session_meta"]
        display = [row for _sid, row in dedupe_display(pairs)]
        return ResumeConversations(
            model=_messages(conversation_dicts(model, include_lineage=False, repair_alternation=True, include_row_ids=True, include_summary_markers=True)),
            display=_messages(conversation_dicts(display, include_lineage=True, repair_alternation=False, include_row_ids=True, include_summary_markers=False)))

    def assert_resume_safe(self, session_id: SessionId, *, max_messages: int, tip_only: bool = False) -> int:
        if max_messages < 0:
            raise ValueError("max_messages must be non-negative")
        if max_messages == 0:
            return 0
        with translated(), reader(self._store) as conn:
            ids = [str(session_id)] if tip_only else resume_lineage(conn, session_id)
            visible = "active = 1" if tip_only else "(active = 1 OR compacted = 1)"
            count = int(conn.execute(f"SELECT COUNT(*) FROM (SELECT 1 FROM messages WHERE session_id = ANY(%s) AND {visible} LIMIT %s) hit",
                                     (ids, max_messages + 1)).fetchone()[0])
        if count > max_messages:
            raise ResumeTooLarge(count, max_messages, scope="in its tip segment" if tip_only else "across its lineage")
        return count

    # ── anchored windows and searches ──

    def read_around(self, session_id: SessionId, anchor: MessageId, *, window: int = 5) -> AnchoredWindow:
        window = max(window, 0)
        with translated(), reader(self._store) as conn:
            if store.load_row(conn, session_id, anchor) is None:
                return AnchoredWindow(window=(), before=0, after=0)
            before = rows(conn, "SELECT * FROM messages WHERE session_id = %s AND id <= %s ORDER BY id DESC LIMIT %s",
                          (session_id, int(anchor), window + 1))[::-1]
            after = rows(conn, "SELECT * FROM messages WHERE session_id = %s AND id > %s ORDER BY id LIMIT %s",
                         (session_id, int(anchor), window))
        records = tuple(from_columns(cells).as_record() for cells in (*before, *after))
        return AnchoredWindow(window=records, before=len(before) - 1, after=len(after))

    def read_anchored_view(self, session_id: SessionId, anchor: MessageId, *, window: int = 5, bookend: int = 3,
                           keep_roles: Optional[tuple[str, ...]] = ("user", "assistant")) -> AnchoredView:
        bookend = max(bookend, 0)
        primitive = self.read_around(session_id, anchor, window=window)
        if not primitive.window:
            return AnchoredView(window=(), before=0, after=0, bookend_start=(), bookend_end=())
        kept = primitive.window if keep_roles is None else tuple(m for m in primitive.window if int(m.id) == int(anchor) or m.role in keep_roles)
        start: tuple[MessageRecord, ...] = ()
        end: tuple[MessageRecord, ...] = ()
        if bookend > 0:
            first_id, last_id = int(primitive.window[0].id), int(primitive.window[-1].id)
            with translated(), reader(self._store) as conn:
                start = self._bookend(conn, session_id, keep_roles, "id < %s", first_id, "ASC", bookend)
                end = self._bookend(conn, session_id, keep_roles, "id > %s", last_id, "DESC", bookend)[::-1]
        return AnchoredView(window=kept, before=primitive.before, after=primitive.after, bookend_start=start, bookend_end=end)

    @staticmethod
    def _bookend(conn: psycopg.Connection, session_id: str, keep_roles: Optional[tuple[str, ...]], bound: str, edge: int, order: str,
                 count: int) -> tuple[MessageRecord, ...]:
        """The first ``count`` rows from one end of the transcript, outside the window, that hold text and a kept role."""
        roles = "" if keep_roles is None else " AND role = ANY(%s)"
        params: tuple = (session_id, edge) if keep_roles is None else (session_id, edge, list(keep_roles))
        found: list[MessageRecord] = []
        with conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(f"SELECT * FROM messages WHERE session_id = %s AND {bound}{roles} ORDER BY id {order}", params)
            for cells in cursor:
                row = from_columns(cells)
                if text_length(row.message.content) > 0:
                    found.append(row.as_record())
                    if len(found) == count:
                        break
        return tuple(found)

    def find_pr_url_hits(self, session_ids: Sequence[SessionId]) -> tuple[PrUrlHit, ...]:
        ids = [str(s) for s in session_ids if s]
        with translated(), reader(self._store) as conn:
            pairs = store.load(conn, ids, " AND role = 'tool' AND content ILIKE '%%/pull/%%'")
        return tuple(PrUrlHit(session_id=SessionId(sid), content=row.message.content) for sid, row in pairs
                     if isinstance(row.message.content, str) and "/pull/" in row.message.content.lower())

    def latest_todo_result(self, session_id: SessionId, *, max_chars: int) -> Optional[str]:
        if not session_id:
            return None
        with translated(), reader(self._store) as conn:
            lineage = resume_lineage(conn, session_id)
            pairs = store.load(conn, lineage)
        removed = _removed_todo_copies(pairs)
        for sid in reversed(lineage):
            live = [row for owner, row in pairs if owner == sid and row.visibility is not RowVisibility.REWOUND]
            for index in range(len(live) - 1, -1, -1):
                if any(removed.get(copy, 0) > live[index].id for copy in _todo_copies(live[index])):
                    continue
                content = _todo_content(live, index, max_chars)
                if content is not None:
                    return content
        return None

    # ── the prompt timeline ──

    def _timeline_slots(self, session_id: SessionId) -> list[tuple[int, StoredRow, str]]:
        """The session's displayed human prompts: ``(slot, representative row, preview)`` in display order."""
        with translated(), reader(self._store) as conn:
            pairs = store.load(conn, [session_id], _VIEW_CLAUSE[TranscriptView.DISPLAY])
        out = []
        for slot, (_sid, row) in display_slots(pairs):
            if row.message.role != "user":
                continue
            preview = prompt_preview(row.message.content, row.message.display_kind, row.message.compressed_summary)
            if preview:
                out.append((slot, row, preview))
        return out

    def read_session_timeline(self, session_id: SessionId, *, limit: int = 500, after_row_id: int = 0) -> SessionTimeline:
        prompts = self._timeline_slots(session_id)
        following = [entry for entry in prompts if entry[0] > after_row_id][:limit + 1]
        has_more = len(following) > limit
        page = following[:limit]
        return SessionTimeline(
            entries=tuple(TimelineEntry(row_id=MessageId(row.id), preview=preview, timestamp=row.epoch) for _slot, row, preview in page),
            limit=limit, after_row_id=after_row_id, returned=len(page), total=len(prompts), has_more=has_more,
            next_cursor=page[-1][0] if has_more else None)

    def read_prompt_page(self, session_id: SessionId, row_id: MessageId, *, limit: int = 120) -> Optional[PromptPage]:
        with translated(), reader(self._store) as conn:
            anchor = store.load_row(conn, session_id, row_id)
            if anchor is None or anchor.message.role != "user" or anchor.visibility is RowVisibility.REWOUND:
                return None
            if not prompt_preview(anchor.message.content, anchor.message.display_kind, anchor.message.compressed_summary):
                return None
            pairs = store.load(conn, [session_id], _VIEW_CLAUSE[TranscriptView.DISPLAY])
        slots = display_slots(pairs)
        start = next((slot for slot, (_sid, row) in slots if row.id == int(row_id)), None)
        if start is None:
            return None
        offset = sum(1 for slot, _pair in slots if slot < start)
        page = [pair for slot, pair in slots if slot >= start][:limit]
        return PromptPage(messages=tuple(row.as_transcript_row(sid) for sid, row in page), row_id=row_id, limit=limit, returned=len(page),
                          offset=offset, total=len(slots), has_older=offset > 0, has_newer=offset + len(page) < len(slots))

    # ── single-row probes ──

    def latest_conversation_role(self, session_id: SessionId) -> Optional[str]:
        with translated(), reader(self._store) as conn:
            row = conn.execute("SELECT role FROM messages WHERE session_id = %s AND active = 1 AND role NOT IN ('session_meta', 'system') "
                               "ORDER BY id DESC LIMIT 1", (session_id,)).fetchone()
        return row[0] if row else None

    def latest_dialogue_message(self, session_id: SessionId) -> Optional[str]:
        with translated(), reader(self._store) as conn:
            row = conn.execute("SELECT content FROM messages WHERE session_id = %s AND active = 1 AND role IN ('user', 'assistant') "
                               "AND content IS NOT NULL AND btrim(content, ' ') <> '' ORDER BY id DESC LIMIT 1", (session_id,)).fetchone()
        return content_text(decode_content(row[0])) if row else None

    def message_storage_state(self, message_id: MessageId) -> Optional[MessageStorageState]:
        with translated(), reader(self._store) as conn:
            found = one(conn, "SELECT * FROM messages WHERE id = %s", (int(message_id),))
            if found is None:
                return None
            row = from_columns(found)
            twin = row.visibility is RowVisibility.REWOUND and bool(row.message.message_uid) and conn.execute(
                "SELECT 1 FROM messages WHERE session_id = %s AND id <> %s AND message_uid = %s AND NOT (active = 0 AND compacted = 0) "
                "AND content IS DISTINCT FROM %s LIMIT 1",
                (found["session_id"], row.id, row.message.message_uid, found["content"])).fetchone() is not None
        return MessageStorageState(session_id=SessionId(found["session_id"]), visibility=row.visibility, superseded=twin)

    def latest_row_id(self, session_id: SessionId, *, role: str = "user", offset: int = 0, require_text: bool = True) -> Optional[MessageId]:
        if not session_id or role not in ("user", "assistant") or offset < 0:
            return None
        text = " AND content IS NOT NULL AND btrim(content, ' ') <> ''" if require_text else ""
        with translated(), reader(self._store) as conn:
            row = conn.execute(f"SELECT id FROM messages WHERE session_id = %s AND active = 1 AND role = %s{text} "
                               "ORDER BY id DESC OFFSET %s LIMIT 1", (session_id, role, offset)).fetchone()
        return MessageId(row[0]) if row else None

    def message_role(self, session_id: SessionId, message_id: MessageId) -> Optional[str]:
        if not session_id:
            return None
        with translated(), reader(self._store) as conn:
            row = conn.execute("SELECT role FROM messages WHERE session_id = %s AND id = %s AND active = 1",
                               (session_id, int(message_id))).fetchone()
        return row[0] if row else None

    def resolve_active_row_id(self, session_id: SessionId, message_id: MessageId) -> Optional[MessageId]:
        if not session_id:
            return None
        with translated(), reader(self._store) as conn:
            origin = one(conn, "SELECT * FROM messages WHERE session_id = %s AND id = %s", (session_id, int(message_id)))
            if origin is None:
                return None
            if origin["active"]:
                return message_id
            clones = conn.execute(
                "SELECT id FROM messages WHERE session_id = %s AND active = 1 AND id > %s AND role = %s "
                "AND content IS NOT DISTINCT FROM %s AND timestamp IS NOT DISTINCT FROM %s ORDER BY id",
                (session_id, origin["id"], origin["role"], origin["content"], origin["timestamp"])).fetchall()
        return MessageId(clones[0][0]) if len(clones) == 1 else None

    def has_platform_message_id(self, session_id: SessionId, platform_message_id: str) -> bool:
        with translated(), reader(self._store) as conn:
            return conn.execute("SELECT 1 FROM messages WHERE session_id = %s AND platform_message_id = %s LIMIT 1",
                                (session_id, platform_message_id)).fetchone() is not None

    def has_gateway_input_owner(self, session_id: SessionId, owner: str) -> bool:
        with translated(), reader(self._store) as conn:
            return conn.execute(
                "SELECT 1 FROM messages WHERE session_id = %s AND role = 'user' AND COALESCE(observed, 0) = 0 "
                "AND (active = 1 OR compacted = 1) AND cfg_marker(display_metadata, 'gateway_input_owner') = %s LIMIT 1",
                (session_id, owner)).fetchone() is not None

    def latest_conversation_boundary(self, peer: ConversationPeer) -> Optional[int]:
        if not peer.session_key or not peer.source:
            return None
        with translated(), reader(self._store) as conn:
            row = conn.execute("SELECT generation FROM conversation_generations WHERE source = %s AND session_key = %s",
                               (peer.source, peer.session_key)).fetchone()
        generation = int(row[0]) if row else 0
        return generation if generation > 0 else None

    def read_compression_cooldown(self, session_id: SessionId, at: float) -> Optional[CompressionCooldown]:
        with translated(), reader(self._store) as conn:
            row = conn.execute("SELECT compression_failure_cooldown_until, compression_failure_error FROM sessions WHERE id = %s",
                               (session_id,)).fetchone()
        if row is None or row[0] is None or row[0] <= at:
            return None
        return CompressionCooldown(until=row[0], error=row[1])

    def read_compression_cooldown_snapshot(self, session_id: SessionId) -> CooldownSnapshot:
        if not session_id:
            return CooldownSnapshot(present=False)
        with translated(), reader(self._store) as conn:
            row = conn.execute("SELECT compression_failure_cooldown_until, compression_failure_error FROM sessions WHERE id = %s",
                               (session_id,)).fetchone()
        return CooldownSnapshot(present=False) if row is None else CooldownSnapshot(present=True, until=row[0], error=row[1])

    # ── whole-store scans ──

    def terminal_tool_call_payloads(self, *, since_ts: float) -> Iterator[str]:
        with translated(), reader(self._store) as conn:
            found = conn.execute("SELECT tool_calls FROM messages WHERE role = 'assistant' AND tool_calls IS NOT NULL AND timestamp >= %s "
                                 "AND tool_calls ILIKE '%%terminal%%' ORDER BY id", (since_ts,)).fetchall()
        # The store's ``tool_calls LIKE '%terminal%'``: ASCII-case-insensitive, over the whole stored payload.
        return iter([row[0] for row in found if "terminal" in row[0].lower()])

    def blocked_tool_result_payloads(self, *, since_ts: float) -> Iterator[tuple[str, Optional[str]]]:
        with translated(), reader(self._store) as conn:
            found = conn.execute(
                "SELECT tool_call_id, content FROM messages WHERE role = 'tool' AND tool_call_id IS NOT NULL AND timestamp >= %s "
                "AND content IS NOT NULL AND (content ILIKE '%%blocked%%' OR content ILIKE '%%approval%%') ORDER BY id", (since_ts,)).fetchall()
        # Only text content: structured content is stored behind a prefix and is not matched.
        return iter([(call_id, content) for call_id, content in found if not content.startswith("\x01json:")
                     and ("blocked" in content.lower() or "approval" in content.lower())])

    def has_any_message(self) -> bool:
        with translated(), reader(self._store) as conn:
            return conn.execute("SELECT 1 FROM messages LIMIT 1").fetchone() is not None

    def spillover_reference_rows(self) -> Iterator[tuple[Optional[str], Optional[str]]]:
        probes = " OR ".join("strpos(COALESCE(content, ''), %s) > 0 OR strpos(COALESCE(api_content, ''), %s) > 0"
                             for _marker in ARCHIVE_POINTER_MARKERS)
        params = [marker for marker in ARCHIVE_POINTER_MARKERS for _copy in range(2)]
        with translated(), reader(self._store) as conn:
            found = conn.execute(f"SELECT content, api_content FROM messages WHERE {probes} ORDER BY id", params).fetchall()
        hits = [(content_text(decode_content(content)), api) for content, api in found]
        return iter([(text, api) for text, api in hits
                     if any(marker in (text or "") or marker in (api or "") for marker in ARCHIVE_POINTER_MARKERS)])


# ── the todo result lookup ──


def _is_todo_call(call: Any, call_id: str) -> bool:
    """A todo tool call (direct, or batched inside ``tool_call``) with this id."""
    if not isinstance(call, dict) or call.get("id") != call_id:
        return False
    function = call.get("function")
    if not isinstance(function, dict):
        return False
    if function.get("name") in _TODO_TOOLS:
        return True
    if function.get("name") != "tool_call":
        return False
    arguments = function.get("arguments")
    if isinstance(arguments, str):
        arguments = json.loads(arguments)
    inner = arguments.get("calls") if isinstance(arguments, dict) else None
    return isinstance(inner, list) and any(isinstance(item, dict) and item.get("name") in _TODO_TOOLS for item in inner)


def _todo_copies(row: StoredRow) -> tuple[Any, ...]:
    """The copy identities a display read gives a row: its display identity, its uid and the uids it absorbed."""
    m = row.message
    return (("key", display_key(row)), *(("uid", uid) for uid in (m.message_uid, *m.absorbed_message_uids) if uid))


def _removed_todo_copies(pairs: Sequence[tuple[str, StoredRow]]) -> dict[Any, int]:
    """Copy identity to the newest rewound Todo result row id: a result with a newer removed copy is hidden from display, so the
    resume must not restore it."""
    removed: dict[Any, int] = {}
    for _sid, row in pairs:
        if row.visibility is RowVisibility.REWOUND and row.message.role == "tool" and row.message.tool_name in _TODO_TOOLS:
            for copy in _todo_copies(row):
                removed[copy] = max(removed.get(copy, 0), row.id)
    return removed


def _todo_content(live: Sequence[StoredRow], index: int, max_chars: int) -> Optional[str]:
    """The row's content when it is a valid todo result paired with the assistant call right before it, else None."""
    message = live[index].message
    content = message.content
    if message.role != "tool" or message.tool_name not in _TODO_TOOLS or not message.tool_call_id:
        return None
    if text_length(content) > max_chars or not isinstance(content, str):
        return None
    prior = next((row.message for row in reversed(live[:index]) if row.message.role in ("assistant", "user", "system")), None)
    if prior is None or prior.role != "assistant":
        return None
    try:
        if not any(_is_todo_call(call, message.tool_call_id) for call in prior.tool_calls):
            return None
        data = json.loads(content)
        if not isinstance(data, dict) or not isinstance(data.get("todos"), list):
            return None
        int(data.get("revision") or 0)
    except (ValueError, TypeError):
        return None
    return content
