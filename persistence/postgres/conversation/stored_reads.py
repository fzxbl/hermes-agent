"""The session reads behind the ``session.list`` picker: the facts of the conversations a picker shows, the sessions of one
workspace, and the delegated children found by their subagent marker (``PickerReads``).

The transcript reads of ``session.transcript`` (display pages, handoffs, the poller's cursor state) belong to the messages
repository.
"""

from __future__ import annotations

from typing import Any, Iterable, Optional, Sequence

import psycopg

from persistence import SessionId
from persistence.conversation.sessions import PickerFacts, PickerRoot, PickerSegment
from session_rules.turns import MODEL_ONLY_DISPLAY_METADATA_KEY, flatten_message_text, project_compaction_message_for_display

from .._backend import PostgresStore
from .._errors import translated
from ._common import ids_of, last_active_sql, marker, rows
from ._listing_sql import workspace_clause
from ._previews import previews, shape_preview

__all__ = ["PickerReads"]

# A segment's newest replies, newest first: an assistant row with text, live or archived by an in-place compaction, never a
# failed turn's notice, hidden scaffolding or a row only the model sees.
_LAST_REPLIES_SQL = (
    "SELECT content, _compressed_summary FROM messages WHERE session_id = %s AND role = 'assistant' "
    "AND (active = 1 OR compacted = 1) AND content IS NOT NULL AND content <> '' "
    "AND COALESCE(display_kind, '') NOT IN ('hidden', 'failed_turn') "
    f"AND COALESCE({marker('display_metadata', MODEL_ONLY_DISPLAY_METADATA_KEY)}, '0') IN ('0', 'false') "
    "ORDER BY id DESC LIMIT 8")


def _last_reply(candidates: Iterable[tuple[Any, bool]]) -> Optional[str]:
    """The newest reply that shows text, projected as a display read projects it: a pure compaction handoff the compressor wrote
    as an assistant row shows nothing, so the reply before it stands; a carrier shows the reply it wraps."""
    for content, summary in candidates:
        shown = project_compaction_message_for_display({"role": "assistant", "content": content, "_compressed_summary": summary})
        text = shape_preview(flatten_message_text(shown["content"])) if shown is not None else ""
        if text:
            return text
    return None


class PickerReads:
    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def sessions_in_workspace(self, session_ids: Sequence[SessionId], workspace: str) -> frozenset[SessionId]:
        clause, params = workspace_clause(workspace)
        with translated(), self._store.connection() as conn:
            found = conn.execute(f"SELECT s.id FROM sessions s WHERE s.id = ANY(%s) AND {clause}", (list(session_ids), *params)).fetchall()
        return frozenset(SessionId(row[0]) for row in found)

    def picker_session_facts(self, root_ids: Sequence[SessionId], segment_ids: Sequence[SessionId],
                             reply_ids: Sequence[SessionId]) -> PickerFacts:
        with translated(), self._store.connection() as conn:
            roots = {r["id"]: PickerRoot(cwd=r["cwd"], git_repo_root=r["git_repo_root"]) for r in rows(
                conn, "SELECT id, cwd, git_repo_root FROM sessions WHERE id = ANY(%s)", (list(root_ids),))}
            segments = self._segments(conn, list(segment_ids))
            replies = {SessionId(sid): _last_reply((content, bool(summary)) for content, summary in conn.execute(_LAST_REPLIES_SQL, (sid,)))
                       for sid in dict.fromkeys(reply_ids)}
        return PickerFacts(roots={SessionId(sid): root for sid, root in roots.items()}, segments=segments, last_replies=replies)

    @staticmethod
    def _segments(conn: psycopg.Connection, ids: list[str]) -> dict[SessionId, PickerSegment]:
        if not ids:
            return {}
        found = rows(conn, f"SELECT s.id, s.git_branch, s.pinned, {last_active_sql('s')} AS last_active FROM sessions s WHERE s.id = ANY(%s)", (ids,))
        shaped = previews(conn, [row["id"] for row in found])
        return {SessionId(row["id"]): PickerSegment(preview=shaped[row["id"]], git_branch=row["git_branch"], pinned=bool(row["pinned"]),
                                                    last_active=row["last_active"]) for row in found}

    def subagent_session_ids(self, subagent_id: str, marker_key: str) -> tuple[SessionId, ...]:
        """The ``subagent``-sourced sessions whose ``model_config`` holds ``subagent_id`` under ``marker_key``, newest first.
        The caller proves ownership."""
        with translated(), self._store.connection() as conn:
            found = conn.execute("SELECT id FROM sessions WHERE source = 'subagent' AND cfg_marker(model_config, %s) = %s "
                                 "ORDER BY started_at DESC, id DESC", (marker_key, subagent_id)).fetchall()
        return ids_of(row[0] for row in found)
