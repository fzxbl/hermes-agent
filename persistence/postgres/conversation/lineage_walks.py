"""The read side of the Postgres lineage repository: the compression chain walks, the resume resolution and the delegate descendants.

A continuation is recognized when read from the parent's ``end_reason`` and the child's fork markers, never from a stored flag.
"""

from __future__ import annotations

import json
from typing import Any, Mapping, Optional, Sequence

import psycopg

from persistence.conversation.messages import ConversationMessage
from persistence.conversation.sessions import END_REASON_COMPRESSION, SessionRecord, parse_model_config
from persistence.core.identity import SessionId

from .._backend import PostgresStore
from .._errors import translated
from . import _message_rows as rows_of
from ._common import RESET_CHILD, chain_ids, explicit_fork, ids_of, marker, one, rows
from ._message_display import conversation_dicts, dedupe_display
from ._message_lineage import resume_lineage
from ._retirement import POLICY_PREFIX
from .sessions_delete import _delegate_children

__all__ = ["LineageWalks"]

_ROW_SQL = "SELECT id, parent_session_id, source, model_config, end_reason FROM sessions WHERE id = %s"
_WALK_NODES = 100
_RESUME_DEPTH = 32
_DESCENT_SQL = (
    "SELECT id FROM sessions child WHERE child.parent_session_id = %s AND "
    + " AND ".join(f"{marker('child.model_config', key)} IS NULL" for key in ("_branched_from", "_delegate_from", "_reset_from"))
    + f" AND NOT {RESET_CHILD.format(a='child')} AND COALESCE(child.source, '') <> 'tool' ORDER BY child.started_at DESC, child.id DESC LIMIT 1")


def _row(conn: psycopg.Connection, session_id: Optional[str]) -> Optional[dict[str, Any]]:
    return one(conn, _ROW_SQL, (session_id,)) if session_id else None


def _continues(conn: psycopg.Connection, row: Mapping[str, Any]) -> bool:
    """Whether ``row`` continues its parent: no fork of it (reset included) and the parent ended by compression."""
    parent = _row(conn, row["parent_session_id"])
    return parent is not None and not explicit_fork(row, include_reset=True) and parent["end_reason"] == END_REASON_COMPRESSION


def _lineage(conn: psycopg.Connection, session_id: str) -> tuple[str, ...]:
    session = _row(conn, session_id)
    if session is None:
        return ()
    if explicit_fork(session):
        return (session_id,)
    root, ancestors = session, {session["id"]}
    while _continues(conn, root):
        parent = _row(conn, root["parent_session_id"])
        if parent is None or parent["id"] in ancestors:
            break
        root = parent
        ancestors.add(root["id"])
    walked, current = [root["id"]], root
    while current["end_reason"] == END_REASON_COMPRESSION:
        children = rows(conn, "SELECT id FROM sessions WHERE parent_session_id = %s ORDER BY started_at, id", (current["id"],))
        candidates = [_row(conn, child["id"]) for child in children]
        following = next((found for found in candidates if found is not None and _continues(conn, found)), None)
        if following is None or following["id"] in walked:
            break
        walked.append(following["id"])
        current = following
    return tuple(walked) if session_id in walked else (session_id,)


def _tool_root(conn: psycopg.Connection, session_id: str) -> str:
    row, seen = _row(conn, session_id), {session_id}
    while row is not None and row["source"] == "tool" and (parent_id := row["parent_session_id"]) not in seen:
        parent = _row(conn, parent_id)
        if parent is None or parent["source"] != "tool" or not _continues(conn, {**row, "source": None}):
            break
        seen.add(parent_id)
        row = parent
    return row["id"] if row is not None else session_id


def _delegate_seeds(conn: psycopg.Connection, session_id: str) -> list[str]:
    seeds: list[str] = []
    current: Optional[str] = session_id
    while current and current not in seeds and len(seeds) < _WALK_NODES:
        row = _row(conn, current)
        config = parse_model_config(row["model_config"]) if row is not None else {}
        if config.get("_delegate_from"):
            break
        seeds.append(current)
        if row is None or config.get("_branched_from"):
            break
        current = row["parent_session_id"]
    return seeds


class LineageWalks:
    """Lineage walks over the bound profile's ``sessions`` rows."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def chain(self, session_id: SessionId) -> tuple[SessionId, ...]:
        if not session_id:
            return ()
        with translated(), self._store.connection() as conn:
            return ids_of(chain_ids(conn, session_id))

    def tip(self, session_id: SessionId) -> SessionId:
        walked = self.chain(session_id)
        return walked[-1] if walked else session_id

    def lineage(self, session_id: SessionId) -> tuple[SessionId, ...]:
        with translated(), self._store.connection() as conn:
            return ids_of(_lineage(conn, session_id))

    def conversation_root(self, session_id: SessionId) -> SessionId:
        with translated(), self._store.connection() as conn:
            walked: list[str] = []
            current: Optional[str] = session_id
            while current and current not in walked and len(walked) < _WALK_NODES:
                walked.append(current)
                row = _row(conn, current)
                if row is None:
                    break
                current = row["parent_session_id"]
        return SessionId(walked[-1]) if walked else session_id

    def tool_rotation_root(self, session_id: SessionId) -> SessionId:
        with translated(), self._store.connection() as conn:
            return SessionId(_tool_root(conn, session_id))

    def is_fork_child(self, session_id: SessionId) -> bool:
        with translated(), self._store.connection() as conn:
            row = _row(conn, session_id)
        return row is not None and explicit_fork(row)

    def is_compression_child(self, child: SessionRecord) -> bool:
        edge = {"source": child.source, "model_config": dict(child.model_config), "parent_session_id": child.parent_session_id}
        with translated(), self._store.connection() as conn:
            return _continues(conn, edge)

    def resolve_resume_target(self, session_id: SessionId) -> SessionId:
        if not session_id:
            return session_id
        tip = str(self.tip(session_id))
        current, best, seen = tip, None, {tip}
        try:
            with translated(), self._store.connection() as conn:
                for _ in range(_RESUME_DEPTH):
                    if conn.execute("SELECT 1 FROM messages WHERE session_id = %s LIMIT 1", (current,)).fetchone() is not None:
                        best = current
                    child = conn.execute(_DESCENT_SQL, (current,)).fetchone()
                    if child is None or child[0] in seen:
                        break
                    current = child[0]
                    seen.add(current)
        except Exception:  # health: allow BLE001 -- the contract: a failed lookup resumes the id resolved so far
            return SessionId(best if best is not None else tip)
        return SessionId(best if best is not None else tip)

    def resume_lineage_ids(self, session_id: SessionId) -> tuple[SessionId, ...]:
        with translated(), self._store.connection() as conn:
            return ids_of(resume_lineage(conn, session_id))

    def delegated_child_lineage_ids(self, session_id: SessionId) -> tuple[SessionId, ...]:
        with translated(), self._store.connection() as conn:
            row = _row(conn, session_id)
            if row is None or not parse_model_config(row["model_config"]).get("_delegate_from"):
                return (session_id,)
            return ids_of(resume_lineage(conn, session_id))

    def delegate_descendant_ids(self, session_id: SessionId) -> tuple[SessionId, ...]:
        with translated(), self._store.connection() as conn:
            found: list[str] = []
            frontier = _delegate_seeds(conn, session_id)
            while frontier:
                children = [child for child in _delegate_children(conn, frontier) if child not in found]
                segments = [segment for child in children for segment in chain_ids(conn, child)]
                frontier = [segment for segment in dict.fromkeys(segments) if segment not in found]
                found.extend(frontier)
        return ids_of(found)

    def current_segments(self, session_ids: Sequence[SessionId]) -> Mapping[SessionId, SessionId]:
        wanted = list(dict.fromkeys(str(sid) for sid in session_ids))
        with translated(), self._store.connection() as conn:
            ended = {row["id"]: row["end_reason"] for row in rows(conn, "SELECT id, end_reason FROM sessions WHERE id = ANY(%s)", (wanted,))}
            receipts = dict(conn.execute("SELECT key, value FROM state_meta WHERE key = ANY(%s)",
                                         ([POLICY_PREFIX + sid for sid in wanted],)).fetchall())
            current: dict[SessionId, SessionId] = {}
            for sid in wanted:
                if sid not in ended:
                    continue
                entry = _receipt_entry(receipts.get(POLICY_PREFIX + sid))
                tip = chain_ids(conn, sid)[-1] if ended[sid] == END_REASON_COMPRESSION else sid
                current[SessionId(sid)] = SessionId(entry or tip)
        return current

    def ancestor_display_prefix(self, session_id: SessionId) -> tuple[ConversationMessage, ...]:
        with translated(), self._store.connection() as conn:
            ids = resume_lineage(conn, session_id)
            if len(ids) <= 1:
                return ()
            pairs = dedupe_display(rows_of.load(conn, ids))
        ancestors = {row.id for sid, row in pairs if sid != str(session_id)}
        if not ancestors:
            return ()
        dicts = conversation_dicts([row for _sid, row in pairs], include_lineage=True, repair_alternation=False, include_row_ids=True,
                                   include_summary_markers=False)
        return tuple(ConversationMessage.from_openai_message({k: v for k, v in message.items() if k != "_row_id"})
                     for message in dicts if message.get("_row_id") in ancestors)


def _receipt_entry(raw: Optional[str]) -> Optional[str]:
    """The physical segment a local receipt's entry names; ``None`` for a missing, malformed or entry-less receipt."""
    try:
        entry = json.loads(raw)["entry"]["session_id"] if raw else None
    except (KeyError, TypeError, ValueError):
        return None
    return entry if isinstance(entry, str) and entry else None
