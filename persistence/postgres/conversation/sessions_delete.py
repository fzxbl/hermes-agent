"""Deletion for the Postgres session repository (``SessionDeletion``): the delete verbs and what each one takes with it.

A delete removes the session with its local lineage and its recursive delegate children, orphans every other child, and
publishes the retirement fence (``_retirement.retire_sessions``) in the same transaction, so a deleted id is never
creatable again. A target with live ledger work refuses with ``session_busy`` (unknown work: ``UnknownExecution``).
"""

from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence

import psycopg

from persistence import SessionId, SessionWriteGuarded
from persistence.conversation.messages import TranscriptRead, TranscriptView
from persistence.conversation.sessions import DeleteManyOutcome

from .._backend import PostgresStore
from .._errors import translated
from . import _retirement
from ._common import CHAIN_CAP, CONTINUATION_EDGE, ids_of, lock_ids, marker, touch_prompts
from ._guards import guarded_ids

__all__ = ["SessionDeletion"]

_EMPTY_SESSION = ("message_count = 0 AND ended_at IS NOT NULL AND archived = 0 AND NOT EXISTS ("
                  "SELECT 1 FROM messages WHERE messages.session_id = sessions.id)")
_DELEGATE_CHILDREN_SQL = (
    f"SELECT id FROM sessions WHERE {marker('model_config', '_delegate_from')} = ANY(%s) "
    f"OR (parent_session_id = ANY(%s) AND {marker('model_config', '_delegate_from')} IS NOT NULL)")
_FORWARD_SQL = ("SELECT child.id FROM sessions parent JOIN sessions child ON child.parent_session_id = parent.id "
                "WHERE parent.id = ANY(%s) AND parent.end_reason = 'compression' AND " + CONTINUATION_EDGE.format(c="child"))
_BACKWARD_SQL = ("SELECT parent.id FROM sessions child JOIN sessions parent ON parent.id = child.parent_session_id "
                 "WHERE child.id = ANY(%s) AND parent.end_reason = 'compression' AND " + CONTINUATION_EDGE.format(c="child"))


def _delegate_children(conn: psycopg.Connection, parent_ids: Sequence[str]) -> list[str]:
    """The delegate-subagent ids (the ``_delegate_from`` marker, walked recursively) that cascade with ``parent_ids``.
    Untagged children stay orphaned, not deleted; the parents are never returned, even when a marker chain loops back."""
    seeds = {sid for sid in parent_ids if sid}
    found, frontier = set(seeds), list(seeds)
    while frontier:
        step = [row[0] for row in conn.execute(_DELEGATE_CHILDREN_SQL, (frontier, frontier)).fetchall()]
        frontier = [sid for sid in dict.fromkeys(step) if sid not in found]
        found.update(frontier)
    return [sid for sid in found if sid not in seeds]


def _expand_compression_lineage(conn: psycopg.Connection, session_ids: Sequence[str]) -> list[str]:
    """Every member of the compression chains of ``session_ids``, walked in both directions over the continuation edge
    (stale sibling continuations included, which would otherwise be orphaned into new top-level rows), then every
    segment of a local conversation. Branch, reset and delegate children are not pulled in."""
    seen, frontier = set(session_ids), list(session_ids)
    for _ in range(CHAIN_CAP):
        if not frontier:
            break
        reached = [row[0] for sql in (_FORWARD_SQL, _BACKWARD_SQL) for row in conn.execute(sql, (frontier,)).fetchall()]
        frontier = [sid for sid in dict.fromkeys(reached) if sid not in seen]
        seen.update(frontier)
    for sid in list(seen):
        seen.update(_retirement.local_conversation_ids(conn, sid))
    return list(seen)


def _remove_rows(conn: psycopg.Connection, ids: Sequence[str]) -> None:
    """Orphan the children of ``ids`` (the foreign key), then delete their transcripts and the rows."""
    conn.execute("UPDATE sessions SET parent_session_id = NULL WHERE parent_session_id = ANY(%s)", (list(ids),))
    conn.execute("DELETE FROM messages WHERE session_id = ANY(%s)", (list(ids),))
    conn.execute("DELETE FROM sessions WHERE id = ANY(%s)", (list(ids),))


class SessionDeletion:
    """The delete verbs and the reads that say what one would take."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def _cascade(self, conn: psycopg.Connection, scope: Sequence[str], media_root: str) -> list[str]:
        """Retire and delete ``scope`` with its delegate children; returns the delegate ids removed."""
        delegates = _delegate_children(conn, scope)
        lock_ids(conn, [*scope, *delegates])
        _retirement.retire_sessions(conn, scope, media_root=media_root)
        _retirement.retire_sessions(conn, delegates, media_root=media_root)
        _remove_rows(conn, [*scope, *delegates])
        touch_prompts(conn)
        return delegates

    def _display_unchanged(self, session_id: str, expected: Sequence[Mapping[str, Any]]) -> bool:
        """``expected_display``'s per-session check: the session's display view reads exactly ``expected`` in wire shape."""
        current = self._store.messages.read_transcript(SessionId(session_id), TranscriptRead(view=TranscriptView.DISPLAY))
        return [row.as_wire_row() for row in current] == [dict(row) for row in expected]

    def delete(self, session_id: SessionId, *, expected_ids: Optional[Sequence[SessionId]] = None,
               expected_display: Optional[Mapping[SessionId, Sequence[Mapping[str, Any]]]] = None,
               refuse_guarded: bool = False, include_compression_chain: bool = False, media_root: str) -> tuple[SessionId, ...]:
        if include_compression_chain:  # the chain variant takes the bulk path, where a guarded root is kept rather than refused
            outcome = self.delete_many([session_id], skip_guarded=refuse_guarded, include_compression_chain=True, media_root=media_root)
            return outcome.removed_ids if outcome.deleted else ()
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            if conn.execute("SELECT 1 FROM sessions WHERE id = %s FOR UPDATE", (session_id,)).fetchone() is None:
                return ()
            scope = _retirement.owned_lineage_ids(conn, session_id)
            delegates = _delegate_children(conn, scope)
            if refuse_guarded and guarded_ids(conn, [*scope, *delegates]):
                raise SessionWriteGuarded(session_id, f"session '{session_id}' (or a delegate child) has an active turn lease or compression lock")
            if expected_ids is not None and set(expected_ids) != {*scope, *delegates}:
                return ()
            if expected_display is not None:
                conn.execute("SELECT 1 FROM sessions WHERE id = ANY(%s) FOR UPDATE", ([*scope, *delegates],)).fetchall()
                if not all(self._display_unchanged(sid, rows) for sid, rows in expected_display.items()):
                    return ()
            removed = self._cascade(conn, scope, media_root)
        return ids_of([session_id, *sorted(set(scope) - {session_id}), *sorted(removed)])

    def delete_many(self, session_ids: Sequence[SessionId], *, skip_guarded: bool = False,
                    include_compression_chain: bool = False, media_root: str) -> DeleteManyOutcome:
        unique = list(dict.fromkeys(sid for sid in session_ids or () if isinstance(sid, str) and sid))
        if not unique:
            return DeleteManyOutcome(deleted=0, skipped_guarded=(), removed_ids=())
        with translated(), self._store.connection() as conn:
            lock_ids(conn, unique)
            existing = [row[0] for row in conn.execute("SELECT id FROM sessions WHERE id = ANY(%s)", (unique,)).fetchall()]
            if not existing:
                return DeleteManyOutcome(deleted=0, skipped_guarded=(), removed_ids=())

            def expand(ids: Sequence[str]) -> list[str]:
                if include_compression_chain:
                    return _expand_compression_lineage(conn, ids)
                return list(dict.fromkeys(member for sid in ids for member in _retirement.owned_lineage_ids(conn, sid)))

            def members(sid: str) -> list[str]:
                lineage = expand([sid])
                return [*lineage, *_delegate_children(conn, lineage)]
            skipped: list[str] = []
            if skip_guarded:  # a root is kept when it, its lineage or a delegate child the cascade takes holds a live lease
                skipped = sorted(sid for sid in existing if guarded_ids(conn, members(sid)))
                existing = [sid for sid in existing if sid not in skipped]
            if not existing:
                return DeleteManyOutcome(deleted=0, skipped_guarded=ids_of(skipped), removed_ids=())
            expanded = expand(existing)
            delegates = self._cascade(conn, expanded, media_root)
        # The count is the ids the caller asked for, not the expanded chain links.
        return DeleteManyOutcome(deleted=len(existing), skipped_guarded=ids_of(skipped),
                                 removed_ids=ids_of(dict.fromkeys([*expanded, *delegates])))

    def delete_if_empty(self, session_id: SessionId, *, media_root: str) -> tuple[SessionId, ...]:
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            if guarded_ids(conn, [session_id]) or _retirement.owned_lineage_ids(conn, session_id) != [session_id]:
                return ()  # an empty reset tip is still its conversation's current target
            if conn.execute(
                    "SELECT 1 FROM sessions WHERE id = %s AND title IS NULL AND NOT EXISTS (SELECT 1 FROM messages "
                    "WHERE messages.session_id = sessions.id) AND NOT EXISTS (SELECT 1 FROM sessions child "
                    "WHERE child.parent_session_id = sessions.id) FOR UPDATE", (session_id,)).fetchone() is None:
                return ()
            # Housekeeping, not a user delete: its fence ages out at the horizon (an untitled row is never a Bot Chat).
            _retirement.retire_sessions(conn, [session_id], expiring=[session_id], media_root=media_root)
            conn.execute("DELETE FROM sessions WHERE id = %s", (session_id,))
            touch_prompts(conn)
        return (session_id,)

    def delete_empty(self, *, media_root: str) -> tuple[SessionId, ...]:
        with translated(), self._store.connection() as conn:
            candidates = sorted(row[0] for row in conn.execute(f"SELECT id FROM sessions WHERE {_EMPTY_SESSION}").fetchall())
            lock_ids(conn, candidates)
            removable = _retirement.retire_prunable(conn, candidates, media_root=media_root)
            if removable:
                _remove_rows(conn, removable)
                touch_prompts(conn)
        return ids_of(removable)

    def discard_unadmitted(self, session_id: SessionId, *, media_root: str) -> tuple[SessionId, ...]:
        """Remove a row nobody was admitted against without retiring its id; a row with an admission is a real session and
        takes the fenced :meth:`delete` instead."""
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            if conn.execute("SELECT 1 FROM session_admissions WHERE target_session_id = %s LIMIT 1", (session_id,)).fetchone() is None:
                conn.execute("DELETE FROM messages WHERE session_id = %s", (session_id,))
                removed = conn.execute("DELETE FROM sessions WHERE id = %s", (session_id,)).rowcount
                return (session_id,) if removed else ()
        return self.delete(session_id, media_root=media_root)

    # ── reads ──

    def delete_targets(self, session_id: SessionId) -> tuple[SessionId, ...]:
        with translated(), self._store.connection() as conn:
            if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,)).fetchone() is None:
                return ()
            scope = _retirement.owned_lineage_ids(conn, session_id)
            delegates = _delegate_children(conn, scope)
        return ids_of([session_id, *sorted(set(scope) - {session_id}), *sorted(delegates)])

    def is_empty_candidate(self, session_id: SessionId) -> bool:
        with translated(), self._store.connection() as conn:
            return conn.execute(
                "SELECT 1 FROM sessions WHERE id = %s AND title IS NULL AND NOT EXISTS (SELECT 1 FROM messages "
                "WHERE messages.session_id = sessions.id) AND NOT EXISTS (SELECT 1 FROM sessions child "
                "WHERE child.parent_session_id = sessions.id)", (session_id,)).fetchone() is not None

    def count_empty(self) -> int:
        with translated(), self._store.connection() as conn:
            return int(conn.execute(f"SELECT COUNT(*) FROM sessions WHERE {_EMPTY_SESSION}").fetchone()[0])
