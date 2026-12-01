"""The ``messages`` table of the Postgres backend, read and written as ``StoredRow`` lists.

The sqlite store keeps four derived facts with triggers; this backend has none, so the writes here maintain them inside the
caller's transaction:

- ``message_uid``: minted at insert for a row that names none (``insert_rows``).
- ``display_identity`` and ``display_order``: an insert takes the identity of its display key and the slot of the first visible
  row sharing it (else its own id); every write that changes visibility or identity re-folds the session with ``sync_display``.
- ``transcript_revision``: ``bump_revision`` moves it once per in-place rewrite of a row's payload; a visibility change or an
  insert never moves it.
- ``message_count`` and ``tool_call_count``: ``bump_counters`` after an insert, ``recount`` as an absolute set over the active rows.
"""

from __future__ import annotations

import time
from dataclasses import replace
from typing import Any, Iterable, Optional, Sequence

import psycopg

from hermes_cli.timefmt import coerce_epoch
from persistence import RowVisibility
from persistence.conversation.messages import NewMessage
from session_rules import turns

from ._common import placeholders, rows
from ._message_codec import (
    COLUMNS, StoredRow, from_columns, payload, stamp_tool_call_uids, to_values, visibility_flags,
)
from ._message_display import display_identity, display_key, model_only, reconcile

__all__ = [
    "bump_counters",
    "bump_revision",
    "clone_rows",
    "delete_session_rows",
    "insert_rows",
    "insert_twin",
    "load",
    "load_row",
    "load_session",
    "recount",
    "set_visibility",
    "sync_display",
    "write_row",
]

_INSERT_SQL = (f"INSERT INTO messages (session_id, {', '.join(COLUMNS)}, display_identity) "
               f"VALUES ({placeholders(len(COLUMNS) + 2)}) RETURNING id")
_PEER_SLOT_SQL = (
    "SELECT display_order FROM messages WHERE session_id = %s AND id <> %s AND (active = 1 OR compacted = 1) "
    "AND display_identity = %s AND display_order IS NOT NULL ORDER BY display_order LIMIT 1")
_CARRIER_FIRST_SQL = (
    "SELECT display_identity FROM messages WHERE session_id = %s AND message_uid = %s AND _compressed_summary = 0 "
    "AND (active = 1 OR compacted = 1) AND display_identity IS NOT NULL ORDER BY id LIMIT 1")
_WRITE_SQL = (f"UPDATE messages SET {', '.join(f'{column} = %s' for column in COLUMNS)}, display_identity = %s, display_order = %s "
              "WHERE id = %s")
_RECOUNT_SQL = (
    "UPDATE sessions SET message_count = (SELECT COUNT(*) FROM messages WHERE session_id = %(s)s AND active = 1), "
    "tool_call_count = (SELECT COALESCE(SUM(jsonb_array_length(tool_calls::jsonb)), 0) FROM messages "
    "WHERE session_id = %(s)s AND active = 1 AND tool_calls IS NOT NULL) WHERE id = %(s)s")


# ── reads ──


def load(conn: psycopg.Connection, session_ids: Sequence[str], clause: str = "", params: Sequence[Any] = ()) -> list[tuple[str, StoredRow]]:
    """Every stored row of ``session_ids`` (narrowed by ``clause``) as ``(session_id, row)`` in id order."""
    found = rows(conn, f"SELECT * FROM messages WHERE session_id = ANY(%s){clause} ORDER BY id",
                 (list(dict.fromkeys(session_ids)), *params))
    return [(cells["session_id"], from_columns(cells)) for cells in found]


def load_session(conn: psycopg.Connection, session_id: str) -> list[StoredRow]:
    return [row for _sid, row in load(conn, [session_id])]


def load_row(conn: psycopg.Connection, session_id: str, message_id: int) -> Optional[StoredRow]:
    """One row of the session by id, any visibility."""
    found = rows(conn, "SELECT * FROM messages WHERE session_id = %s AND id = %s", (session_id, int(message_id)))
    return from_columns(found[0]) if found else None


# ── inserts ──


def _insert_identity(conn: psycopg.Connection, session_id: str, row: StoredRow) -> bytes:
    """The display identity of a fresh row: a compaction carrier folds into the first visible row of its uid."""
    identity = display_identity(display_key(row))
    uid = row.message.message_uid
    if row.message.compressed_summary and uid:
        first = conn.execute(_CARRIER_FIRST_SQL, (session_id, uid)).fetchone()
        if first is not None:
            return bytes(first[0])
    return identity


def _insert_row(conn: psycopg.Connection, session_id: str, message: NewMessage, visibility: RowVisibility) -> StoredRow:
    row = StoredRow(id=0, message=message, visibility=visibility)
    row.display_identity = _insert_identity(conn, session_id, row)
    cells = conn.execute(_INSERT_SQL, (session_id, *to_values(message, visibility), row.display_identity)).fetchone()
    row.id = int(cells[0])
    peer = None if model_only(row) or visibility is RowVisibility.REWOUND else conn.execute(
        _PEER_SLOT_SQL, (session_id, row.id, row.display_identity)).fetchone()
    row.display_slot = int(peer[0]) if peer else row.id
    conn.execute("UPDATE messages SET display_order = %s WHERE id = %s", (row.display_slot, row.id))
    return row


def insert_rows(conn: psycopg.Connection, session_id: str, messages: Sequence[NewMessage], *, keep_reasoning: Optional[bool] = None,
                now: Optional[float] = None) -> list[StoredRow]:
    """Insert ``messages`` as fresh active rows and count them on the session: a missing or invalid timestamp takes the clock, kept
    strictly increasing across the batch; a missing ``message_uid`` is minted; reasoning is kept on assistant rows unless
    ``keep_reasoning`` says otherwise."""
    now_ts = time.time() if now is None else now
    index: dict[str, str] = {}
    inserted: list[StoredRow] = []
    for message in messages:
        stamp = coerce_epoch(message.timestamp, field="message timestamp") if message.timestamp is not None else None
        stamp = now_ts if stamp is None else (0.0 if stamp == 0.0 else stamp)
        keep = message.role == "assistant" if keep_reasoning is None else keep_reasoning
        stored = replace(payload(message, keep_reasoning=keep), timestamp=stamp, message_uid=message.message_uid or str(turns.mint_uid()))
        inserted.append(_insert_row(conn, session_id, stamp_tool_call_uids(stored, index), RowVisibility.ACTIVE))
        now_ts = max(now_ts, stamp) + 1e-6
    bump_counters(conn, session_id, inserted)
    return inserted


def clone_rows(conn: psycopg.Connection, session_id: str, originals: Iterable[StoredRow]) -> list[StoredRow]:
    """Column clones of ``originals`` as fresh active rows: the payload byte-exact, a new id."""
    clones = [_insert_row(conn, session_id, row.message, RowVisibility.ACTIVE) for row in originals]
    bump_counters(conn, session_id, clones)
    return clones


# ── updates and counters ──


def write_row(conn: psycopg.Connection, row: StoredRow) -> None:
    """Write every column of one existing row (payload, visibility and display columns)."""
    conn.execute(_WRITE_SQL, (*to_values(row.message, row.visibility), row.display_identity, row.display_slot, row.id))


def set_visibility(conn: psycopg.Connection, changed: Iterable[StoredRow]) -> None:
    for row in changed:
        active, compacted = visibility_flags(row.visibility)
        conn.execute("UPDATE messages SET active = %s, compacted = %s WHERE id = %s", (active, compacted, row.id))


def sync_display(conn: psycopg.Connection, session_id: str) -> None:
    """Re-fold the display identity and order of one session after a write that changed visibility or identity."""
    session_rows = load_session(conn, session_id)
    for row in reconcile(session_rows):
        conn.execute("UPDATE messages SET display_identity = %s, display_order = %s WHERE id = %s",
                     (row.display_identity, row.display_slot, row.id))


def bump_revision(conn: psycopg.Connection, session_id: str) -> None:
    """An in-place rewrite of a row's payload moves the owning session's ``transcript_revision``."""
    conn.execute("UPDATE sessions SET transcript_revision = transcript_revision + 1 WHERE id = %s", (session_id,))


def bump_counters(conn: psycopg.Connection, session_id: str, inserted: Sequence[StoredRow]) -> None:
    if not inserted:
        return
    calls = sum(len(row.message.tool_calls) for row in inserted)
    conn.execute("UPDATE sessions SET message_count = COALESCE(message_count, 0) + %s, "
                 "tool_call_count = COALESCE(tool_call_count, 0) + %s WHERE id = %s", (len(inserted), calls, session_id))


def recount(conn: psycopg.Connection, session_id: str) -> None:
    """The store's absolute counter SET over the rows left active."""
    conn.execute(_RECOUNT_SQL, {"s": session_id})


def delete_session_rows(conn: psycopg.Connection, session_id: str, *, active_only: bool = False) -> None:
    conn.execute(f"DELETE FROM messages WHERE session_id = %s{' AND active = 1' if active_only else ''}", (session_id,))


def insert_twin(conn: psycopg.Connection, session_id: str, message: NewMessage, slot: Optional[int], identity: Optional[bytes]) -> StoredRow:
    """An archived copy of a row an in-place prune rewrote: it keeps the old body, display identity and slot, and is not counted."""
    row = StoredRow(id=0, message=message, visibility=RowVisibility.COMPACTION_ARCHIVED, display_slot=slot, display_identity=identity)
    row.id = int(conn.execute(_INSERT_SQL, (session_id, *to_values(message, row.visibility), identity)).fetchone()[0])
    conn.execute("UPDATE messages SET display_order = %s WHERE id = %s", (slot if slot is not None else row.id, row.id))
    return row
