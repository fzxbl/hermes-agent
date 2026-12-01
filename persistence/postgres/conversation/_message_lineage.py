"""The session chains the message repository reads rows across: the verified compression lineage a display resume loads and the
parents a detached result is searched through."""

from __future__ import annotations

from typing import Any, Optional

import psycopg

from persistence.conversation.sessions import END_REASON_COMPRESSION

from ._common import explicit_fork, one

__all__ = ["compression_ancestors", "resume_lineage"]

_SESSION_SQL = "SELECT id, parent_session_id, source, model_config, end_reason FROM sessions WHERE id = %s"
_HOP_CAP = 100


def _parent(conn: psycopg.Connection, row: dict[str, Any]) -> Optional[dict[str, Any]]:
    parent_id = row["parent_session_id"]
    return one(conn, _SESSION_SQL, (parent_id,)) if parent_id else None


def resume_lineage(conn: psycopg.Connection, session_id: str) -> list[str]:
    """The sessions a display resume reads, root first: the session and its verified compression ancestors (each hop's parent
    ended by compression and the child no fork of it), or the session alone for a fork child or an unknown id."""
    row = one(conn, _SESSION_SQL, (session_id,))
    if row is None or explicit_fork(row):
        return [session_id]
    chain = [session_id]
    while len(chain) < _HOP_CAP and not explicit_fork(row, include_reset=True):
        parent = _parent(conn, row)
        if parent is None or parent["end_reason"] != END_REASON_COMPRESSION or parent["id"] in chain:
            break
        chain.append(parent["id"])
        row = parent
    return chain[::-1]


def compression_ancestors(conn: psycopg.Connection, session_id: str) -> list[str]:
    """The session plus its parents followed only across parents ended by compression, cycle-safe."""
    chain = [session_id]
    row = one(conn, _SESSION_SQL, (session_id,))
    while row is not None:
        parent = _parent(conn, row)
        if parent is None or parent["end_reason"] != END_REASON_COMPRESSION or parent["id"] in chain:
            break
        chain.append(parent["id"])
        row = parent
    return chain
