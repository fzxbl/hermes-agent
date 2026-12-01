"""The small verbs of ``SessionMaintenance`` on Postgres: backend heartbeats, the export bound, the session projection digest
and the retained-worktree reads. The two worktree reads and the digest only read."""

from __future__ import annotations

import hashlib
import os
import time
from pathlib import Path
from typing import Callable, Optional

from persistence.core.errors import ExportTooLarge
from persistence.core.identity import SessionId
from persistence.housekeeping.maintenance import SESSION_PROJECTION_FIELDS, TreeServeFacts

from .._backend import PostgresStore
from .._errors import translated

__all__ = ["Probes"]

# Whether a tree still serves a session: the gateway's own records that it will still act in a session after its last viewer
# quit (an active /loop, /heartbeat or /goal row, status ``active`` when the field is absent or the value is not JSON), or a
# row no viewer close ended.
_SERVES_SQL = (
    "(s.ended_at IS NULL OR EXISTS (SELECT 1 FROM state_meta m WHERE m.key IN ('loop:' || s.id, 'heartbeat:' || s.id, 'goal:' || s.id) "
    "AND COALESCE(cfg_marker(m.value, 'status'), 'active') = 'active'))")
_PENDING_SQL = "EXISTS (SELECT 1 FROM session_admissions a WHERE a.target_session_id = s.id AND a.status <> 'terminal')"


def _key(value: object) -> str:
    return os.path.normcase(str(value)).replace("\\", "/").rstrip("/")


def _inside_tree(worktree_path: str) -> Callable[[Optional[str]], bool]:
    """``inside(cwd)``: ``cwd`` is the tree or under it (native path identity: the tree's own spelling and its resolved one)."""
    roots = {_key(Path(worktree_path)), _key(Path(worktree_path).resolve())}

    def inside(cwd: Optional[str]) -> bool:
        return bool(cwd) and any(_key(cwd) == root or _key(cwd).startswith(root + "/") for root in roots)
    return inside


def _tree_rows(conn, worktree_path: str, extra: str) -> list[tuple]:
    """``(id, cwd, chat_id, extra)`` of every row whose cwd may sit in the tree: a prefix superset the caller narrows by the
    native path identity."""
    roots = sorted({_key(Path(worktree_path)), _key(Path(worktree_path).resolve())})
    return conn.execute(
        f"SELECT s.id, s.cwd, s.chat_id, {extra} FROM sessions s WHERE s.cwd IS NOT NULL "
        "AND EXISTS (SELECT 1 FROM unnest(%s::text[]) r WHERE starts_with(replace(s.cwd, '\\', '/'), r))", (roots,)).fetchall()


class Probes:
    """Heartbeat, export-bound, digest and worktree verbs of the bound profile."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def register_backend_heartbeat(self, *, backend_id: str, pid: int, started_at: float, last_heartbeat: Optional[float] = None,
                                   profile: str = "", host: str = "") -> None:
        if not backend_id:
            return
        stamp = time.time() if last_heartbeat is None else float(last_heartbeat)
        with translated(), self._store.connection() as conn:
            conn.execute(
                "INSERT INTO gateway_heartbeats (backend_id, pid, started_at, last_heartbeat, profile, host) VALUES (%s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (backend_id) DO UPDATE SET pid = EXCLUDED.pid, started_at = EXCLUDED.started_at, "
                "last_heartbeat = EXCLUDED.last_heartbeat, profile = EXCLUDED.profile, host = EXCLUDED.host",
                (str(backend_id), int(pid), float(started_at), stamp, str(profile), str(host)))

    def clear_backend_heartbeat(self, backend_id: str) -> bool:
        if not backend_id:
            return False
        with translated(), self._store.connection() as conn:
            return conn.execute("DELETE FROM gateway_heartbeats WHERE backend_id = %s", (str(backend_id),)).rowcount > 0

    def assert_export_safe(self, session_id: SessionId, max_messages: int) -> int:
        if max_messages < 0:
            raise ValueError("max_messages must be non-negative")
        if max_messages == 0:
            return 0
        with translated(), self._store.connection() as conn:
            count = int(conn.execute("SELECT COUNT(*) FROM (SELECT 1 FROM messages WHERE session_id = %s LIMIT %s) counted",
                                     (session_id, max_messages + 1)).fetchone()[0])
        if count > max_messages:
            raise ExportTooLarge(session_id, count, max_messages)
        return count

    def session_projection_digest(self, *, busy_timeout_s: float = 0.05) -> Optional[tuple[tuple[str, ...], bytes]]:
        # Postgres reads never wait on a writer, so the bound a lock-waiting store needs has nothing to bound here.
        with translated(), self._store.connection() as conn:
            available = {row[0] for row in conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'sessions'").fetchall()}
            fields = tuple(field for field in SESSION_PROJECTION_FIELDS if field in available)
            if not fields:
                return None
            digest = hashlib.blake2b(digest_size=16)
            for row in conn.execute(f"SELECT {', '.join(fields)} FROM sessions ORDER BY id"):
                digest.update(repr(tuple(row)).encode("utf-8", "backslashreplace"))
                digest.update(b"\0")
            return fields, digest.digest()

    def retained_tree_is_live(self, worktree_path: str, *, pending_only: bool = False) -> bool:
        inside = _inside_tree(worktree_path)
        live = _PENDING_SQL if pending_only else f"(s.message_count > 0 OR {_PENDING_SQL})"
        with translated(), self._store.connection() as conn:
            return any(inside(row[1]) for row in _tree_rows(conn, worktree_path, live) if row[3])

    def tree_served_sessions(self, worktree_path: str) -> TreeServeFacts:
        inside = _inside_tree(worktree_path)
        with translated(), self._store.connection() as conn:
            rows = [row for row in _tree_rows(conn, worktree_path, _SERVES_SQL) if inside(row[1])]
        if any(row[3] for row in rows):
            return TreeServeFacts(served=True)
        return TreeServeFacts(served=False, chat_ids=frozenset(row[2] for row in rows if row[2] is not None))
