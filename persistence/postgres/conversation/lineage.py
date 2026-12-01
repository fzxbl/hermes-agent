"""``LineageRepository`` on Postgres: the compression chain walks, the compression write side and the durable compressor counters.

The walks live in ``lineage_walks`` and the write side in ``lineage_publish``; the counters are here. The repository class forwards
each verb to the collaborator that owns it. Every verb runs on a pooled connection with ``search_path`` pinned to the profile
schema, inside ``translated``. Counter and flag columns are ``bigint``: values are bound as ``int``.
"""

from __future__ import annotations

from typing import Any, Optional

from persistence import SessionId

from .._backend import PostgresStore, register_repository
from .._errors import translated
from .lineage_publish import LineagePublish
from .lineage_walks import LineageWalks

__all__ = ["PostgresLineageRepository"]

_OWNERS: dict[str, tuple[str, ...]] = {
    "_walks": (
        "chain", "tip", "lineage", "conversation_root", "tool_rotation_root", "is_fork_child", "is_compression_child",
        "resolve_resume_target", "resume_lineage_ids", "delegated_child_lineage_ids", "delegate_descendant_ids", "current_segments",
        "ancestor_display_prefix"),
    "_publish": (
        "publish_compression_child", "reopen_orphaned_compression", "finalize_orphaned_compression_children",
        "stamp_legacy_compression_chains"),
}
# The clamped integer counters: the verb prefix names the column.
_COUNTERS = ("compression_fallback_streak", "compression_ineffective_count", "compression_overload_streak")


def _forward(owner: str, name: str) -> Any:
    def verb(self: PostgresLineageRepository, *args: Any, **kwargs: Any) -> Any:
        return getattr(getattr(self, owner), name)(*args, **kwargs)
    verb.__name__ = name
    return verb


def _counter_verbs(column: str) -> tuple[Any, Any]:
    def read(self: PostgresLineageRepository, session_id: SessionId) -> int:
        with translated(), self._store.connection() as conn:
            row = conn.execute(f"SELECT {column} FROM sessions WHERE id = %s", (session_id,)).fetchone() if session_id else None
        return 0 if row is None else max(0, int(row[0] or 0))

    def write(self: PostgresLineageRepository, session_id: SessionId, value: int) -> None:
        if session_id:
            with translated(), self._store.connection() as conn:
                conn.execute(f"UPDATE sessions SET {column} = %s WHERE id = %s", (max(0, int(value)), session_id))
    read.__name__, write.__name__ = column, f"set_{column}"
    return read, write


class PostgresLineageRepository:
    """Lineage walks, the compression write side and the compressor counters of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store
        self._walks = LineageWalks(store)
        self._publish = LineagePublish(store)

    def increment_compression_overload_streak(self, session_id: SessionId) -> Optional[int]:
        if not session_id:
            return None
        with translated(), self._store.connection() as conn:
            row = conn.execute("UPDATE sessions SET compression_overload_streak = compression_overload_streak + 1 "
                               "WHERE id = %s RETURNING compression_overload_streak", (session_id,)).fetchone()
        return None if row is None else int(row[0])

    def compression_recovery_deadline(self, session_id: SessionId) -> float:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT compression_recovery_deadline FROM sessions WHERE id = %s", (session_id,)).fetchone() if session_id else None
        return 0.0 if row is None else max(0.0, float(row[0] or 0.0))

    def set_compression_recovery_deadline(self, session_id: SessionId, deadline: Optional[float]) -> None:
        try:
            normalized = max(0.0, float(deadline or 0.0))
        except (TypeError, ValueError):
            normalized = 0.0
        if session_id:
            with translated(), self._store.connection() as conn:
                conn.execute("UPDATE sessions SET compression_recovery_deadline = %s WHERE id = %s", (normalized or None, session_id))


for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresLineageRepository, _name, _forward(_owner, _name))
for _column in _COUNTERS:
    _read, _write = _counter_verbs(_column)
    setattr(PostgresLineageRepository, _column, _read)
    setattr(PostgresLineageRepository, f"set_{_column}", _write)

register_repository("lineage", PostgresLineageRepository)
