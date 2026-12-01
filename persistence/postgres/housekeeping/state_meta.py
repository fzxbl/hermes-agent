"""``StateMetaRepository`` on Postgres: the ``state_meta`` key/value rows of the bound profile's schema.

``seq`` is an identity column, so ``list_prefix`` reads keys in first-stored order (an upsert keeps a key's place).
"""

from __future__ import annotations

import string
from typing import Optional

from persistence.housekeeping.state_meta import StateMetaEntry

from .._backend import PostgresStore, register_repository
from .._errors import translated

__all__ = ["PostgresStateMetaRepository"]

_UPPER, _LOWER = string.ascii_uppercase, string.ascii_lowercase
_FOLD = str.maketrans(_UPPER, _LOWER)


class PostgresStateMetaRepository:
    """Core-owned bookkeeping keys of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def get(self, key: str) -> Optional[str]:
        if not key:
            raise ValueError("state_meta key must be non-empty")
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT value FROM state_meta WHERE key = %s", (key,)).fetchone()
        return row[0] if row else None

    def set(self, key: str, value: str) -> None:
        if not key:
            raise ValueError("state_meta key must be non-empty")
        with translated(), self._store.connection() as conn:
            conn.execute(
                "INSERT INTO state_meta (key, value) VALUES (%s, %s) "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (key, value))

    def list_prefix(self, prefix: str) -> tuple[StateMetaEntry, ...]:
        if not prefix:
            raise ValueError("state_meta prefix must be non-empty")
        # ASCII-only case folding on both sides; ``starts_with`` reads the prefix literally (no wildcards).
        with translated(), self._store.connection() as conn:
            rows = conn.execute(
                "SELECT key, value FROM state_meta WHERE starts_with(translate(key, %s, %s), %s) ORDER BY seq",
                (_UPPER, _LOWER, prefix.translate(_FOLD))).fetchall()
        return tuple(StateMetaEntry(key, value) for key, value in rows)


register_repository("state_meta", PostgresStateMetaRepository)
