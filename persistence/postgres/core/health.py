"""``StorageHealth`` on Postgres: a readiness probe over the profile's pool that never creates the schema."""

from __future__ import annotations

from persistence import PersistenceError, StorageProbe, StorageState

from .._backend import PostgresStore, register_repository
from .._errors import translated

__all__ = ["PostgresStorageHealth"]


class PostgresStorageHealth:
    """No in-process corruption latch (Postgres latches damage server-side), so the state is always OK. The probe
    reports ``not initialized`` until the profile schema carries its ``schema_version`` stamp, and ``degraded`` when
    the round-trip fails."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def storage_state(self) -> StorageState:
        return StorageState.OK

    def probe(self) -> StorageProbe:
        try:
            with translated():
                initialized = self._store.is_initialized()
        except PersistenceError as exc:
            return StorageProbe(status="degraded", detail=type(exc).__name__)
        return StorageProbe(status="ok", detail=None if initialized else "not initialized")


register_repository("health", PostgresStorageHealth)
