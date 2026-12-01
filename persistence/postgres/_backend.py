"""The assembled Postgres backend.

One ``PostgresBackend`` holds the profiles one assembly was built for, each profile's
``hermes_home_key`` mapped to one Postgres schema. ``open(scope)`` returns a ``PostgresStore`` handle
bound to that one profile through a single ``ProfilePool``: every pooled connection pins
``search_path`` to the profile schema, so repository SQL names no schema and one profile never reads
another's rows. A writable store creates its schema and runs the idempotent
``init_schema`` on first use (the first repository connection or an eager ``ready()``), not in ``open``, so an
untouched store probes as ``not initialized``; a read-only backend never creates or migrates. No verb takes a
scope, and each handle's ``aio`` is the default awaitable view run on the backend's executor.

Repository modules in this package call ``register_repository`` at import time with a factory that
receives the bound handle; the package ``__init__`` imports every public module, so a family
registers without touching the assembly. An attribute with no registered repository is absent from
the handle. The backend declares its capabilities statically (a Postgres fact, not a per-repository
accrual); ``physical_admin`` is False, so both admin doors answer :class:`AdminUnsupported`.

Postgres failures cross the repository boundary only as the contract's error family, through
``translated`` (``persistence.postgres._errors``).
"""

from __future__ import annotations

import os
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager
from typing import Any, Callable, Mapping, Optional

import psycopg

from persistence import AwaitableStore, PersistenceCapabilities, ProfileScope, StorageProbe, StorageState, StoreReplaced
from persistence.core.admin import PHYSICAL_ADMIN, AdminUnsupported

from ._errors import translated
from ._pool import ProfilePool
from ._schema import init_schema

__all__ = [
    "CAPABILITY_ATTRIBUTES",
    "PostgresBackend",
    "PostgresStore",
    "register_repository",
]

# The provider name an admin door reports when it refuses.
_BACKEND_KIND = "postgres"

# The repository attributes a store handle can carry, each once its repository registers. The worker-ledger and hosted-room names stay for forward
# compatibility; this backend does not serve those tables yet, so their repositories never register.
CAPABILITY_ATTRIBUTES: tuple[str, ...] = (
    "health",
    "sessions",
    "messages",
    "lineage",
    "search",
    "usage",
    "usage_analytics",
    "admissions",
    "runtime",
    "bindings",
    "coordination",
    "worker_executions",
    "maintenance",
    "state_meta",
    "profile_identity",
    "routing",
    "hosted_rooms",
    "hosted_room_peers",
    "hosted_room_replicas",
    "hosted_room_driver",
    "hosted_room_policy",
    "hosted_room_attachments",
)

# Declared facts of the Postgres backend. Unlike the per-file backends, these are not earned by a repository's
# registration: Postgres offers full-text (pg_trgm) and substring search, transactional claims, cross-process and
# remote access, durable reopen, authority fences, durable admissions and receipted writes. It has no physical
# (file-level) admin capability, so the admin doors answer ``AdminUnsupported``.
_CAPABILITIES = PersistenceCapabilities(
    full_text_search=True,
    substring_search=True,
    transactional_claims=True,
    cross_process=True,
    remote=True,
    reopen_durability=True,
    authority_fences=True,
    durable_admissions=True,
    receipted_writes=True,
    physical_admin=False,
)

RepositoryFactory = Callable[["PostgresStore"], Any]

_REPOSITORY_FACTORIES: dict[str, RepositoryFactory] = {}


def register_repository(attribute: str, factory: RepositoryFactory) -> None:
    """Register the repository assembled as ``attribute`` on every new store handle; ``factory`` receives the bound
    handle. ``attribute`` must be a known capability attribute, and registering one twice fails."""
    if attribute not in CAPABILITY_ATTRIBUTES:
        raise ValueError(f"unknown capability attribute {attribute!r}")
    if attribute in _REPOSITORY_FACTORIES:
        raise ValueError(f"postgres repository {attribute!r} already registered")
    _REPOSITORY_FACTORIES[attribute] = factory


# The Postgres backend's executor for the awaitable form, shared by every backend in the process, as the sqlite
# backend's is. Its size is the default pool size the legacy store's thread hops ran on.
_EXECUTOR_WORKERS = min(32, (os.cpu_count() or 1) + 4)
_executor: Optional[ThreadPoolExecutor] = None
_executor_lock = threading.Lock()


def _store_executor() -> ThreadPoolExecutor:
    global _executor
    with _executor_lock:
        if _executor is None:
            _executor = ThreadPoolExecutor(max_workers=_EXECUTOR_WORKERS, thread_name_prefix="hermes-postgres-store")
        return _executor


class PostgresSchemaHealth:
    """``StorageHealth`` answered from the DSN and schema alone, without opening a store or running migrations: the
    probe reports ``not initialized`` while the schema is absent and degraded when the server is unreachable."""

    def __init__(self, dsn: str, schema: str) -> None:
        self._dsn = dsn
        self._schema = schema

    def storage_state(self) -> StorageState:
        return StorageState.OK

    def probe(self) -> StorageProbe:
        try:
            with psycopg.connect(self._dsn, connect_timeout=5) as conn:
                row = conn.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
                                   (self._schema,)).fetchone()
        except psycopg.Error:
            return StorageProbe(status="degraded", detail="OperationalError")
        return StorageProbe(status="ok", detail=None) if row else StorageProbe(status="ok", detail="not initialized")


class PostgresBackend:
    """Every profile one assembly was built for; ``open(scope)`` binds a handle to one of them. See the module
    docstring."""

    # Postgres verifies and writes the model-config patch inside the lease's transaction (Task 8/14), so it declares
    # the same-transition fenced patch. It exposes no injected-failure seam.
    fenced_config_patch = True
    injectable_failpoints = False

    def __init__(self, scopes_to_schema: Mapping[str, str], dsn: str, *, read_only: bool = False) -> None:
        """``scopes_to_schema`` maps each served ``hermes_home_key`` to its Postgres schema name; ``dsn`` is the
        connection string every pool opens on. A read-only backend never creates or migrates a schema."""
        self._scopes_to_schema = dict(scopes_to_schema)
        self._dsn = dsn
        self.read_only = read_only
        self.capabilities = _CAPABILITIES
        self.executor = _store_executor()
        self._lock = threading.Lock()
        self._pools: dict[str, ProfilePool] = {}
        self._closed = False

    def open(self, scope: ProfileScope) -> PostgresStore:
        """A handle bound to ``scope``'s store, on this backend's current pool for its schema. On a writable backend
        the schema is created and migrated by the first repository connection, not by ``open``, so a store nothing
        has touched probes as ``not initialized``; a read-only backend never creates or migrates. A profile this backend serves no schema for is refused with ``ValueError``."""
        schema = self._scopes_to_schema.get(scope.hermes_home_key)
        if schema is None:
            raise ValueError(f"this Postgres backend serves no schema for {scope.profile_dir}")
        pool = self._pool(scope.hermes_home_key, schema)
        return PostgresStore(self, scope, pool)

    def _require_open(self) -> None:
        if self._closed:
            raise RuntimeError("Postgres backend used after close")

    def _pool(self, key: str, schema: str) -> ProfilePool:
        """The current pool for one served schema, created on first touch in this backend generation. The writable
        schema is created lazily, on the first repository connection (see ``PostgresStore.connection``)."""
        with self._lock:
            self._require_open()
            existing = self._pools.get(key)
            if existing is not None:
                return existing
        pool = ProfilePool(self._dsn, schema)
        with self._lock:
            existing = self._pools.get(key)
            if existing is not None or self._closed:
                pool.close()
                self._require_open()
                return existing  # type: ignore[return-value]  # non-None: _require_open raised when closed
            self._pools[key] = pool
            return pool

    def open_store_admin(self, target: Any, *, read_only: bool = True) -> AdminUnsupported:
        """Postgres has no physical (file-level) admin capability (``physical_admin`` is False): the door answers
        ``AdminUnsupported``."""
        return AdminUnsupported(PHYSICAL_ADMIN, _BACKEND_KIND)

    def open_profile_repair(self, scope: ProfileScope, *, read_only: bool) -> AdminUnsupported:
        """As :meth:`open_store_admin`: no physical admin capability."""
        return AdminUnsupported(PHYSICAL_ADMIN, _BACKEND_KIND)

    def reopen(self) -> None:
        """Drop every held pool; the next open acquires a fresh pool, so a handle from before the reopen serves a
        superseded generation. Committed rows survive (``reopen_durability``)."""
        with self._lock:
            pools = list(self._pools.values())
            self._pools.clear()
        for pool in pools:
            pool.close()

    def close(self) -> None:
        """Release every pool this backend opened and refuse further use."""
        with self._lock:
            self._closed = True
            pools = list(self._pools.values())
            self._pools.clear()
        for pool in pools:
            pool.close()


class PostgresStore:
    """One store handle bound to one profile: its repositories, capability facts, awaitable view ``aio`` and the
    search-path-set connection its repositories run on."""

    def __init__(self, backend: PostgresBackend, scope: ProfileScope, pool: ProfilePool) -> None:
        self.scope = scope
        self.read_only = backend.read_only
        self.capabilities = backend.capabilities
        self.executor = backend.executor
        self._backend = backend
        self._pool = pool
        self.aio = AwaitableStore(self)
        for attribute in CAPABILITY_ATTRIBUTES:
            factory = _REPOSITORY_FACTORIES.get(attribute)
            if factory is not None:
                setattr(self, attribute, factory(self))

    def connection(self, *, reacquire: bool = True) -> AbstractContextManager[psycopg.Connection]:
        """A pooled connection with ``search_path`` pinned to this profile's schema; repositories run their SQL on
        it and wrap access in ``translated``. On a writable backend the first call creates the schema and runs
        ``init_schema`` (idempotent), so the store comes to exist on first use. A handle whose pool was closed
        under it (a ``reopen``) reacquires the backend's current pool for its schema, as a restarted holder does;
        ``reacquire=False`` refuses instead (``PoolClosed``, which ``translated`` raises as ``PermanentStoreError``),
        for a read that must not open a store being deleted."""
        pool = self._backend._pool(self.scope.hermes_home_key, self._pool.schema) if reacquire and self._pool.closed else self._pool
        self._ensure_initialized(pool)
        return pool.connection()

    def require_current(self) -> None:
        """Raise ``StoreReplaced`` when this handle's pool was superseded while the backend is still open (``replace_store``,
        ``reopen``), so a write that must not land through a re-acquired pool refuses; a closed backend raises ``RuntimeError``."""
        if self._pool.closed:
            self._backend._require_open()
            raise StoreReplaced("the store was replaced under this handle")

    def is_initialized(self) -> bool:
        """Whether the profile schema has been created and stamped; never creates it."""
        return self._pool.is_initialized()

    def ready(self) -> None:
        """The eager open: create and migrate the schema now (writable backends), so an unreachable server or a
        failed migration raises here and the store exists before its first verb."""
        self._ensure_initialized(self._pool)

    def _ensure_initialized(self, pool: ProfilePool) -> None:
        if not self.read_only:
            with translated():
                pool.ensure_ready(init_schema)

    def serves_same_store(self, other: object) -> bool:
        """Whether ``other`` reads and writes through this handle's pool: the same schema and the same backend
        generation. False across schemas, and false for a handle from before a ``reopen`` (its pool was dropped)."""
        return isinstance(other, PostgresStore) and self._pool is other._pool
