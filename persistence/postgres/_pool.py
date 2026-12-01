"""Connection pool and schema bootstrap for the Postgres backend.

One profile owns one Postgres schema and one ``ConnectionPool``; every pooled connection pins
``search_path`` to that schema, so repository SQL never names a schema.
"""

from __future__ import annotations

import os
import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Callable

import psycopg
from psycopg import sql
from psycopg_pool import ConnectionPool

from persistence.core.context import ProfileScope

DSN_ENV = "HERMES_POSTGRES_DSN"
_SCHEMA_PREFIX = "hermes_"
_MAX_IDENTIFIER_BYTES = 63  # Postgres NAMEDATALEN - 1
_SAFE_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]*")
_RESERVED_SCHEMAS = frozenset({"public", "information_schema"})
_RESERVED_PREFIX = "pg_"  # Postgres refuses CREATE SCHEMA for these


def postgres_dsn() -> str:
    """The connection string for the Postgres backend, from ``HERMES_POSTGRES_DSN``."""
    dsn = os.environ.get(DSN_ENV, "").strip()
    if not dsn:
        raise RuntimeError(f"{DSN_ENV} is not set; the Postgres backend needs a connection string")
    return dsn


def schema_for_profile(scope: ProfileScope, configured: str | None) -> str:
    """The schema name for a profile: the configured name, else ``hermes_<profile name>``.

    The result is lower-cased and must be a plain identifier of at most 63 bytes; anything else raises ValueError.
    """
    if configured is not None:
        candidate = configured
    else:
        candidate = _SCHEMA_PREFIX + scope.name.replace("-", "_")
    return _checked_schema(candidate.lower())


def _checked_schema(name: str) -> str:
    if len(name.encode()) > _MAX_IDENTIFIER_BYTES or not _SAFE_IDENTIFIER.fullmatch(name):
        raise ValueError(f"not a valid Postgres schema name: {name!r}")
    if name in _RESERVED_SCHEMAS or name.startswith(_RESERVED_PREFIX):
        raise ValueError(f"reserved Postgres schema name: {name!r}")
    return name


class ProfilePool:
    """A profile's connection pool; each connection runs with ``search_path`` set to the profile schema."""

    def __init__(self, dsn: str, schema: str, *, min_size: int = 1, max_size: int = 4) -> None:
        self._schema = _checked_schema(schema)
        self._pool = ConnectionPool(
            dsn,
            min_size=min_size,
            max_size=max_size,
            kwargs={"options": f"-c search_path={self._schema}"},
            open=True,
        )
        self._ready = False
        self._ready_lock = threading.Lock()

    @property
    def schema(self) -> str:
        return self._schema

    @property
    def closed(self) -> bool:
        return self._pool.closed

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        with self._pool.connection() as conn:
            yield conn

    def ensure_ready(self, init: Callable[[psycopg.Connection, str], None]) -> None:
        """Create the schema and run ``init`` once for this pool, on the first call; later calls return at once.

        ``init`` holds a schema-scoped advisory lock across its DDL, so two pools first-touching the same schema
        concurrently serialize instead of racing ``CREATE SCHEMA``/``CREATE TABLE IF NOT EXISTS`` into a
        ``UniqueViolation`` on the catalog; it creates the schema itself, so no unlocked pre-step is taken."""
        if self._ready:
            return
        with self._ready_lock:
            if self._ready:
                return
            with self._pool.connection() as conn:
                init(conn, self._schema)
            self._ready = True

    def is_initialized(self) -> bool:
        """Whether the profile schema holds its ``schema_version`` stamp; reads only, never creates."""
        with self._pool.connection() as conn:
            if conn.execute("SELECT to_regclass('schema_version')").fetchone()[0] is None:
                return False
            return conn.execute("SELECT 1 FROM schema_version LIMIT 1").fetchone() is not None

    def ensure_schema(self) -> None:
        """Create the profile schema under the per-schema advisory lock, so concurrent first-touches serialize instead
        of racing ``CREATE SCHEMA IF NOT EXISTS`` into a catalog UniqueViolation. The init path does not call this (it
        creates the schema inside the locked ``init_schema``); it stays for a direct create without the full DDL."""
        from persistence.postgres._schema import SCHEMA_INIT_LOCK_SQL, schema_init_lock_key

        with self._pool.connection() as conn, conn.transaction():
            conn.execute(SCHEMA_INIT_LOCK_SQL, (schema_init_lock_key(self._schema),))
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(self._schema)))

    def close(self) -> None:
        self._pool.close()
