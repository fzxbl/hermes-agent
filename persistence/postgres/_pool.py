"""Connection pool and schema bootstrap for the Postgres backend.

One profile owns one Postgres schema and one ``ConnectionPool``; every pooled connection pins
``search_path`` to that schema, so repository SQL never names a schema.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg import sql
from psycopg_pool import ConnectionPool

from persistence.core.context import ProfileScope

DSN_ENV = "HERMES_POSTGRES_DSN"
_SCHEMA_PREFIX = "hermes_"
_MAX_IDENTIFIER_BYTES = 63  # Postgres NAMEDATALEN - 1
_SAFE_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]*")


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
    candidate = candidate.lower()
    if len(candidate.encode()) > _MAX_IDENTIFIER_BYTES or not _SAFE_IDENTIFIER.fullmatch(candidate):
        raise ValueError(f"not a valid Postgres schema name: {candidate!r}")
    return candidate


class ProfilePool:
    """A profile's connection pool; each connection runs with ``search_path`` set to the profile schema."""

    def __init__(self, dsn: str, schema: str, *, min_size: int = 1, max_size: int = 4) -> None:
        self._schema = schema
        self._pool = ConnectionPool(
            dsn,
            min_size=min_size,
            max_size=max_size,
            kwargs={"options": f"-c search_path={schema}"},
            open=True,
        )

    @property
    def schema(self) -> str:
        return self._schema

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        with self._pool.connection() as conn:
            yield conn

    def ensure_schema(self) -> None:
        with self._pool.connection() as conn:
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(self._schema)))

    def close(self) -> None:
        self._pool.close()
