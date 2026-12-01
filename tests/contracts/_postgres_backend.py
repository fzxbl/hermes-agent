"""The Postgres backend of the contract suites, registered as ``postgres`` when ``HERMES_TEST_POSTGRES_URL`` names a reachable server."""

from __future__ import annotations

import os
import re
import uuid
from contextlib import contextmanager
from functools import partial
from typing import TYPE_CHECKING, Callable, Iterator, Sequence

import psycopg
from psycopg import sql

from persistence import ProfileScope

if TYPE_CHECKING:
    from tests.contracts._postgres_seams import ContractPostgresBackend

TEST_URL_ENV = "HERMES_TEST_POSTGRES_URL"
_CONNECT_TIMEOUT = 3


def _test_url() -> str:
    return os.environ.get(TEST_URL_ENV, "").strip()


def _postgres_backend_available() -> bool:
    """Whether the test Postgres is configured and answers a connection."""
    url = _test_url()
    if not url:
        return False
    try:
        with psycopg.connect(url, connect_timeout=_CONNECT_TIMEOUT):
            return True
    except psycopg.Error:
        return False


def drop_schemas(url: str, schemas: Sequence[str]) -> None:
    """Drop each schema with everything in it; a schema that is already gone is not an error."""
    with psycopg.connect(url, autocommit=True, connect_timeout=_CONNECT_TIMEOUT) as conn:
        for schema in schemas:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def schema_name(token: str, scope: ProfileScope) -> str:
    """The schema of ``scope`` within one factory call: ``token`` keeps concurrent runs apart, the scope name keeps its profiles apart."""
    label = re.sub(r"[^a-z0-9]+", "_", scope.name.lower()).strip("_") or "p"
    return f"hc_{token}_{label}"[:63]


@contextmanager
def _open_postgres_backend(scopes: Sequence[ProfileScope]) -> Iterator[ContractPostgresBackend]:
    """The Postgres backend over the test scopes, each in a schema of its own that starts empty on every factory call; a profile a suite names beyond the two is served on first open in a schema of its own, and every handle carries the seeding seams of ``tests/contracts/_postgres_seams.py``. The schemas are dropped when the backend closes."""
    from tests.contracts._postgres_seams import ContractPostgresBackend

    url = _test_url()
    token = uuid.uuid4().hex[:8]
    mapping = {scope.hermes_home_key: schema_name(token, scope) for scope in scopes}
    drop_schemas(url, list(mapping.values()))
    backend = ContractPostgresBackend(mapping, url, token=token)
    try:
        yield backend
    finally:
        backend.close()
        drop_schemas(url, backend.schemas())


def register(register_backend: Callable[..., None], scopes: Sequence[ProfileScope]) -> None:
    """Register ``postgres`` over ``scopes`` when the test Postgres is reachable."""
    if _postgres_backend_available():
        register_backend("postgres", partial(_open_postgres_backend, tuple(scopes)))
