"""ProfilePool opens one schema-scoped pool per profile against a live Postgres.

Reads the DSN from HERMES_TEST_POSTGRES_URL and skips when it is absent or unreachable.
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence.postgres._pool import ProfilePool, postgres_dsn


@pytest.fixture
def dsn() -> str:
    url = os.environ.get("HERMES_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("HERMES_TEST_POSTGRES_URL not set")
    try:
        psycopg.connect(url, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"test postgres unreachable: {exc}")
    return url


@pytest.fixture
def schema(dsn):
    name = f"hermes_t_{uuid.uuid4().hex[:12]}"
    yield name
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))


def test_ensure_schema_is_idempotent_and_sets_search_path(dsn, schema):
    pool = ProfilePool(dsn, schema)
    try:
        pool.ensure_schema()
        pool.ensure_schema()
        with pool.connection() as conn:
            assert conn.execute("SHOW search_path").fetchone()[0] == schema
            exists = conn.execute(
                "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (schema,)
            ).fetchone()
            assert exists is not None
    finally:
        pool.close()


def test_postgres_dsn_reads_env(monkeypatch):
    monkeypatch.setenv("HERMES_POSTGRES_DSN", "postgresql://u@h/d")
    assert postgres_dsn() == "postgresql://u@h/d"


def test_postgres_dsn_missing_raises(monkeypatch):
    monkeypatch.delenv("HERMES_POSTGRES_DSN", raising=False)
    with pytest.raises(RuntimeError):
        postgres_dsn()


@pytest.mark.parametrize("bad", ["x -c role=postgres", 'a"; drop schema x --', "public", "pg_catalog", ""])
def test_pool_rejects_unsafe_schema(bad):
    # Raised before any connection is attempted, so no database is needed.
    with pytest.raises(ValueError):
        ProfilePool("postgresql://unused@127.0.0.1:1/none", bad)
