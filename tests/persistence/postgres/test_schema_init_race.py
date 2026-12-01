"""Many pools first-touching one schema concurrently bootstrap it exactly once, never racing the catalog.

``CREATE SCHEMA``/``CREATE ... IF NOT EXISTS`` are not atomic against a concurrent catalog insert, so before the
per-schema advisory lock two pools opening the same profile schema for the first time raced into a UniqueViolation on
``pg_namespace``/``pg_type`` (the flaky init seen across the build tasks). Each contender runs on its own
``ProfilePool`` (its own connection, so a real race) and they are released together by a barrier. Reads
``HERMES_TEST_POSTGRES_URL`` and skips cleanly when it is absent or unreachable.
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence.postgres._pool import ProfilePool
from persistence.postgres._schema import SCHEMA_VERSION, init_schema
from tests.contracts._concurrency import run_concurrently

CONTENDERS = 8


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
    name = f"hermes_race_{uuid.uuid4().hex[:12]}"
    yield name
    with psycopg.connect(dsn, autocommit=True) as cleanup:
        cleanup.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))


def test_concurrent_first_init_of_one_schema_serializes_and_stamps_once(dsn, schema):
    pools = [ProfilePool(dsn, schema) for _ in range(CONTENDERS)]
    try:
        outcomes = run_concurrently(
            *(lambda pool=pool: pool.ensure_ready(init_schema) for pool in pools),
            return_exceptions=True,
        )
        failures = [o for o in outcomes if isinstance(o, BaseException)]
        assert failures == [], failures
        with pools[0].connection() as conn:
            versions = conn.execute("SELECT version FROM schema_version").fetchall()
        # CONTRACT: the schema is bootstrapped exactly once whatever the interleaving, not once per contender.
        assert versions == [(SCHEMA_VERSION,)]
        assert all(pool.is_initialized() for pool in pools)
    finally:
        for pool in pools:
            pool.close()
