"""init_schema builds the session/authority core in a throwaway schema on a live Postgres.

Reads the DSN from HERMES_TEST_POSTGRES_URL and skips when it is absent or unreachable.
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence.postgres._schema import SCHEMA_VERSION, init_schema

EXPECTED_TABLES = {
    "sessions", "system_prompts", "messages", "conversation_generations", "session_model_usage",
    "session_admissions", "runtime_epoch", "session_turn_leases", "compression_locks",
    "async_delegations", "resumable_subagents", "gateway_routing", "gateway_heartbeats",
    "gateway_hygiene_state", "state_meta", "schema_version",
}
EXCLUDED_TABLES = {"worker_executions", "worker_receipts"}


@pytest.fixture
def conn():
    url = os.environ.get("HERMES_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("HERMES_TEST_POSTGRES_URL not set")
    try:
        connection = psycopg.connect(url, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"test postgres unreachable: {exc}")
    yield connection
    connection.rollback()
    connection.close()


@pytest.fixture
def schema(conn):
    name = f"hermes_t_{uuid.uuid4().hex[:12]}"
    yield name
    conn.rollback()  # release the test transaction's locks so DROP SCHEMA cannot block on them
    with psycopg.connect(conn.info.dsn, password=conn.info.password, autocommit=True) as cleanup:
        cleanup.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name)))


def _tables(conn, schema):
    rows = conn.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (schema,))
    return {r[0] for r in rows}


def test_init_schema_creates_core_tables_and_trigram_indexes(conn, schema):
    init_schema(conn, schema)
    tables = _tables(conn, schema)
    assert EXPECTED_TABLES <= tables
    assert not tables & EXCLUDED_TABLES
    assert not any(t.startswith("hosted_room") or t.startswith("messages_fts") for t in tables)
    assert conn.execute("SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm'").fetchone()
    gin = {
        r[0]
        for r in conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = %s AND indexdef LIKE %s",
            (schema, "%USING gin%gin_trgm_ops%"),
        )
    }
    assert any("messages" in d and "content" in d for d in gin)
    assert any("sessions" in d and "title" in d for d in gin)


def test_init_schema_is_idempotent_and_records_version(conn, schema):
    init_schema(conn, schema)
    init_schema(conn, schema)
    rows = conn.execute(sql.SQL("SELECT version FROM {}.schema_version").format(sql.Identifier(schema))).fetchall()
    assert rows == [(SCHEMA_VERSION,)]
    meta = conn.execute(
        sql.SQL("SELECT value FROM {}.state_meta WHERE key = 'schema_version'").format(sql.Identifier(schema))
    ).fetchone()
    assert meta == (str(SCHEMA_VERSION),)


def test_two_schemas_coexist(conn, schema):
    other = schema + "_b"
    try:
        init_schema(conn, schema)
        init_schema(conn, other)
        assert EXPECTED_TABLES <= _tables(conn, other)
    finally:
        conn.rollback()
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(other)))
        conn.commit()
