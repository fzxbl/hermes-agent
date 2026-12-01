"""PostgresBackend gives each profile its own schema, so no profile reads another's rows.

Two scopes map to two schemas; a ``state_meta`` row written through one store's connection is read
back through that store alone, never the other, and ``serves_same_store`` tells same-scope handles
from cross-scope ones. The ``state_meta`` row is written with TEST-ONLY direct SQL through
``handle.connection()`` (Ruling R2: the real repository is Task 7).

Reads ``HERMES_TEST_POSTGRES_URL`` and skips cleanly when it is absent or unreachable.
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence.core.context import ProfileScope
from persistence.postgres import PostgresBackend


@pytest.fixture
def pg(tmp_path):
    url = os.environ.get("HERMES_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("HERMES_TEST_POSTGRES_URL not set")
    try:
        psycopg.connect(url, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"test postgres unreachable: {exc}")

    tag = uuid.uuid4().hex[:12]
    scope_a = ProfileScope(profile_dir=tmp_path / "a", name="iso_a")
    scope_b = ProfileScope(profile_dir=tmp_path / "b", name="iso_b")
    schema_a = f"hermes_iso_{tag}_a"
    schema_b = f"hermes_iso_{tag}_b"
    backend = PostgresBackend(
        {scope_a.hermes_home_key: schema_a, scope_b.hermes_home_key: schema_b}, url
    )
    try:
        yield backend, scope_a, scope_b
    finally:
        backend.close()  # release pools (and roll back their open transactions) before DROP
        with psycopg.connect(url, autocommit=True) as cleanup:
            for schema in (schema_a, schema_b):
                cleanup.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def _write_marker(store, value):
    with store.connection() as conn:
        conn.execute(
            "INSERT INTO state_meta (key, value) VALUES ('iso_marker', %s) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
            (value,),
        )
        conn.commit()


def _read_marker(store):
    with store.connection() as conn:
        row = conn.execute("SELECT value FROM state_meta WHERE key = 'iso_marker'").fetchone()
    return row[0] if row else None


def test_each_profile_reads_only_its_own_state_meta(pg):
    backend, scope_a, scope_b = pg
    store_a = backend.open(scope_a)
    store_b = backend.open(scope_b)

    _write_marker(store_a, "a")
    _write_marker(store_b, "b")

    assert _read_marker(store_a) == "a"
    assert _read_marker(store_b) == "b"


def test_serves_same_store_same_scope_true_cross_scope_false(pg):
    backend, scope_a, scope_b = pg
    store_a1 = backend.open(scope_a)
    store_a2 = backend.open(scope_a)
    store_b = backend.open(scope_b)

    assert store_a1.serves_same_store(store_a2)
    assert store_a2.serves_same_store(store_a1)
    assert not store_a1.serves_same_store(store_b)
    assert not store_b.serves_same_store(store_a1)


def test_reopen_supersedes_handles_but_keeps_committed_rows(pg):
    backend, scope_a, _ = pg
    h_old = backend.open(scope_a)
    _write_marker(h_old, "durable")

    backend.reopen()

    h_new = backend.open(scope_a)
    h_new2 = backend.open(scope_a)

    # A handle from before the reopen serves a superseded generation (its pool was dropped).
    assert not h_old.serves_same_store(h_new)
    assert not h_new.serves_same_store(h_old)
    # Two handles opened after the reopen share the fresh pool.
    assert h_new.serves_same_store(h_new2)
    assert h_new2.serves_same_store(h_new)
    # reopen_durability: the row committed before the reopen is still there through the fresh pool.
    assert _read_marker(h_new) == "durable"
