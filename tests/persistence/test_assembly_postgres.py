"""The assembly registers the ``postgres`` provider and its lifecycle hooks close Postgres pools.

Needs a live Postgres: HERMES_TEST_POSTGRES_URL (skips when absent or unreachable). The assembly reads the DSN from
HERMES_POSTGRES_DSN, which the fixture points at the same database.
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from psycopg import sql

import persistence_assembly as assembly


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
def pg_profile(dsn, tmp_path, monkeypatch):
    """A temp HERMES_HOME configured for a unique Postgres schema; the schema is dropped afterwards."""
    schema = f"hermes_t_{uuid.uuid4().hex[:12]}"
    home = tmp_path / "home"
    home.mkdir()
    (home / "config.yaml").write_text(
        f"persistence:\n  provider: postgres\n  postgres:\n    schema: {schema}\n", encoding="utf-8")
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_POSTGRES_DSN", dsn)
    scope = assembly.profile_scope(home=home)
    yield scope, schema
    assembly.close_all_stores()
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def test_postgres_provider_assembles_a_remote_store(pg_profile):
    scope, _ = pg_profile
    with assembly.open_persistence(scope, eager=True) as handle:
        assert handle.capabilities.remote is True


def test_store_location_is_none_for_postgres(pg_profile):
    scope, _ = pg_profile
    assert assembly.store_location(scope) is None


def test_storage_health_probes_without_opening_the_store(pg_profile):
    scope, _ = pg_profile
    assert assembly.store_exists(scope) is False
    with assembly.open_persistence(scope, eager=True):
        pass
    assert assembly.storage_health(scope).probe().status == "ok"
    assert assembly.store_exists(scope) is True


def test_close_all_stores_closes_postgres_pools(pg_profile):
    scope, _ = pg_profile
    handle = assembly.open_persistence(scope, eager=True)
    backend = assembly._shared[scope.hermes_home_key][0]
    assert backend._pools
    assert assembly.close_all_stores() >= 1
    assert backend._closed and not backend._pools
    handle.close()


def test_close_stores_under_closes_only_matching_postgres_stores(pg_profile, tmp_path):
    scope, _ = pg_profile
    handle = assembly.open_persistence(scope, eager=True)
    backend = assembly._shared[scope.hermes_home_key][0]
    assert assembly.close_stores_under(tmp_path / "elsewhere") == 0
    assert not backend._closed
    assert assembly.close_stores_under(scope.profile_dir.parent) == 1
    assert backend._closed
    handle.close()


def test_live_stores_skips_postgres(pg_profile):
    scope, _ = pg_profile
    with assembly.open_persistence(scope, eager=True):
        with assembly.live_stores() as handles:
            assert all(h.scope.hermes_home_key != scope.hermes_home_key for h in handles)


def test_resident_open_carries_the_repositories_in_a_fresh_process(pg_profile, dsn):
    """A process that reaches Postgres only through the assembly (as the gateway does) still gets a store with its
    repositories: they register on the facade's first use, which the assembly must trigger. A subprocess keeps this
    independent of what this interpreter already imported."""
    import subprocess
    import sys

    scope, _ = pg_profile
    code = (
        "import persistence_assembly as a\n"
        "from persistence.conversation.sessions import NewSession\n"
        f"h = a.open_persistence(a.profile_scope(home=__import__('pathlib').Path({str(scope.profile_dir)!r})), eager=True)\n"
        "h.sessions.create(NewSession(session_id='fresh-1', source='feishu'))\n"
        "print(h.sessions.get('fresh-1').session_id)\n"
        "h.close()\n"
    )
    env = {**os.environ, "HERMES_HOME": str(scope.profile_dir), "HERMES_POSTGRES_DSN": dsn,
           "PYTHONPATH": os.pathsep.join(sys.path)}
    done = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "fresh-1"
