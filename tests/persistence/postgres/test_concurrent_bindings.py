"""Two real connections racing one shared key on the live Postgres backend: exactly one binder wins, the other is ``admission_conflict``.

A declared conversation key and a routing key are shared across session ids, so the per-session advisory lock does not serialize
the contenders; the claim itself (an insert that conflicts on the key) must decide. Each contender runs on its own backend (its own
pool, so its own connection) over the same profile schema; every round uses fresh ids. A same-session retry stays idempotent.
Reads ``HERMES_TEST_POSTGRES_URL`` and skips cleanly when it is absent or unreachable.
"""

from __future__ import annotations

import json
import os
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence import AuthorityRefusal
from persistence.core.context import ProfileScope
from persistence.postgres import PostgresBackend
from tests.contracts._concurrency import run_concurrently
from tests.contracts.authority.test_bindings_api_contract import api_binding
from tests.contracts.authority.test_bindings_contract import make_binding

ROUNDS = 12


@pytest.fixture
def racers(tmp_path):
    url = os.environ.get("HERMES_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("HERMES_TEST_POSTGRES_URL not set")
    try:
        psycopg.connect(url, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"test postgres unreachable: {exc}")
    scope = ProfileScope(profile_dir=tmp_path / "bindings", name="bindings")
    schema = f"hermes_bind_{uuid.uuid4().hex[:12]}"
    backends = [PostgresBackend({scope.hermes_home_key: schema}, url) for _ in range(2)]
    try:
        stores = tuple(backend.open(scope) for backend in backends)
        yield stores, stores[0].runtime.begin_epoch(instance_id="racers")
    finally:
        for backend in backends:
            backend.close()
        with psycopg.connect(url, autocommit=True) as cleanup:
            cleanup.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def _one_winner(results) -> None:
    losers = [r for r in results if isinstance(r, BaseException)]
    assert len(losers) == 1 and len(results) == 2
    assert isinstance(losers[0], AuthorityRefusal) and losers[0].reason == "admission_conflict"


def test_one_declared_key_binds_one_session(racers):
    (store_a, store_b), epoch = racers
    for round_ in range(ROUNDS):
        key = f"conv-{round_}"
        first, second = api_binding(f"api-a-{round_}", declared_key=key), api_binding(f"api-b-{round_}", declared_key=key)
        results = run_concurrently(lambda: store_a.bindings.bind_api(epoch=epoch, binding=first),
                                   lambda: store_b.bindings.bind_api(epoch=epoch, binding=second), return_exceptions=True)
        _one_winner(results)
        winner = store_a.bindings.declared_session(key)
        assert winner in (first.session_id, second.session_id)
        loser = second if winner == first.session_id else first
        assert store_a.bindings.api_binding(loser.session_id) is None
        store_b.bindings.bind_api(epoch=epoch, binding=first if winner == first.session_id else second)


def test_one_route_reserves_one_session(racers):
    (store_a, store_b), epoch = racers
    for round_ in range(ROUNDS):
        route = f"route-{round_}"
        first = make_binding(f"s-a-{round_}", route=route, request_id=f"req-a-{round_}")
        second = make_binding(f"s-b-{round_}", route=route, request_id=f"req-b-{round_}")
        results = run_concurrently(lambda: store_a.bindings.reserve(epoch=epoch, binding=first, owner=None),
                                   lambda: store_b.bindings.reserve(epoch=epoch, binding=second, owner=None), return_exceptions=True)
        _one_winner(results)
        winner = next(r for r in results if not isinstance(r, BaseException)).binding
        with store_a.connection() as conn:
            held = conn.execute("SELECT entry_json FROM gateway_routing WHERE scope = '' AND session_key = %s", (route,)).fetchone()
        assert json.loads(held[0])["session_id"] == winner.session_id
        loser = second if winner.session_id == first.session_id else first
        assert store_a.sessions.get(loser.session_id) is None
        assert store_b.bindings.reserve(epoch=epoch, binding=first if winner.session_id == first.session_id else second, owner=None).created is False
