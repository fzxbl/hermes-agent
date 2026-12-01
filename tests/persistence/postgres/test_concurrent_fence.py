"""Two real connections racing one fence on the live Postgres backend: exactly one writer wins, the other is ``FenceStale``.

Each contender runs on its own backend (its own pool, so its own connection) over the same profile schema and starts from the
fence value both observed. A conditional write cannot be won twice whatever the interleaving, so every round is a fresh
race. Reads ``HERMES_TEST_POSTGRES_URL`` and skips cleanly when it is absent or unreachable.
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence import FenceStale, StaleFenceKind
from persistence.authority.runtime import ChatPickParams, Sidebar, chat_pick_key
from persistence.conversation.sessions import NewSession
from persistence.core.context import ProfileScope
from persistence.postgres import PostgresBackend
from tests.contracts._concurrency import run_concurrently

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
    scope = ProfileScope(profile_dir=tmp_path / "fence", name="fence")
    schema = f"hermes_fence_{uuid.uuid4().hex[:12]}"
    backends = [PostgresBackend({scope.hermes_home_key: schema}, url) for _ in range(2)]
    try:
        yield tuple(backend.open(scope) for backend in backends)
    finally:
        for backend in backends:
            backend.close()
        with psycopg.connect(url, autocommit=True) as cleanup:
            cleanup.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def _outcomes(results):
    wins = [r for r in results if not isinstance(r, BaseException)]
    stale = [r for r in results if isinstance(r, FenceStale)]
    assert len(wins) + len(stale) == len(results), results
    return wins, stale


def test_two_chat_picks_from_one_observed_revision_commit_exactly_once(racers):
    first, second = racers
    epoch = first.runtime.begin_epoch(instance_id="race")
    for round_ in range(ROUNDS):
        sid = f"s-pick-{round_}"
        first.sessions.create(NewSession(session_id=sid, source="cli"))

        def pick(store, request_id):
            params = ChatPickParams(request_id=request_id, operation="model", payload={"model": request_id}, expected_revision=0, expected_generation=0)
            key, digest = chat_pick_key("p", sid, params)
            return lambda: store.runtime.commit_chat_pick(epoch, key=key, digest=digest, session_id=sid, params=params, result={"model": request_id})

        wins, stale = _outcomes(run_concurrently(pick(first, "a"), pick(second, "b"), return_exceptions=True))
        assert len(wins) == 1 and len(stale) == 1, (round_, wins, stale)
        assert stale[0].kind is StaleFenceKind.REVISION_CONFLICT
        assert first.sessions.get(sid).runtime_revision == 1


def test_two_mutations_from_one_observed_revision_commit_exactly_once(racers):
    first, second = racers
    epoch = first.runtime.begin_epoch(instance_id="race")
    for round_ in range(ROUNDS):
        sid = f"s-mutate-{round_}"
        first.sessions.create(NewSession(session_id=sid, source="cli"))

        def mutate(store, request_id, command):
            return lambda: store.runtime.mutate(epoch, principal_id="p", session_id=sid, request_id=request_id, expected_revision=0,
                                                command=command, owner=None)

        wins, stale = _outcomes(run_concurrently(mutate(first, "a", Sidebar(pinned=True)), mutate(second, "b", Sidebar(hidden=True)),
                                                 return_exceptions=True))
        assert len(wins) == 1 and len(stale) == 1, (round_, wins, stale)
        assert stale[0].kind is StaleFenceKind.REVISION_CONFLICT
        assert first.sessions.get(sid).runtime_revision == 1


def test_a_write_under_a_superseded_epoch_is_stale_and_epoch_begins_never_collide(racers):
    first, second = racers
    old = first.runtime.begin_epoch(instance_id="boot")
    first.sessions.create(NewSession(session_id="s-epoch", source="cli"))
    epochs = run_concurrently(lambda: first.runtime.begin_epoch(instance_id="a"), lambda: second.runtime.begin_epoch(instance_id="b"))
    # CONTRACT: concurrent begins each take their own epoch, none is lost.
    assert sorted(epochs) == [old + 1, old + 2] and first.runtime.current_epoch() == old + 2
    with pytest.raises(FenceStale) as stale:
        second.runtime.mutate(old, principal_id="p", session_id="s-epoch", request_id="r", expected_revision=0, command=Sidebar(pinned=True), owner=None)
    assert stale.value.kind is StaleFenceKind.STALE_EPOCH
