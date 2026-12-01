"""Racing claims and the branch publication on the live Postgres backend.

Two backends over one profile schema give two pools, so two real connections contend on every claim. The lease, handoff and delivery
claims must each partition into exactly one winner; the branch commit must publish the child, its route and its receipt together.
Reads ``HERMES_TEST_POSTGRES_URL`` and skips cleanly when it is absent or unreachable.
"""

from __future__ import annotations

import json
import os
import time
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence import DelegationId, SessionId
from persistence.authority import runtime as rt
from persistence.authority.bindings import local_session_id
from persistence.authority.coordination import OwnerStamp
from persistence.conversation.messages import NewMessage
from persistence.conversation.sessions import NewSession
from persistence.core.context import ProfileScope
from persistence.postgres import PostgresBackend
from persistence.postgres.conversation._retirement import POLICY_PREFIX
from tests.contracts._concurrency import run_concurrently
from tests.contracts.authority.test_bindings_contract import make_binding

ROUNDS = 10


@pytest.fixture
def pair(tmp_path):
    url = os.environ.get("HERMES_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("HERMES_TEST_POSTGRES_URL not set")
    try:
        psycopg.connect(url, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"test postgres unreachable: {exc}")
    scope = ProfileScope(profile_dir=tmp_path / "coord", name="coord")
    schema = f"hermes_coord_{uuid.uuid4().hex[:12]}"
    backends = [PostgresBackend({scope.hermes_home_key: schema}, url) for _ in range(2)]
    try:
        stores = tuple(backend.open(scope) for backend in backends)
        stores[0].ready()  # schema creation is not what these cases race
        yield stores
    finally:
        for backend in backends:
            backend.close()
        with psycopg.connect(url, autocommit=True) as cleanup:
            cleanup.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def _one_winner(outcomes: list[bool]) -> None:
    assert sorted(outcomes) == [False, True]


def test_one_turn_lease_per_conversation(pair):
    store_a, store_b = pair
    for round_ in range(ROUNDS):
        sid = SessionId(f"turn-{round_}")
        _one_winner(run_concurrently(lambda: store_a.coordination.try_acquire_turn_lease(session_id=sid, holder="a"),
                                     lambda: store_b.coordination.try_acquire_turn_lease(session_id=sid, holder="b")))


def test_one_compression_lock_per_session(pair):
    store_a, store_b = pair
    for round_ in range(ROUNDS):
        sid = SessionId(f"lock-{round_}")
        _one_winner(run_concurrently(lambda: store_a.coordination.try_acquire_compression_lock(session_id=sid, holder="a"),
                                     lambda: store_b.coordination.try_acquire_compression_lock(session_id=sid, holder="b")))


def test_an_expired_lock_is_reclaimed_by_one_contender(pair):
    store_a, store_b = pair
    for round_ in range(ROUNDS):
        sid = SessionId(f"stale-{round_}")
        assert store_a.coordination.try_acquire_compression_lock(session_id=sid, holder="dead", ttl_seconds=-1.0) is True
        _one_winner(run_concurrently(lambda: store_a.coordination.try_acquire_compression_lock(session_id=sid, holder="a"),
                                     lambda: store_b.coordination.try_acquire_compression_lock(session_id=sid, holder="b")))


def test_one_handoff_claim_wins(pair):
    store_a, store_b = pair
    for round_ in range(ROUNDS):
        sid = SessionId(f"handoff-{round_}")
        store_a.sessions.create(NewSession(sid, "cli"))
        assert store_a.coordination.request_handoff(session_id=sid, platform="telegram") is True
        _one_winner(run_concurrently(lambda: store_a.coordination.claim_handoff(session_id=sid),
                                     lambda: store_b.coordination.claim_handoff(session_id=sid)))


def test_one_delivery_claim_wins_and_spends_one_attempt(pair):
    store_a, store_b = pair
    for round_ in range(ROUNDS):
        did = DelegationId(f"deleg-{round_}")
        store_a.coordination.record_delegation_dispatch(delegation_id=did, origin_session="k", origin_ui_session_id="", parent_session_id=None,
                                                        dispatched_at=time.time(), owner=OwnerStamp(pid=1, started_at=1), task={})
        store_a.coordination.record_delegation_completion(delegation_id=did, state="completed", completed_at=time.time(), event={}, result={})
        _one_winner(run_concurrently(lambda: store_a.coordination.claim_delivery(delegation_id=did, claim_id="a"),
                                     lambda: store_b.coordination.claim_delivery(delegation_id=did, claim_id="b")))
        assert store_a.coordination.get_delegation(delegation_id=did).delivery_attempts == 1


def test_a_branch_publishes_its_child_route_and_receipt_together(pair):
    store, _other = pair
    epoch = store.runtime.begin_epoch(instance_id="branch")
    parent = str(local_session_id("default", "user-1", "create-1"))
    store.bindings.reserve(epoch=epoch, binding=make_binding(parent, route="route-parent", request_id="create-1"), owner=None)
    first = store.messages.append(parent, NewMessage(role="user", content="one"))
    store.messages.append(parent, NewMessage(role="assistant", content="reply"))
    store.messages.append(parent, NewMessage(role="user", content="two"))
    row = store.sessions.get(parent)
    outcome = store.runtime.mutate(epoch, principal_id="user-1", session_id=parent, request_id="branch-1", expected_revision=row.runtime_revision,
                                   expected_generation=row.runtime_generation, command=rt.Branch(title="side", through_message_id=int(first) + 1), owner=None)
    child = outcome.result["branched_session_id"]
    assert outcome.result["copied_messages"] == 2
    assert [m.content for m in store.messages.read_transcript(child)] == ["one", "reply"]
    assert store.sessions.get(child).parent_session_id == parent and store.sessions.get(child).title == "side"
    with store.connection() as conn:
        route = conn.execute("SELECT entry_json FROM gateway_routing WHERE scope = '' AND session_key = %s", (store.sessions.get(child).session_key,)).fetchone()
        receipt = conn.execute("SELECT value FROM state_meta WHERE key = %s", (POLICY_PREFIX + child,)).fetchone()
    assert json.loads(route[0])["session_id"] == child and json.loads(receipt[0])["session_id"] == child
    again = store.runtime.mutate(epoch, principal_id="user-1", session_id=parent, request_id="branch-1", expected_revision=row.runtime_revision,
                                 expected_generation=row.runtime_generation, command=rt.Branch(title="side", through_message_id=int(first) + 1), owner=None)
    assert again.replayed and again.result["branched_session_id"] == child
