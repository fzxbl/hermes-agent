"""A recovery reopen racing a stalled compressor's refresh on one expired compression lock: exactly one wins.

``reopen_orphaned_compression`` deletes an expired lock and revives the parent; ``refresh_compression_lock`` revives the
same row by holder. On the live backend the two run on different pooled connections, so the correctness cannot rest on
serialization: the reopen row-locks the lock row (``FOR UPDATE``) before its expiry test, so a refresh cannot slip in
between the read and the delete. Each round is a fresh session, so whatever the interleaving neither "both win" nor
"both lose" is ever allowed. Reads ``HERMES_TEST_POSTGRES_URL`` and skips cleanly when it is absent or unreachable.
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence import SessionId
from persistence.conversation.sessions import NewSession
from persistence.core.context import ProfileScope
from persistence.postgres import PostgresBackend
from tests.contracts._concurrency import run_concurrently

ROUNDS = 25
HOLDER = "compressor"


@pytest.fixture
def racers(tmp_path):
    url = os.environ.get("HERMES_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("HERMES_TEST_POSTGRES_URL not set")
    try:
        psycopg.connect(url, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"test postgres unreachable: {exc}")
    scope = ProfileScope(profile_dir=tmp_path / "clock", name="clock")
    schema = f"hermes_clk_{uuid.uuid4().hex[:12]}"
    backends = [PostgresBackend({scope.hermes_home_key: schema}, url) for _ in range(2)]
    try:
        yield tuple(backend.open(scope) for backend in backends)
    finally:
        for backend in backends:
            backend.close()
        with psycopg.connect(url, autocommit=True) as cleanup:
            cleanup.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def _expired_lock(store, sid: str) -> None:
    """A compression lock held by HOLDER whose TTL has already lapsed (the stalled-compressor shape), without sleeping."""
    assert store.coordination.try_acquire_compression_lock(session_id=SessionId(sid), holder=HOLDER, ttl_seconds=300.0)
    with store.connection() as conn:
        conn.execute("UPDATE compression_locks SET expires_at = 1.0 WHERE session_id = %s", (sid,))


def test_reopen_racing_a_refresh_on_an_expired_lock_lets_exactly_one_win(racers):
    first, second = racers
    for round_ in range(ROUNDS):
        sid = f"s-clk-{round_}"
        first.sessions.create(NewSession(session_id=SessionId(sid), source="cli"))
        first.sessions.end(SessionId(sid), "compression")
        _expired_lock(first, sid)

        reopened, refreshed = run_concurrently(
            lambda: first.lineage.reopen_orphaned_compression(SessionId(sid)),
            lambda: second.coordination.refresh_compression_lock(session_id=SessionId(sid), holder=HOLDER, ttl_seconds=60.0),
        )
        holder = first.coordination.get_compression_lock_holder(session_id=SessionId(sid))
        parent = first.sessions.get(SessionId(sid))
        # CONTRACT: the expired row is won once; never both, never neither.
        assert (reopened, refreshed) in {(True, False), (False, True)}, (round_, reopened, refreshed)
        if reopened:
            assert holder is None and parent.ended_at is None
        else:
            assert holder == HOLDER and parent.end_reason == "compression"
