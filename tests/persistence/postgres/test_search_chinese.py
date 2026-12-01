"""Chinese, combining-mark and quoted-prefix search on the live Postgres backend, and the scope each stays inside.

Rows are written through the public ``sessions`` / ``messages`` verbs of two profiles (one schema each) and read back through
``search``; a query finds its own profile's rows and never the other's. Reads ``HERMES_TEST_POSTGRES_URL`` and skips cleanly when
it is absent or unreachable.
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from psycopg import sql

from persistence import SessionId
from persistence.conversation.messages import NewMessage
from persistence.conversation.sessions import NewSession
from persistence.core.context import ProfileScope
from persistence.postgres import PostgresBackend

T0 = 1_790_000_000.0


@pytest.fixture
def stores(tmp_path):
    url = os.environ.get("HERMES_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("HERMES_TEST_POSTGRES_URL not set")
    try:
        psycopg.connect(url, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"test postgres unreachable: {exc}")
    tag = uuid.uuid4().hex[:12]
    scopes = [ProfileScope(profile_dir=tmp_path / name, name=name) for name in ("zh_a", "zh_b")]
    schemas = {scope.hermes_home_key: f"hermes_zh_{tag}_{i}" for i, scope in enumerate(scopes)}
    backend = PostgresBackend(schemas, url)
    try:
        yield tuple(backend.open(scope) for scope in scopes)
    finally:
        backend.close()
        with psycopg.connect(url, autocommit=True) as cleanup:
            for schema in schemas.values():
                cleanup.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def _plant(store, session_id, bodies):
    sid = SessionId(session_id)
    store.sessions.create(NewSession(sid, "cli"))
    return {store.messages.append(sid, NewMessage("user", body, T0 + i)): body for i, body in enumerate(bodies)}


def _found(store, query):
    return sorted(hit.snippet for hit in store.search.search_messages(query))


def test_chinese_substring_hits_its_own_scope_only(stores):
    store_a, store_b = stores
    rows = _plant(store_a, "zh", ["值班运维日志", "广西漓江的风景", "unrelated english"])
    _plant(store_b, "zh", ["另一个档案的运维记录", "运维日志在别处"])
    # Two CJK characters: any-word substring route, snippet unmarked.
    assert _found(store_a, "运维") == ["值班运维日志"]
    # Three or more: the trigram substring route marks the match.
    assert _found(store_a, "运维日志") == ["值班>>>运维日志<<<"]
    assert _found(store_a, "漓江风") == []
    (hit,) = store_a.search.search_messages("运维", fields=["id", "session_id"])
    assert rows[hit.message_id] == "值班运维日志" and hit.session_id == "zh"
    # The other profile reads its own rows only.
    assert _found(store_b, "运维日志") == [">>>运维日志<<<在别处"]
    assert _found(store_b, "漓江") == []


def test_combining_marks_stay_part_of_the_searched_text(stores):
    store_a, store_b = stores
    rows = _plant(store_a, "marks", ["山水湖İ", "山水湖i̇", "山水湖İ", "山水湖i"])
    _plant(store_b, "marks", ["山水湖i̇ other profile"])
    order = list(rows)
    for query, expected in (("山水湖i̇", [0, 1]), ('"山水湖i̇"', [0, 1]), ("山水湖i", [0, 1, 3])):
        found = sorted(order.index(hit.message_id) for hit in store_a.search.search_messages(query))
        assert found == expected, query
    assert len(store_b.search.search_messages("山水湖i̇")) == 1


def test_quoted_prefix_keeps_the_match_set_inside_the_scope(stores):
    store_a, store_b = stores
    _plant(store_a, "quoted", ["quick brown fox", "quick brood fox", "zebra quick", "zeb quick"])
    _plant(store_b, "quoted", ["quick bronco elsewhere", "zebra elsewhere"])
    assert sorted(h.snippet.replace(">>>", "").replace("<<<", "") for h in store_a.search.search_messages('"quick bro"*')) == [
        "quick brood fox", "quick brown fox"]
    assert len(store_a.search.search_messages('"zeb"*')) == 2
    assert len(store_b.search.search_messages('"zeb"*')) == 1
    assert store_b.search.search_messages('"quick bro"*')[0].snippet == ">>>quick bronco<<< elsewhere"
