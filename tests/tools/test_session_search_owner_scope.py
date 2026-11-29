"""``sessions.isolate_by_user``: ``session_search`` reads only the sender's own sessions (plus the live one)."""

import json

import pytest

from gateway.session_context import clear_session_vars, set_session_vars
from hermes_constants import reset_hermes_home_override, set_hermes_home_override
from persistence_assembly import open_persistence, profile_scope
from tests.fixtures.storage_seed import seed_messages, seed_session
from tools.session_search_tool import session_search

CURRENT = "s_now"


def _build(tmp_path, monkeypatch, *, isolate=True):
    home = tmp_path / "home"
    home.mkdir()
    (home / "config.yaml").write_text("sessions:\n  isolate_by_user: true\n" if isolate else "{}\n", encoding="utf-8")
    monkeypatch.setenv("HERMES_HOME", str(home))
    token = set_hermes_home_override(home)
    ctx = open_persistence(profile_scope(home=home))
    db = ctx.__enter__()
    for sid, owner in (("s_a", "emp_a"), ("s_b", "emp_b"), ("s_null", None), (CURRENT, "emp_a")):
        seed_session(db, sid, "feishu", user_id=owner)
        seed_messages(db, sid, {"role": "user", "content": f"how to run kubectl in {sid}"})
    return db, ctx, token


@pytest.fixture
def store(tmp_path, monkeypatch):
    db, ctx, token = _build(tmp_path, monkeypatch)
    tokens = []
    yield db, tokens
    if tokens:
        clear_session_vars(tokens[0])
    ctx.__exit__(None, None, None)
    reset_hermes_home_override(token)


def _as(tokens, actor):
    tokens.append(set_session_vars(platform="feishu", user_id=actor, actor_id=actor, session_id=CURRENT))


def _call(db, **kw):
    return json.loads(session_search(persistence=db, current_session_id=CURRENT, **kw))


def test_browse_lists_only_own_sessions(store):
    db, tokens = store
    _as(tokens, "emp_a")
    assert {r["session_id"] for r in _call(db)["results"]} == {"s_a"}


def test_discover_finds_only_own_messages(store):
    db, tokens = store
    _as(tokens, "emp_a")
    out = _call(db, query="kubectl")
    assert out["results"] and {r["session_id"] for r in out["results"]} <= {"s_a"}


def test_read_other_users_session_looks_missing(store):
    db, tokens = store
    _as(tokens, "emp_a")
    out = _call(db, session_id="s_b")
    assert out["success"] is False and "not found" in out["error"]
    assert out["error"] == _call(db, session_id="s_nope")["error"].replace("s_nope", "s_b")
    assert _call(db, session_id="s_b", around_message_id=1)["success"] is False
    assert _call(db, session_id="s_b", query="kubectl")["success"] is False
    assert _call(db, session_id="s_a")["success"] is True


def test_legacy_null_owner_session_hidden(store):
    db, tokens = store
    _as(tokens, "emp_a")
    assert "s_null" not in {r["session_id"] for r in _call(db)["results"]}
    assert "s_null" not in json.dumps(_call(db, query="kubectl"))
    assert _call(db, session_id="s_null")["success"] is False


def _only_current(db):
    assert _call(db)["results"] == []
    assert _call(db, session_id="s_a")["success"] is False
    assert _call(db, session_id=CURRENT)["success"] is True
    hits = _call(db, query="kubectl").get("results", [])
    assert {r["session_id"] for r in hits} <= {CURRENT}


def test_folded_turn_reads_only_current_session(store):
    db, tokens = store
    _as(tokens, "")
    _only_current(db)


def test_no_gateway_sender_reads_only_current_session(store):
    db, _tokens = store
    _only_current(db)


def test_isolation_off_keeps_upstream_behaviour(tmp_path, monkeypatch):
    db, ctx, token = _build(tmp_path, monkeypatch, isolate=False)
    tokens = []
    try:
        _as(tokens, "emp_a")
        assert "s_b" in {r["session_id"] for r in _call(db)["results"]}
    finally:
        clear_session_vars(tokens[0])
        ctx.__exit__(None, None, None)
        reset_hermes_home_override(token)
