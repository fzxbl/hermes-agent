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
    for extra in ({"around_message_id": 1}, {"query": "kubectl"}):
        denied = _call(db, session_id="s_b", **extra)
        assert denied["success"] is False and denied["error"] == out["error"]
    assert _call(db, session_id="s_a")["success"] is True


def test_legacy_null_owner_session_hidden(store):
    db, tokens = store
    _as(tokens, "emp_a")
    assert "s_null" not in {r["session_id"] for r in _call(db)["results"]}
    assert "s_null" not in json.dumps(_call(db, query="kubectl"))
    assert _call(db, session_id="s_null")["success"] is False


def _only_current(db):
    browse = _call(db)
    assert browse["success"] is True and browse["results"] == []
    assert _call(db, session_id="s_a")["success"] is False
    assert _call(db, session_id=CURRENT)["success"] is True
    found = _call(db, query="kubectl")
    assert found["success"] is True and {r["session_id"] for r in found["results"]} <= {CURRENT}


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


def test_title_match_of_foreign_session_is_dropped(store):
    db, tokens = store
    db.sessions.set_title("s_b", "zorbulon rollout")
    _as(tokens, "emp_a")
    out = _call(db, query="zorbulon rollout")
    assert out["success"] is True and out["results"] == []


@pytest.fixture
def mixed_lineage(store):
    """P (emp_a, ended by a reset) whose child C belongs to emp_b, who sent the message that reset it."""
    db, tokens = store
    seed_session(db, "p_a", "feishu", user_id="emp_a", title="emp_a private plan", end_reason="session_reset")
    (p_msg,) = seed_messages(db, "p_a", {"role": "user", "content": "secret quarterly kubectl plan"})
    seed_session(db, "c_b", "feishu", user_id="emp_b", parent_session_id="p_a")
    seed_messages(db, "c_b", {"role": "user", "content": "hello kubectl from b"})
    _as(tokens, "emp_b")
    return db, p_msg


def test_scroll_never_rebinds_into_another_owners_lineage_parent(mixed_lineage):
    db, p_msg = mixed_lineage
    out = _call(db, session_id="c_b", around_message_id=p_msg)
    assert out["success"] is False and "not found" in out["error"]
    assert "secret quarterly" not in json.dumps(out) and "emp_a private" not in json.dumps(out)


def test_in_session_search_skips_other_owners_lineage_parent(mixed_lineage):
    db, _ = mixed_lineage
    out = _call(db, session_id="c_b", query="kubectl")
    assert out["success"] is True and "secret quarterly" not in json.dumps(out) and "p_a" not in json.dumps(out)


def test_discover_does_not_name_another_owners_lineage_root(mixed_lineage):
    db, _ = mixed_lineage
    out = _call(db, query="kubectl")
    assert out["results"] and "p_a" not in json.dumps(out) and "secret quarterly" not in json.dumps(out)
    titled = _call(db, query="emp_a private plan")
    assert titled["success"] is True and titled["results"] == []
