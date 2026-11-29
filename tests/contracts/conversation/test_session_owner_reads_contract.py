"""Owner-scoped session reads: ``ids_owned_by`` and ``RecentBrowseQuery.user_id``."""

from __future__ import annotations

from persistence import SessionId
from persistence.conversation.messages import NewMessage
from persistence.conversation.sessions import NewSession, RecentBrowseQuery


def _create(store, sid: str, user_id, **kwargs) -> None:
    store.sessions.create(NewSession(session_id=SessionId(sid), source="cli", user_id=user_id, **kwargs))


def _create_with_message(store, sid: str, user_id) -> None:
    _create(store, sid, user_id)
    store.messages.append(SessionId(sid), NewMessage(role="user", content=f"hello {sid}"))


def test_ids_owned_by_returns_only_that_owner(backend, scope_a):
    store = backend.open(scope_a)
    _create(store, "s_a1", "emp_a")
    _create(store, "s_a2", "emp_a")
    _create(store, "s_b1", "emp_b")
    _create(store, "s_null", None)
    assert set(store.sessions.ids_owned_by("emp_a")) == {"s_a1", "s_a2"}
    assert store.sessions.ids_owned_by("") == ()
    assert len(store.sessions.ids_owned_by("emp_a", limit=1)) == 1


def test_ids_owned_by_includes_ended_and_archived(backend, scope_a):
    store = backend.open(scope_a)
    _create(store, "s_ended", "emp_a")
    store.sessions.end(SessionId("s_ended"), "cli_close")
    _create(store, "s_archived", "emp_a")
    store.sessions.set_archived(SessionId("s_archived"), True)
    assert store.sessions.get(SessionId("s_archived")).archived is True
    _create(store, "s_live", "emp_a")
    assert set(store.sessions.ids_owned_by("emp_a")) == {"s_ended", "s_archived", "s_live"}


def test_ids_owned_by_includes_compression_child(backend, scope_a):
    store = backend.open(scope_a)
    _create(store, "root", "emp_a")
    store.sessions.end(SessionId("root"), "compression")
    store.sessions.create(NewSession(session_id=SessionId("tip"), source="cli", parent_session_id=SessionId("root")))
    assert "tip" in store.sessions.ids_owned_by("emp_a")


def test_recent_browse_filters_by_owner(backend, scope_a):
    store = backend.open(scope_a)
    _create_with_message(store, "s_a1", "emp_a")
    _create_with_message(store, "s_b1", "emp_b")
    _create_with_message(store, "s_null", None)
    rows = store.sessions.list_recent_sessions(RecentBrowseQuery(limit=10, user_id="emp_a"))
    assert [r.session_id for r in rows] == ["s_a1"]
    assert len(store.sessions.list_recent_sessions(RecentBrowseQuery(limit=10, user_id=""))) == 0


def test_recent_browse_owner_filter_precedes_candidate_limit(backend, scope_a):
    store = backend.open(scope_a)
    _create_with_message(store, "s_a1", "emp_a")
    for i in range(3):
        _create_with_message(store, f"s_b{i}", "emp_b")
    rows = store.sessions.list_recent_sessions(RecentBrowseQuery(limit=1, candidate_limit=1, user_id="emp_a"))
    assert [r.session_id for r in rows] == ["s_a1"]


def test_recent_browse_without_owner_is_unchanged(backend, scope_a):
    store = backend.open(scope_a)
    _create_with_message(store, "s_a1", "emp_a")
    _create_with_message(store, "s_null", None)
    ids = {r.session_id for r in store.sessions.list_recent_sessions(RecentBrowseQuery(limit=10))}
    assert ids == {"s_a1", "s_null"}
