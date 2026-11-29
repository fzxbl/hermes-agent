"""turn_caller_identity: the one sender rule the MCP ``_meta`` and the internal audit log share."""
from pathlib import Path
from types import SimpleNamespace

import pytest

from gateway.session_context import (
    CallerIdentity, clear_session_vars, reset_session_vars, set_session_vars, turn_caller_identity,
)


@pytest.fixture
def ops_profile_home(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    home = tmp_path / ".hermes" / "profiles" / "ops"
    home.mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(home))
    reset_session_vars()
    return home


@pytest.fixture
def bound():
    tokens = []

    def bind(**session_vars):
        tokens.append(set_session_vars(**session_vars))

    yield bind
    for t in tokens:
        clear_session_vars(t)


def test_gateway_turn_names_its_sender(bound):
    bound(platform="feishu", actor_id="emp_1001", actor_name="Zhang San", session_id="sid_1", profile="ops")
    assert turn_caller_identity() == CallerIdentity(
        user_id="emp_1001", user_name="Zhang San", session_id="sid_1", service="ops")


def test_folded_turn_is_unattributed(bound):
    """Another sender's input joined the running turn: no single actor is left."""
    bound(platform="feishu", actor_id="emp_1001", actor_name="Zhang San", session_id="sid_1", profile="ops",
          turn_event=SimpleNamespace(user_id=""))
    ident = turn_caller_identity()
    assert (ident.user_id, ident.user_name, ident.service) == ("unattributed", "", "ops")


def test_no_gateway_is_system_and_service_falls_back_to_active_profile(ops_profile_home):
    ident = turn_caller_identity()
    assert (ident.user_id, ident.service) == ("system", "ops")


def test_bound_turn_without_profile_falls_back_to_active_profile(ops_profile_home, bound):
    bound(platform="feishu", actor_id="emp_1001", session_id="sid_1")
    assert turn_caller_identity().service == "ops"
