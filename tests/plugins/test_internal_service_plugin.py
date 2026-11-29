"""internal-service plugin (deploy/internal/plugins/): skill-write block, admin-only scheduled tasks
and the audit log, driven through real plugin discovery from a temp HERMES_HOME."""

import json
import logging
import shutil
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

import hermes_yaml as yaml
from gateway.session_context import clear_session_vars, reset_session_vars, set_session_vars
from hermes_cli import plugins as pmod

PLUGIN_SRC = Path(__file__).resolve().parents[2] / "deploy" / "internal" / "plugins" / "internal-service"
_CRON_REFUSAL = "Scheduled tasks are limited to service administrators."
_CONFIG = {
    "plugins": {"enabled": ["internal-service"]},
    "mcp": {"forward_caller_identity": True},
    "gateway": {"platforms": {"feishu": {"extra": {
        "allow_admin_from": ["emp_admin"], "group_allow_admin_from": ["emp_group_admin"]}}}},
}


@pytest.fixture
def home(tmp_path, monkeypatch):
    """The ``ops`` profile home, so the active-profile fallback names a real service."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    home = tmp_path / ".hermes" / "profiles" / "ops"
    (home / "plugins").mkdir(parents=True)
    shutil.copytree(PLUGIN_SRC, home / "plugins" / "internal-service")
    (home / "config.yaml").write_text(yaml.safe_dump(_CONFIG))
    monkeypatch.setenv("HERMES_HOME", str(home))
    reset_session_vars()
    return home


@pytest.fixture
def mgr(home, monkeypatch):
    m = pmod.PluginManager()
    m.discover_and_load()
    assert m._plugins["internal-service"].enabled
    monkeypatch.setattr(pmod, "_plugin_manager", m)  # model_tools dispatch goes through this manager
    return m


@pytest.fixture
def bound():
    tokens = []

    def bind(**session_vars):
        tokens.append(set_session_vars(**session_vars))

    yield bind
    for t in tokens:
        clear_session_vars(t)


def _feishu(bound, actor_id, chat_type="dm", **extra):
    bound(platform="feishu", chat_type=chat_type, actor_id=actor_id, actor_name="Zhang San",
          session_id="s1", **extra)


def _post(mgr):
    mgr.invoke_hook("post_tool_call", tool_name="terminal", args={"command": "SECRET"},
                    result="SECRET-OUT", session_id="s1", tool_call_id="c1",
                    duration_ms=12, status="ok", error_type=None)


def _records(home: Path):
    return [json.loads(x) for x in (home / "logs" / "audit.jsonl").read_text().splitlines()]


def _blocked(mgr, tool_name):
    res = mgr.invoke_hook("pre_tool_call", tool_name=tool_name, args={}, session_id="s1")
    return [r["message"] for r in res if isinstance(r, dict) and r.get("action") == "block"]


def test_skill_manage_is_blocked(mgr):
    assert _blocked(mgr, "skill_manage") == ["This service does not allow creating or editing skills."]


def test_other_tools_not_blocked(mgr, bound):
    _feishu(bound, "emp_1001")
    assert _blocked(mgr, "skill_view") == [] and _blocked(mgr, "terminal") == []


@pytest.mark.parametrize(("actor", "chat_type"), [("emp_1001", "dm"), ("emp_group_admin", "dm"),
                                                  ("emp_admin", "group"), ("", "dm")])
def test_cronjob_refused_to_non_admin_sender(mgr, bound, actor, chat_type):
    """A scope's admin list is that scope's alone; an empty actor fails closed."""
    _feishu(bound, actor, chat_type)
    assert _blocked(mgr, "cronjob_manage") == [_CRON_REFUSAL]
    assert _blocked(mgr, "cronjob") == [_CRON_REFUSAL]  # legacy name the model may still send


@pytest.mark.parametrize(("actor", "chat_type"), [("emp_admin", "dm"), ("emp_group_admin", "group")])
def test_cronjob_allowed_for_admin(mgr, bound, actor, chat_type):
    _feishu(bound, actor, chat_type)
    assert _blocked(mgr, "cronjob_manage") == []


def test_cronjob_refused_when_another_sender_folded_into_admin_turn(mgr, bound):
    _feishu(bound, "emp_admin", turn_event=SimpleNamespace(user_id=""))
    assert _blocked(mgr, "cronjob_manage") == [_CRON_REFUSAL]


def test_cronjob_refused_when_no_admin_is_configured(mgr, bound, home):
    (home / "config.yaml").write_text(yaml.safe_dump({"plugins": {"enabled": ["internal-service"]}}))
    _feishu(bound, "emp_admin")
    assert _blocked(mgr, "cronjob_manage") == [_CRON_REFUSAL]


def test_cronjob_allowed_outside_a_gateway_turn(mgr):
    """CLI and the cron runner bind no platform: operator contexts."""
    assert _blocked(mgr, "cronjob_manage") == []


def test_audit_record_written_per_call(mgr, bound, home):
    _feishu(bound, "emp_1001", profile="ops")
    _post(mgr)
    raw = (home / "logs" / "audit.jsonl").read_text()
    rec = _records(home)[-1]
    assert rec["user_id"] == "emp_1001" and rec["user_name"] == "Zhang San"
    assert rec["service"] == "ops" and rec["tool_name"] == "terminal"
    assert rec["session_id"] == "s1" and rec["tool_call_id"] == "c1" and rec["duration_ms"] == 12
    assert "args" not in rec and "result" not in rec and "SECRET" not in raw


def test_audit_user_defaults_to_system(mgr, home):
    _post(mgr)
    assert _records(home)[-1]["user_id"] == "system"


def test_audit_file_is_owner_only(mgr, home):
    _post(mgr)
    assert stat.S_IMODE((home / "logs" / "audit.jsonl").stat().st_mode) == 0o600
    assert stat.S_IMODE((home / "logs").stat().st_mode) == 0o700


def test_audit_record_also_logged(mgr, home, caplog):
    with caplog.at_level(logging.INFO):
        _post(mgr)
    logged = [json.loads(r.getMessage()) for r in caplog.records if r.name.endswith(".audit")]
    assert logged == _records(home)


def test_audit_follows_profile_home(mgr, bound, home, tmp_path, monkeypatch):
    _feishu(bound, "emp_1001")
    _post(mgr)
    other = tmp_path / "other"
    other.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(other))
    _post(mgr)
    assert len(_records(home)) == 1
    assert len(_records(other)) == 1


@pytest.mark.parametrize("folded", [True, False])
def test_audit_and_mcp_meta_name_the_same_caller(mgr, bound, home, folded):
    """Folded multi-sender turn and no gateway at all: both identity logs agree on who and which service."""
    from tools.mcp_tool_errors import caller_identity_meta

    if folded:  # a single-profile gateway binds no profile: the service falls back to HERMES_HOME's
        _feishu(bound, "emp_1001", turn_event=SimpleNamespace(user_id=""))
    _post(mgr)
    rec, meta = _records(home)[-1], caller_identity_meta()
    assert (rec["user_id"], rec["service"]) == (meta["hermes/user_id"], meta["hermes/service"])
    assert rec["user_id"] == ("unattributed" if folded else "system") and rec["service"] == "ops"


def test_blocked_tool_call_is_audited(mgr, bound, home):
    from model_tools import handle_function_call

    _feishu(bound, "emp_1001", profile="ops")
    out = json.loads(handle_function_call("skill_manage", {"action": "create", "name": "x"},
                                          session_id="s1", tool_call_id="c9"))
    assert "does not allow creating or editing skills" in json.dumps(out)
    out = json.loads(handle_function_call("cronjob", {"action": "list"}, session_id="s1", tool_call_id="c10"))
    assert _CRON_REFUSAL in json.dumps(out)
    recs = {r["tool_call_id"]: r for r in _records(home)}
    assert recs["c10"]["tool_name"] == "cronjob_manage"
    assert recs["c9"]["status"] == "blocked" and recs["c9"]["tool_name"] == "skill_manage"
    assert recs["c10"]["status"] == "blocked" and recs["c10"]["user_id"] == "emp_1001"
