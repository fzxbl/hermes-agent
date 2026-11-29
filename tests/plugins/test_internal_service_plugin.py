"""internal-service plugin (deploy/internal/plugins/): skill-write block and audit log,
driven through real plugin discovery from a temp HERMES_HOME."""

import json
import shutil
from pathlib import Path

import pytest

import hermes_yaml as yaml
from gateway.session_context import clear_session_vars, set_session_vars
from hermes_cli import plugins as pmod

PLUGIN_SRC = Path(__file__).resolve().parents[2] / "deploy" / "internal" / "plugins" / "internal-service"


def _make_home(root: Path) -> Path:
    home = root / "home"
    (home / "plugins").mkdir(parents=True)
    shutil.copytree(PLUGIN_SRC, home / "plugins" / "internal-service")
    (home / "config.yaml").write_text(yaml.safe_dump({"plugins": {"enabled": ["internal-service"]}}))
    return home


@pytest.fixture
def mgr(tmp_path, monkeypatch):
    home = _make_home(tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(home))
    m = pmod.PluginManager()
    m.discover_and_load()
    assert m._plugins["internal-service"].enabled
    return m


@pytest.fixture
def actor():
    tokens = set_session_vars(actor_id="emp_1001", actor_name="Zhang San", profile="ops")
    yield
    clear_session_vars(tokens)


def _post(mgr):
    mgr.invoke_hook("post_tool_call", tool_name="terminal", args={"command": "SECRET"},
                    result="SECRET-OUT", session_id="s1", tool_call_id="c1",
                    duration_ms=12, status="ok", error_type=None)


def _records(home: Path):
    return [json.loads(x) for x in (home / "logs" / "audit.jsonl").read_text().splitlines()]


def test_skill_manage_is_blocked(mgr):
    res = mgr.invoke_hook("pre_tool_call", tool_name="skill_manage", args={}, session_id="s1")
    assert {"action": "block", "message": "This service does not allow creating or editing skills."} in res


def test_other_tools_not_blocked(mgr):
    res = mgr.invoke_hook("pre_tool_call", tool_name="skill_view", args={}, session_id="s1")
    assert not [r for r in res if isinstance(r, dict) and r.get("action") == "block"]


def test_audit_record_written_per_call(mgr, actor, tmp_path):
    _post(mgr)
    raw = (tmp_path / "home" / "logs" / "audit.jsonl").read_text()
    rec = _records(tmp_path / "home")[-1]
    assert rec["user_id"] == "emp_1001" and rec["user_name"] == "Zhang San"
    assert rec["service"] == "ops" and rec["tool_name"] == "terminal"
    assert rec["session_id"] == "s1" and rec["tool_call_id"] == "c1" and rec["duration_ms"] == 12
    assert "args" not in rec and "result" not in rec and "SECRET" not in raw


def test_audit_user_defaults_to_system(mgr, tmp_path):
    _post(mgr)
    assert _records(tmp_path / "home")[-1]["user_id"] == "system"


def test_audit_follows_profile_home(mgr, actor, tmp_path, monkeypatch):
    _post(mgr)
    other = tmp_path / "other"
    other.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(other))
    _post(mgr)
    assert len(_records(tmp_path / "home")) == 1
    assert len(_records(other)) == 1
