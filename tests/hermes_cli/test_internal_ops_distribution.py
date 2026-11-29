"""The internal ops service profile template installs as a distribution and loads the isolation settings."""

from __future__ import annotations

from pathlib import Path

import pytest

from hermes_cli.profile_distribution import install_distribution

OPS_DIST = Path(__file__).resolve().parents[2] / "deploy" / "internal" / "profiles" / "ops"


@pytest.fixture()
def ops_home(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    default_home = tmp_path / ".hermes"
    default_home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(default_home))
    plan = install_distribution(str(OPS_DIST), name="ops")
    monkeypatch.setenv("HERMES_HOME", str(plan.target_dir))
    return plan.target_dir


def test_ops_distribution_installs_and_disables_personal_features(ops_home):
    from gateway.config import load_gateway_config
    from hermes_cli.config import load_config

    cfg = load_config()
    assert cfg["memory"]["memory_enabled"] is False and cfg["memory"]["user_profile_enabled"] is False
    assert cfg["skills"]["creation_nudge_interval"] == 0 and cfg["curator"]["enabled"] is False
    assert cfg["sessions"]["isolate_by_user"] is True and cfg["mcp"]["forward_caller_identity"] is True
    feishu_tools = cfg["platform_toolsets"]["feishu"]
    assert feishu_tools
    assert "memory" not in feishu_tools and "session_search" not in feishu_tools
    assert "cronjob" not in feishu_tools and "kanban" not in feishu_tools
    from hermes_cli.tools_config import CONFIGURABLE_TOOLSETS

    assert set(feishu_tools) <= {key for key, _, _ in CONFIGURABLE_TOOLSETS}
    assert {"hermes-lark-streaming", "internal-service"} <= set(cfg["plugins"]["enabled"])

    gateway = load_gateway_config()
    assert gateway.group_sessions_per_user is True and gateway.thread_sessions_per_user is True


def _feishu_row():
    from hermes_cli.left_core_migration import LEFT_CORE

    return next(f for f in LEFT_CORE if f.plugin == "feishu")


def _give_feishu_credentials(home: Path) -> None:
    (home / ".env").write_text("FEISHU_APP_ID=cli_x\nFEISHU_APP_SECRET=secret\n", encoding="utf-8")


def test_ops_profile_does_not_auto_install_official_feishu(ops_home):
    from hermes_cli.left_core_migration import feature_in_use

    _give_feishu_credentials(ops_home)
    assert not feature_in_use(_feishu_row(), ops_home)


def test_feishu_credentials_alone_would_trigger_auto_install(ops_home):
    """Positive control: without the plugins.disabled keys the migration treats these credentials as Feishu use."""
    import hermes_yaml as yaml
    from hermes_cli.left_core_migration import feature_in_use

    _give_feishu_credentials(ops_home)
    cfg_path = ops_home / "config.yaml"
    cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    cfg["plugins"]["disabled"] = ["feishu"]
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    assert feature_in_use(_feishu_row(), ops_home)
