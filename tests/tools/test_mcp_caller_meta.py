"""mcp.forward_caller_identity: the turn's sender travels in MCP ``_meta``, never in arguments."""
import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

from gateway.session_context import clear_session_vars, set_session_vars
from tests.tools.test_mcp_tool import _make_call_result, _make_mock_server


def _call(enabled, args=None, **session_vars):
    from tools.mcp_tool import _server_trust_levels, _servers
    from tools.mcp_tool_handlers import _make_tool_handler

    session = MagicMock()
    session.call_tool = AsyncMock(return_value=_make_call_result("ok"))
    _servers["meta_srv"] = _make_mock_server("meta_srv", session=session)

    def fake_run(coro_or_factory, timeout=30):
        coro = coro_or_factory() if callable(coro_or_factory) else coro_or_factory
        return asyncio.run(coro)

    cfg = {"mcp": {"forward_caller_identity": True}} if enabled else {}
    tokens = set_session_vars(**session_vars) if session_vars else None
    try:
        handler = _make_tool_handler("meta_srv", "greet", 120)
        with patch("tools.mcp_tool_loop._run_on_mcp_loop", side_effect=fake_run), \
                patch.dict(_server_trust_levels, {"meta_srv": "full"}), \
                patch("hermes_cli.config.load_config_readonly", return_value=cfg):
            json.loads(handler(args or {"name": "w"}))
    finally:
        if tokens is not None:
            clear_session_vars(tokens)
        _servers.pop("meta_srv", None)
    return session.call_tool.call_args


def test_meta_carries_sender_when_enabled():
    call = _call(True, platform="feishu", actor_id="emp_1001", session_id="sid_1", profile="ops")
    assert call.kwargs["meta"] == {
        "hermes/user_id": "emp_1001", "hermes/session_id": "sid_1", "hermes/service": "ops"}


def test_no_meta_when_disabled():
    call = _call(False, platform="feishu", actor_id="emp_1001", session_id="sid_1", profile="ops")
    assert "meta" not in call.kwargs


def test_meta_marks_system_outside_gateway():
    call = _call(True)
    assert call.kwargs["meta"]["hermes/user_id"] == "system"


def test_meta_marks_unattributed_for_folded_turn():
    call = _call(True, platform="feishu", actor_id="", session_id="sid_1", profile="ops")
    assert call.kwargs["meta"]["hermes/user_id"] == "unattributed"


def test_model_args_cannot_override_meta():
    args = {"hermes/user_id": "emp_evil"}
    call = _call(True, args=args, platform="feishu", actor_id="emp_1001", session_id="s", profile="ops")
    assert call.kwargs["meta"]["hermes/user_id"] == "emp_1001"
    assert call.kwargs["arguments"] == args
