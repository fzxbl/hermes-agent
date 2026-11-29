"""Internal service plugin: no skill writes, admin-only scheduled tasks, and a per-tool-call audit log.

The audit file is ``<profile home>/logs/audit.jsonl``, resolved on every call because one process
serves many profiles; each record is also logged at INFO on ``<module>.audit`` for log collection.
``args`` and ``result`` are never recorded (they may hold secrets). Who called is
``gateway.session_context.turn_caller_identity``, the same rule MCP ``_meta`` uses.

``gateway.*`` is not in the published plugin API: an import failure makes the loader skip this
plugin and every guard here fails open, so run tests/plugins/test_internal_service_plugin.py
after every rebase.
"""

import json
import logging
import os
from datetime import UTC, datetime
from typing import Optional

from gateway.config_loader import platform_blocks
from gateway.session_context import bound_session_env, turn_caller_identity
from gateway.slash_access import policy_for_chat_type
from hermes_constants import get_hermes_home

logger = logging.getLogger(__name__)
audit_logger = logging.getLogger(f"{__name__}.audit")

_SKILL_WRITE_MESSAGE = "This service does not allow creating or editing skills."
_CRON_ADMIN_MESSAGE = "Scheduled tasks are limited to service administrators."


def _refuse_skill_write() -> Optional[str]:
    return _SKILL_WRITE_MESSAGE


def _refuse_cron_to_non_admin() -> Optional[str]:
    """Scheduled tasks belong to the platform's slash-command admins (``allow_admin_from`` in a DM,
    ``group_allow_admin_from`` in a group), read from config on every call. No bound platform is an
    operator context (CLI, the cron runner itself); any other caller not explicitly on the list,
    including a folded multi-sender turn or a profile with no list, is refused."""
    platform = bound_session_env("HERMES_SESSION_PLATFORM")
    if not platform:
        return None
    block = platform_blocks(get_hermes_home()).get(platform) or {}
    policy = policy_for_chat_type(block.get("extra"), bound_session_env("HERMES_SESSION_CHAT_TYPE"))
    if policy.enabled and turn_caller_identity().user_id in policy.admin_user_ids:
        return None
    return _CRON_ADMIN_MESSAGE


# ``cronjob`` is the legacy name model_tools aliases to ``cronjob_manage``; the agent loop fires
# pre_tool_call with the name the model sent, so both are gated.
_GUARDS = {"skill_manage": _refuse_skill_write, "cronjob_manage": _refuse_cron_to_non_admin,
           "cronjob": _refuse_cron_to_non_admin}


def guard_tool_call(tool_name: str, **kwargs) -> Optional[dict]:
    guard = _GUARDS.get(tool_name)
    message = guard() if guard else None
    return {"action": "block", "message": message} if message else None


def _append_owner_only(path, line: str) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    with os.fdopen(fd, "a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def write_audit_record(tool_name: str, **kwargs) -> None:
    caller = turn_caller_identity()
    record = {
        "ts": datetime.now(UTC).isoformat(),
        "user_id": caller.user_id,
        "user_name": caller.user_name,
        "service": caller.service,
        "session_id": caller.session_id or kwargs.get("session_id", ""),
        "tool_name": tool_name,
        "tool_call_id": kwargs.get("tool_call_id", ""),
        "status": kwargs.get("status"),
        "duration_ms": kwargs.get("duration_ms"),
        "error_type": kwargs.get("error_type"),
    }
    line = json.dumps(record, ensure_ascii=False)
    audit_logger.info("%s", line)
    path = get_hermes_home() / "logs" / "audit.jsonl"
    try:
        _append_owner_only(path, line)
    except OSError as exc:
        logger.warning("internal-service: audit write to %s failed: %s", path, exc)


def register(ctx) -> None:
    ctx.register_hook("pre_tool_call", guard_tool_call)
    ctx.register_hook("post_tool_call", write_audit_record)
