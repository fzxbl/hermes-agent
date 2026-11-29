"""Internal service plugin: no skill writes, plus a per-tool-call audit log.

The audit file is ``<profile home>/logs/audit.jsonl``, resolved on every call because one
process serves many profiles. ``args`` and ``result`` are never recorded (they may hold secrets).
"""

import json
import logging
from datetime import UTC, datetime
from typing import Optional

from gateway.session_context import bound_session_env
from hermes_constants import get_hermes_home

logger = logging.getLogger(__name__)

_SKILL_WRITE_TOOL = "skill_manage"
_BLOCK_MESSAGE = "This service does not allow creating or editing skills."


def block_skill_writes(tool_name: str, **kwargs) -> Optional[dict]:
    if tool_name == _SKILL_WRITE_TOOL:
        return {"action": "block", "message": _BLOCK_MESSAGE}
    return None


def write_audit_record(tool_name: str, **kwargs) -> None:
    record = {
        "ts": datetime.now(UTC).isoformat(),
        "user_id": bound_session_env("HERMES_SESSION_ACTOR_ID") or "system",
        "user_name": bound_session_env("HERMES_SESSION_ACTOR_NAME"),
        "service": bound_session_env("HERMES_SESSION_PROFILE"),
        "session_id": kwargs.get("session_id", ""),
        "tool_name": tool_name,
        "tool_call_id": kwargs.get("tool_call_id", ""),
        "status": kwargs.get("status"),
        "duration_ms": kwargs.get("duration_ms"),
        "error_type": kwargs.get("error_type"),
    }
    path = get_hermes_home() / "logs" / "audit.jsonl"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    except OSError as exc:
        logger.warning("internal-service: audit write to %s failed: %s", path, exc)


def register(ctx) -> None:
    ctx.register_hook("pre_tool_call", block_skill_writes)
    ctx.register_hook("post_tool_call", write_audit_record)
