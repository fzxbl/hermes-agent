"""The import payload validation of ``import_sessions`` and ``import_foreign_history``: size, shape and type checks over the
whole payload, producing normalized items or one error per rejected entry. Pure functions; the writer is ``portability``."""

from __future__ import annotations

import json
import math
from typing import Any, Optional

from hermes_cli.timefmt import coerce_epoch
from persistence.housekeeping.maintenance import (
    IMPORT_MAX_MESSAGES_PER_SESSION, IMPORT_MAX_SESSION_BYTES, IMPORT_MAX_TOTAL_BYTES, IMPORT_MAX_TOTAL_MESSAGES,
)

__all__ = [
    "IMPORT_FLAG_COLS", "IMPORT_FLOAT_COLS", "IMPORT_INT_COLS", "IMPORT_MESSAGE_JSON_FIELDS", "IMPORT_PASSTHROUGH_COLS",
    "coerce_or", "import_float_or_finite", "import_int_or_bounded", "validate_import_payload",
]

# Postgres ``bigint`` bounds: a wider integer cannot be bound.
_INT_MIN = -(1 << 63)
_INT_MAX = (1 << 63) - 1

_SESSION_TEXT_FIELDS = (
    "source", "user_id", "model", "system_prompt", "end_reason", "cwd", "git_branch", "git_repo_root", "billing_provider",
    "billing_base_url", "billing_mode", "cost_status", "cost_source", "pricing_version", "title",
)
# ``role`` is validated separately (non-empty string).
_MESSAGE_TEXT_FIELDS = (
    "tool_call_id", "tool_name", "effect_disposition", "finish_reason", "reasoning", "reasoning_content", "platform_message_id", "message_id",
)
IMPORT_MESSAGE_JSON_FIELDS = ("reasoning_details", "codex_reasoning_items", "codex_message_items", "absorbed_message_uids", "tool_call_uids")
# Columns copied verbatim from the payload; typed columns are converted by the writer.
IMPORT_PASSTHROUGH_COLS = (
    "user_id", "model", "model_config", "end_reason", "cwd", "git_branch", "git_repo_root", "billing_provider", "billing_base_url",
    "billing_mode", "cost_status", "cost_source", "pricing_version", "title",
)
IMPORT_INT_COLS = ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "reasoning_tokens", "api_call_count")
IMPORT_FLOAT_COLS = ("ended_at", "estimated_cost_usd", "actual_cost_usd")
# Flags a restore must keep: pinned/hidden/auto_archived drive the prune, listings and resume-unarchive.
IMPORT_FLAG_COLS = ("archived", "auto_archived", "pinned", "hidden")


def _text_or_none(value: Any, field: str) -> Optional[str]:
    if value is None or isinstance(value, str):
        return value
    raise ValueError(f"{field} must be a string")


def _int_or_none(value: Any, field: str) -> Optional[int]:
    try:
        return None if value is None else int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} must be an integer") from exc


def _non_finite_path(value: Any, path: str) -> Optional[str]:
    """The first path of a NaN/inf number anywhere in decoded JSON data, else None. Iterative, so crafted nesting cannot
    overflow the stack."""
    pending = [(value, path)]
    while pending:
        current, current_path = pending.pop()
        if isinstance(current, float) and not math.isfinite(current):
            return current_path
        if isinstance(current, dict):
            pending.extend((child, f"{current_path}.{key}") for key, child in current.items())
        elif isinstance(current, list):
            pending.extend((child, f"{current_path}[{key}]") for key, child in enumerate(current))
    return None


def _load_json(value: str, path: str) -> Any:
    """``json.loads`` that refuses NaN/Infinity anywhere in the decoded value (``1e309`` decodes to ``inf``, which strict
    serializers reject and cost analytics mis-handle)."""
    parsed = json.loads(value)
    if (bad := _non_finite_path(parsed, path)) is not None:
        raise ValueError(f"non-finite number at {bad}")
    return parsed


def _json_object_or_none(value: Any, field: str) -> Optional[str]:
    if value is None:
        return None
    path = f"session.{field}"
    if isinstance(value, str):
        try:
            parsed = _load_json(value, path)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{field} must be valid JSON") from exc
        if not isinstance(parsed, dict):
            raise ValueError(f"{field} must be a JSON object")
        return value
    if not isinstance(value, dict):
        raise ValueError(f"{field} must be a JSON object")
    if _non_finite_path(value, path) is not None:
        raise ValueError(f"non-finite number at {path}")
    try:
        return json.dumps(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} must be JSON serializable") from exc


def coerce_or(value: Any, cast: Any, default: Any) -> Any:
    """``cast(value)``; ``default`` for None or an unparsable value."""
    try:
        return default if value is None else cast(value)
    except (TypeError, ValueError):
        return default


def import_int_or_bounded(value: Any, default: int) -> int:
    """An int column: in the ``bigint`` range or ``default`` (never fails the import)."""
    number = coerce_or(value, int, default)
    if number is None or isinstance(number, bool) or not _INT_MIN <= number <= _INT_MAX:
        return default
    return number


def import_float_or_finite(value: Any) -> Optional[float]:
    """A float column: a finite float or None (never fails the import); missing stays missing."""
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _check_content(content: Any, message_path: str) -> None:
    """Scalar message content must be bindable and later serializable."""
    if isinstance(content, int) and not isinstance(content, bool) and not _INT_MIN <= content <= _INT_MAX:
        raise ValueError(f"{message_path}.content is outside the 64-bit integer range")
    if isinstance(content, float) and not math.isfinite(content):
        raise ValueError(f"non-finite number at {message_path}.content")
    if isinstance(content, (bytes, bytearray)):
        raise ValueError(f"{message_path}.content must be a string, list, object, finite number, or null")


def _normalize_message(message: dict[str, Any], index: int) -> dict[str, Any]:
    """Type-check one payload message; raises ValueError naming the offending field."""
    clean = dict(message)
    role = clean.get("role")
    if not isinstance(role, str) or not role:
        raise ValueError(f"messages[{index}].role must be a non-empty string")
    for field in _MESSAGE_TEXT_FIELDS:
        clean[field] = _text_or_none(clean.get(field), field)
    token_count = _int_or_none(clean.get("token_count"), "token_count")
    if token_count is not None and not _INT_MIN <= token_count <= _INT_MAX:
        raise ValueError("token_count is outside the 64-bit integer range")
    clean["token_count"] = token_count
    path = f"session.messages[{index}]"
    timestamp = clean.get("timestamp")
    if timestamp is not None and coerce_epoch(timestamp, field="messages[].timestamp") is None:
        raise ValueError(f"{path}.timestamp must be a supported Unix timestamp")
    _check_content(clean.get("content"), path)
    for field in IMPORT_MESSAGE_JSON_FIELDS:
        value = clean.get(field)
        if isinstance(value, str):
            # Malformed JSON text persists verbatim (readers fall back); only a PARSED non-finite number is rejected, since it
            # would break strict JSON serializers once decoded back out of the row.
            try:
                _load_json(value, f"{path}.{field}")
            except json.JSONDecodeError:
                pass
        elif value is not None and (bad := _non_finite_path(value, f"{path}.{field}")) is not None:
            raise ValueError(f"non-finite number at {bad}")
    return clean


def _normalize_session(raw: dict[str, Any], session_id: str, messages: list) -> dict[str, Any]:
    """Type-check one payload session and its messages; raises ValueError."""
    clean = dict(raw)
    clean["id"] = session_id
    clean["model_config"] = _json_object_or_none(clean.get("model_config"), "model_config")
    for field in ("parent_session_id", *_SESSION_TEXT_FIELDS):
        clean[field] = _text_or_none(clean.get(field), field)
    started_at = clean.get("started_at")
    if started_at is not None and coerce_epoch(started_at, field="started_at") is None:
        raise ValueError("session.started_at must be a supported Unix timestamp")
    for field in IMPORT_FLOAT_COLS:
        value = clean.get(field)
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"non-finite number at session.{field}")
    for field in IMPORT_INT_COLS:
        value = clean.get(field)
        if isinstance(value, int) and not isinstance(value, bool) and not _INT_MIN <= value <= _INT_MAX:
            raise ValueError(f"{field} is outside the 64-bit integer range")
    return {"session": clean, "messages": [_normalize_message(message, index) for index, message in enumerate(messages)]}


def _validate_session(raw: Any, session_id: str, seen_ids: set, totals: dict[str, int]) -> dict[str, Any]:
    """One payload session as a normalized item; ValueError(message) on rejection. ``totals`` accumulate before their limit
    check (a rejected oversize entry still counts)."""
    if not isinstance(raw, dict):
        raise ValueError("session must be an object")
    if not session_id:
        raise ValueError("session id is required")
    if session_id in seen_ids:
        raise ValueError("duplicate session id")
    messages = raw.get("messages") or []
    if not isinstance(messages, list):
        raise ValueError("messages must be a list")
    if len(messages) > IMPORT_MAX_MESSAGES_PER_SESSION:
        raise ValueError("messages exceeds the per-session import limit")
    if any(not isinstance(message, dict) for message in messages):
        raise ValueError("messages must contain only objects")
    try:
        # ``timings`` is derived from the messages at export time and rebuilt on the next export; it must not eat into the
        # size budget of the content it merely describes.
        measured = {key: value for key, value in raw.items() if key != "timings"}
        session_bytes = len(json.dumps(measured, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    except (TypeError, ValueError):
        raise ValueError("session must be JSON serializable") from None
    if session_bytes > IMPORT_MAX_SESSION_BYTES:
        raise ValueError("session exceeds the import size limit")
    totals["bytes"] += session_bytes
    if totals["bytes"] > IMPORT_MAX_TOTAL_BYTES:
        raise ValueError("import exceeds the total size limit")
    item = _normalize_session(raw, session_id, messages)
    totals["messages"] += len(item["messages"])
    if totals["messages"] > IMPORT_MAX_TOTAL_MESSAGES:
        raise ValueError("messages exceeds the total import limit")
    return item


def validate_import_payload(sessions: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Size, shape and type validation of the whole payload: ``(normalized items, errors)``. Every rejected entry is reported."""
    normalized: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    totals = {"messages": 0, "bytes": 0}
    for index, raw in enumerate(sessions):
        session_id = str(raw.get("id") or "").strip() if isinstance(raw, dict) else ""
        try:
            item = _validate_session(raw, session_id, seen_ids, totals)
        except ValueError as exc:
            error: dict[str, Any] = {"index": index, "error": str(exc)}
            if session_id:
                error["session_id"] = session_id
            errors.append(error)
            continue
        seen_ids.add(session_id)
        normalized.append({"index": index, **item})
    return normalized, errors
