"""Replay-projection policy of the message repository: the review-harness and stale-marker strips, the replayed-user dedupe of a
lineage read and the timeline preview of a user prompt."""

from __future__ import annotations

import json
import re
from typing import Any, Mapping, Optional

from session_rules import turns

__all__ = ["dedupe_replayed_user", "prompt_preview", "strip_background_review_harness", "strip_stale_tool_call_markers"]

_REVIEW_HARNESS_PREFIXES = (
    "Review the conversation above and update the skill library",
    "Review the conversation above and consider saving to memory",
)
_SYNTHETIC_PROMPT = re.compile(
    r"^\s*(?:\[IMPORTANT: Background process |\[ASYNC (?:DELEGATION )?(?:BATCH )?COMPLETE\b|"
    r"A background fan-out of \d+ subagent\(s\) you dispatched earlier has finished\.|"
    r"A background subagent you dispatched earlier has finished\.)",
    re.IGNORECASE,
)


def _is_review_harness(message: Mapping[str, Any]) -> bool:
    """A persisted background-review prompt."""
    content = message.get("content")
    return message.get("role") in {"user", "system"} and isinstance(content, str) and content.lstrip().startswith(_REVIEW_HARNESS_PREFIXES)


def strip_background_review_harness(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Harness prompts and the assistant reply right after each dropped."""
    out: list[dict[str, Any]] = []
    skip_next_assistant = previous_was_harness = False
    for message in messages:
        if _is_review_harness(message):
            skip_next_assistant = not previous_was_harness
            previous_was_harness = True
            continue
        if skip_next_assistant:
            skip_next_assistant = False
            if message.get("role") == "assistant":
                previous_was_harness = False
                continue
        previous_was_harness = False
        out.append(message)
    return out


def strip_stale_tool_call_markers(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Blank the content of tool-calling assistant turns that hold a bare marker."""
    for message in messages:
        content = message.get("content")
        if (message.get("role") == "assistant" and message.get("tool_calls") and isinstance(content, str)
                and turns.STALE_TOOL_CALL_MARKER_RE.fullmatch(content.strip())):
            message["content"] = ""
    return messages


def _canonical_replayed_user(message: Mapping[str, Any]) -> tuple[Any, bool]:
    """Canonical live content and whether the user row is a composite carrier."""
    if message.get("role") != "user":
        return None, False
    handoff, live = turns.split_user_originated_turn(message)
    composite = handoff is not None and live is not None
    return (live.get("content") if composite and live is not None else message.get("content")), composite


def _exact_clone_key(timestamp: Any, content: Any) -> Optional[tuple[Any, str]]:
    """The key of a column-exact rotation clone."""
    if timestamp is None or content in (None, "", []):
        return None
    try:
        return timestamp, json.dumps(content, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError):
        return None


def _adjacent_duplicate(messages: list[dict[str, Any]], message: Mapping[str, Any]) -> Optional[tuple[int, bool]]:
    """The adjacent replay duplicate ``(index, prefer_current)``."""
    if message.get("role") != "user":
        return None
    content, prefer_current = _canonical_replayed_user(message)
    if content in (None, "", []):
        return None
    for index in range(len(messages) - 1, -1, -1):
        previous = messages[index]
        if previous.get("role") == "user":
            previous_content, previous_composite = _canonical_replayed_user(previous)
            if previous_content == content and (prefer_current or previous_composite or isinstance(content, str)):
                return index, prefer_current
        elif previous.get("role") == "assistant" and (previous.get("content") or previous.get("tool_calls")):
            return None
    return None


def dedupe_replayed_user(messages: list[dict[str, Any]], message: dict[str, Any], clones: dict[Any, dict[str, Any]]) -> tuple[bool, Any]:
    """Ancestor-lineage dedupe of one replayed user row: ``(skip, exact_clone_key)``."""
    clone_key = _exact_clone_key(message.get("timestamp"), _canonical_replayed_user(message)[0])
    previous = clones.get(clone_key) if clone_key is not None else None
    duplicate = None
    if previous is not None:
        index = next((i for i, candidate in enumerate(messages) if candidate is previous), None)
        if index is not None:
            duplicate = (index, True)
    if duplicate is None:
        duplicate = _adjacent_duplicate(messages, message)
    if duplicate is None:
        return False, clone_key
    index, prefer_current = duplicate
    if prefer_current:
        messages.pop(index)
    return not prefer_current, clone_key


def prompt_preview(content: Any, display_kind: Optional[str], summary: bool) -> str:
    """The timeline preview of a user row, ``""`` when it is no human prompt."""
    message = turns.project_compaction_message_for_display(
        {"role": "user", "content": content, "display_kind": display_kind, "_compressed_summary": summary})
    if message is None or turns.user_originated_turn_view(message) is None:
        return ""
    text = message.get("content")
    if isinstance(text, list):
        text = " ".join(part if isinstance(part, str) else part.get("text", "") for part in text if isinstance(part, (str, dict)))
    if not isinstance(text, str):
        return ""
    text = " ".join(text.split())
    if not text or _SYNTHETIC_PROMPT.match(text):
        return ""
    return text if len(text) <= 120 else text[:119].rstrip() + "…"
