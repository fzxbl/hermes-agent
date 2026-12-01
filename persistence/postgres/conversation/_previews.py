"""The first-turn preview a listing shows: the first eligible user message of a session, shaped.

A user row is skipped when it is hidden scaffolding or a pure compaction handoff; a handoff that carries a real message
shows that message. A skill or gateway auto-load scaffold keeps a head and tail excerpt, so the typed request survives.
"""

from __future__ import annotations

from typing import Any, Iterable, Optional

import psycopg

from persistence.conversation.sessions import AUTO_LOAD_SCAFFOLD_PREFIX, SKILL_SCAFFOLD_PREFIX
from session_rules.turns import (
    LEGACY_SUMMARY_PREFIX, SKILL_EXCERPT_JOINT, SUMMARY_PREFIX, _MERGED_PRIOR_CONTEXT_HEADER, _MERGED_SUMMARY_DELIMITER,
    _SUMMARY_END_MARKER, describe_skill_invocation,
)

__all__ = ["first_user_contents", "preview_of", "previews", "shape_preview"]

_PREVIEW_MAX_CHARS = 60
_HEAD_CHARS = 63
_SCAFFOLD_WINDOW = 400
# Candidate user rows read per session: a session opens with at most a few handoff carriers before its first real turn.
_CANDIDATES = 16
_SUMMARY_PREFIXES = (SUMMARY_PREFIX.split("Do NOT answer", 1)[0], LEGACY_SUMMARY_PREFIX)
_SCAFFOLD_PREFIXES = (SKILL_SCAFFOLD_PREFIX, AUTO_LOAD_SCAFFOLD_PREFIX)
_WHITESPACE = "\t\n\r "


def shape_preview(raw: Any) -> str:
    """The short preview of a raw first-turn excerpt."""
    text = str(raw or "").strip()
    if not text:
        return ""
    text = text.replace("\n", " ").replace("\r", " ")
    described = describe_skill_invocation(text)
    text = described if described is not None else text.split(SKILL_EXCERPT_JOINT)[0]
    return text[:_PREVIEW_MAX_CHARS] + "..." if len(text) > _PREVIEW_MAX_CHARS else text


def _folded(text: str) -> str:
    return text.replace("\n", " ").replace("\r", " ")


def _unwrapped_prior(content: str) -> str:
    prior = content.split(_MERGED_SUMMARY_DELIMITER, 1)[0].strip(_WHITESPACE)
    lead = prior.lstrip(_WHITESPACE)
    if lead.startswith(_MERGED_PRIOR_CONTEXT_HEADER):
        return lead[len(_MERGED_PRIOR_CONTEXT_HEADER):].lstrip(_WHITESPACE)
    return prior


def _raw_excerpt(content: str) -> Optional[str]:
    """The raw excerpt of one candidate user row, ``None`` when the row is no eligible first turn."""
    lead = content.lstrip(_WHITESPACE)
    standalone = lead.startswith(_SUMMARY_PREFIXES)
    merged = _MERGED_SUMMARY_DELIMITER in content and content.split(_MERGED_SUMMARY_DELIMITER, 1)[1].lstrip(
        _WHITESPACE).startswith(_SUMMARY_PREFIXES)
    if standalone:
        if _SUMMARY_END_MARKER not in content:
            return None
        remainder = content.split(_SUMMARY_END_MARKER, 1)[1]
        return remainder if remainder.strip(_WHITESPACE) else None
    if merged:
        prior = _unwrapped_prior(content)
        return prior if prior.strip(_WHITESPACE) else None
    if content.startswith(_SCAFFOLD_PREFIXES):
        if len(content) > _SCAFFOLD_WINDOW * 2:
            flat = _folded(content)
            return flat[:_SCAFFOLD_WINDOW] + SKILL_EXCERPT_JOINT + flat[-_SCAFFOLD_WINDOW:]
        return _folded(content)[:_SCAFFOLD_WINDOW * 2]
    return _folded(content).lstrip(_WHITESPACE)[:_HEAD_CHARS]


def preview_of(candidates: Iterable[str]) -> str:
    """The shaped preview of a session from its user rows in transcript order: the first eligible one."""
    for content in candidates:
        raw = _raw_excerpt(content)
        if raw is not None:
            return shape_preview(raw)
    return ""


def first_user_contents(conn: psycopg.Connection, session_ids: Iterable[str]) -> dict[str, list[str]]:
    """``{session id: its first user rows' content}`` in transcript order, hidden scaffolding left out."""
    ids = sorted(set(session_ids))
    if not ids:
        return {}
    found: dict[str, list[str]] = {}
    for session_id, content in conn.execute(
            "SELECT t.session_id, t.content FROM unnest(%s::text[]) AS wanted(id) CROSS JOIN LATERAL ("
            "SELECT m.session_id, m.content, m.timestamp, m.id FROM messages m WHERE m.session_id = wanted.id "
            "AND m.role = 'user' AND m.content IS NOT NULL AND COALESCE(m.display_kind, '') <> 'hidden' "
            "ORDER BY m.timestamp, m.id LIMIT %s) t ORDER BY t.session_id, t.timestamp, t.id", (ids, _CANDIDATES)):
        found.setdefault(session_id, []).append(content)
    return found


def previews(conn: psycopg.Connection, session_ids: Iterable[str]) -> dict[str, str]:
    """``{session id: shaped preview}`` for every id (``""`` when none)."""
    ids = list(dict.fromkeys(session_ids))
    contents = first_user_contents(conn, ids)
    return {sid: preview_of(contents.get(sid, ())) for sid in ids}
