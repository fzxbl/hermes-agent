"""What the Postgres session modules share: row reads, the lineage predicates, the recency expression, the record
mapping, the prompt store, and the compression-chain walks.

Flag columns are ``bigint`` 0/1: every flag is bound as ``int`` (never ``bool``, which psycopg sends as ``boolean``).
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Iterable, Mapping, Optional, Sequence

import psycopg
from psycopg.rows import dict_row

from hermes_constants import PROFILE_ID_RE
from persistence import SessionId
from persistence.conversation.sessions import (
    RECOVERABLE_END_REASONS, SessionLineageKind, SessionRecord, TitleSource,
    is_corrupt_model_config, parse_model_config,
)
from persistence.core.conventions import UNTRUSTED_INSTANT, stored_instant

__all__ = [
    "BRANCH_CHILD",
    "CHAIN_CAP",
    "CHAIN_STEP_SQL",
    "COMPRESSION_CHILD",
    "CONTINUATION_EDGE",
    "EPOCH_MAX",
    "EPOCH_MIN",
    "GET_SQL",
    "LINEAGE_CTE",
    "LISTABLE_CHILD",
    "RECOVERABLE_SQL",
    "RESET_CHILD",
    "RESET_END_REASONS",
    "TITLE_SOURCES",
    "ascii_lower_sql",
    "chain_ids",
    "compression_tip",
    "escape_like",
    "explicit_fork",
    "ids_of",
    "last_active_sql",
    "lock_ids",
    "marker",
    "not_forked_from",
    "one",
    "own_profile",
    "placeholders",
    "rows",
    "session_record",
    "store_prompt",
    "touch_prompts",
]

# Epoch window a stored instant must sit in to count toward recency (``persistence.core.conventions``).
EPOCH_MIN, EPOCH_MAX = 0.0, 4_200_000_000.0
CHAIN_CAP = 1000
RESET_END_REASONS = ("session_reset", "session_switch", "idle", "daily", "suspended", "resume_pending_expired")
TITLE_SOURCES = {source.value: source for source in TitleSource}
_RESET_SQL = ", ".join(f"'{reason}'" for reason in RESET_END_REASONS)
RECOVERABLE_SQL = ", ".join(f"'{reason}'" for reason in sorted(RECOVERABLE_END_REASONS))
_MARKERS = (
    ("_delegate_from", SessionLineageKind.DELEGATE),
    ("_branched_from", SessionLineageKind.BRANCH),
    ("_reset_from", SessionLineageKind.RESET),
)
_PROMPT_HASH = re.compile(r"[0-9a-f]{64}")
_LIKE_ESCAPES = str.maketrans({"\\": "\\\\", "%": "\\%", "_": "\\_"})


def escape_like(text: str) -> str:
    """``text`` as a literal ``LIKE`` operand (pair with ``ESCAPE '\\'``)."""
    return text.translate(_LIKE_ESCAPES)


def marker(column: str, key: str) -> str:
    """SQL text of the fork marker ``key`` of a ``model_config`` column (NULL when absent or not JSON)."""
    return f"cfg_marker({column}, '{key}')"


def placeholders(count: int) -> str:
    return ", ".join(["%s"] * count)


def rows(conn: psycopg.Connection, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    """Every row of ``sql`` as a column dict."""
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(sql, tuple(params))
        return cursor.fetchall() if cursor.description else []


def one(conn: psycopg.Connection, sql: str, params: Sequence[Any] = ()) -> Optional[dict[str, Any]]:
    found = rows(conn, sql, params)
    return found[0] if found else None


def ids_of(values: Iterable[str]) -> tuple[SessionId, ...]:
    return tuple(SessionId(value) for value in values)


# ── lineage predicates ({a} = a sessions alias) ──────────────────────────────

# /branch child: the stable marker, or the legacy heuristic (the parent ended 'branched' before the child started).
BRANCH_CHILD = (
    f"({marker('{a}.model_config', '_branched_from')} IS NOT NULL OR EXISTS (SELECT 1 FROM sessions p "
    "WHERE p.id = {a}.parent_session_id AND p.end_reason = 'branched' AND {a}.started_at >= p.ended_at))")
# /new child: the stable marker, or a legacy child riding its parent's exact routing key after a reset boundary.
RESET_CHILD = (
    f"({marker('{a}.model_config', '_reset_from')} IS NOT NULL OR EXISTS (SELECT 1 FROM sessions p "
    f"WHERE p.id = {{a}}.parent_session_id AND p.end_reason IN ({_RESET_SQL}) AND {{a}}.session_key IS NOT NULL "
    "AND {a}.session_key <> '' AND {a}.session_key = p.session_key))")
COMPRESSION_CHILD = "EXISTS (SELECT 1 FROM sessions p WHERE p.id = {a}.parent_session_id AND p.end_reason = 'compression')"
# Picker-visible rows: roots, branch children and reset children.
LISTABLE_CHILD = f"(s.parent_session_id IS NULL OR {BRANCH_CHILD.format(a='s')} OR {RESET_CHILD.format(a='s')})"
# A child that continues a compression-ended parent: not a branch, delegate, reset or tool fork of it.
CONTINUATION_EDGE = (
    f"{marker('{c}.model_config', '_branched_from')} IS NULL AND {marker('{c}.model_config', '_delegate_from')} IS NULL "
    f"AND NOT {RESET_CHILD.format(a='{c}')} AND COALESCE({{c}}.source, '') <> 'tool'")


def last_active_sql(alias: str = "s", session_id: Optional[str] = None) -> str:
    """The recency of a ``sessions {alias}`` row: the newest of its activity stamp and its newest transcript row, each
    counted only inside the trusted epoch window, else ``started_at`` inside it; NULL when no cell is trusted."""
    window = f"BETWEEN {EPOCH_MIN!r} AND {EPOCH_MAX!r}"
    sid = session_id or f"{alias}.id"
    newest = f"(SELECT MAX(am.timestamp) FROM messages am WHERE am.session_id = {sid} AND am.timestamp {window})"
    return (f"COALESCE((SELECT MAX(v.x) FROM (VALUES ({alias}.last_activity_at), ({newest})) v(x) WHERE v.x {window}), "
            f"CASE WHEN {alias}.started_at {window} THEN {alias}.started_at END)")


# The next segment of a compression chain from ``%s``: the preferred continuation child.
CHAIN_STEP_SQL = (
    "SELECT child.id FROM sessions parent JOIN sessions child ON child.parent_session_id = parent.id "
    "WHERE parent.id = %s AND parent.end_reason = 'compression' AND " + CONTINUATION_EDGE.format(c="child")
    + " ORDER BY CASE WHEN child.end_reason = 'compression' THEN 0 WHEN child.ended_at IS NULL THEN 1 ELSE 2 END, "
    + last_active_sql("child") + " DESC NULLS LAST, child.started_at DESC, child.id DESC LIMIT 1")


def chain_ids(conn: psycopg.Connection, session_id: str) -> list[str]:
    """Root-first ids from ``session_id`` through its live compression tip (``[session_id]`` when it has no continuation)."""
    chain, seen = [session_id], {session_id}
    for _ in range(CHAIN_CAP):
        step = conn.execute(CHAIN_STEP_SQL, (chain[-1],)).fetchone()
        if step is None or step[0] in seen:
            break
        seen.add(step[0])
        chain.append(step[0])
    return chain


def compression_tip(conn: psycopg.Connection, session_id: str) -> str:
    return chain_ids(conn, session_id)[-1]


# ── the content-addressed prompt store ──────────────────────────────────────


def store_prompt(conn: psycopg.Connection, text: Optional[str]) -> Optional[str]:
    """The hash ``text`` is stored under in ``system_prompts`` (stored once), ``None`` for ``None``."""
    if text is None:
        return None
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    conn.execute("INSERT INTO system_prompts (hash, prompt) VALUES (%s, %s) ON CONFLICT (hash) DO NOTHING", (digest, text))
    return digest


def touch_prompts(conn: psycopg.Connection) -> None:
    """Drop the stored prompts no session references any more."""
    conn.execute(
        "DELETE FROM system_prompts WHERE NOT EXISTS (SELECT 1 FROM sessions WHERE sessions.system_prompt_hash = "
        "system_prompts.hash) AND NOT EXISTS (SELECT 1 FROM sessions WHERE sessions.tool_names = system_prompts.hash)")


# One session row with its resolved snapshots: the stored prompt text and the stored tool pin (never rebuilt).
GET_SQL = (
    "SELECT s.*, COALESCE(sp.prompt, s.system_prompt) AS _system_prompt_resolved, "
    "COALESCE(tp.prompt, s.tool_names) AS _tool_names_resolved FROM sessions s "
    "LEFT JOIN system_prompts sp ON sp.hash = s.system_prompt_hash LEFT JOIN system_prompts tp ON tp.hash = s.tool_names")


# ── the record mapping ─────────────────────────────────────────────────────


def _stripped(value: Any) -> Optional[str]:
    return value.strip() if isinstance(value, str) and value.strip() else None


def _json_value(text: Any) -> Any:
    if not isinstance(text, str) or not text:
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def session_record(row: Mapping[str, Any]) -> SessionRecord:
    """The record of one ``sessions`` row dict; a ``_system_prompt_resolved`` / ``_tool_names_resolved`` cell replaces
    the prompt and the tool pin column. A listing row carries the unresolved pin hash, which reads ``tool_pin=None``."""
    data = dict(row)
    for column in ("system_prompt", "tool_names"):
        if f"_{column}_resolved" in data:
            data[column] = data.pop(f"_{column}_resolved")
    config = parse_model_config(data.get("model_config"))
    kind, origin_id = SessionLineageKind.NONE, None
    for key, marker_kind in _MARKERS:
        if _stripped(config.get(key)):
            kind, origin_id = marker_kind, config[key]
            break
    origin = _json_value(data.get("origin_json"))
    started = stored_instant(data.get("started_at"), session_id=data["id"], field="started_at")
    ended = stored_instant(data.get("ended_at"), session_id=data["id"], field="ended_at")
    pin_text = data.get("tool_names")
    tool_pin = None if isinstance(pin_text, str) and _PROMPT_HASH.fullmatch(pin_text) else _json_value(pin_text)
    ints = {name: int(data.get(name) or 0) for name in (
        "git_metadata_generation", "compression_fallback_streak", "compression_ineffective_count",
        "compression_overload_streak", "rewind_count", "transcript_revision", "runtime_revision", "runtime_generation")}
    counters = {name: data.get(name, 0) for name in (
        "message_count", "tool_call_count", "input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens",
        "reasoning_tokens", "api_call_count")}
    passthrough = {name: data.get(name) for name in (
        "created_source", "user_id", "session_key", "chat_id", "chat_type", "thread_id", "display_name", "model",
        "system_prompt", "system_prompt_hash", "parent_session_id", "end_reason", "estimated_cost_usd", "actual_cost_usd",
        "billing_provider", "billing_base_url", "billing_mode", "cost_status", "cost_source", "pricing_version", "cwd",
        "git_branch", "git_repo_root", "title", "last_activity_at", "last_activity_description",
        "last_activity_provenance", "handoff_state", "handoff_platform", "handoff_error",
        "compression_failure_cooldown_until", "compression_failure_error", "compression_recovery_deadline",
        "profile_name", "transport_profile", "last_read_at", "prompt_cache_clock", "origin_json", "tool_names")}
    return SessionRecord(
        session_id=SessionId(data["id"]), source=data.get("source") or "",
        origin=dict(origin) if isinstance(origin, Mapping) else None, expiry_finalized=bool(data.get("expiry_finalized")),
        model_config=config, lineage_kind=kind, reset_from=_stripped(config.get("_reset_from")),
        branched_from=_stripped(config.get("_branched_from")), started_at=(started or UNTRUSTED_INSTANT).timestamp(),
        ended_at=None if ended is None else ended.timestamp(), title_source=TITLE_SOURCES.get(data.get("title_source")),
        archived=bool(data.get("archived")), auto_archived=bool(data.get("auto_archived")), pinned=bool(data.get("pinned")),
        hidden=bool(data.get("hidden")), tool_pin=tool_pin, lineage_origin_id=origin_id,
        model_config_corrupt=is_corrupt_model_config(data.get("model_config")), model_config_json=data.get("model_config"),
        **passthrough, **counters, **ints)



def explicit_fork(row: Mapping[str, Any], *, include_reset: bool = False) -> bool:
    """Whether the row is a branch, delegate or tool child of its parent (``include_reset``: also a reset fork). A
    marker counts only when it names ``parent_session_id``: compression copies ``model_config`` onto the continuation,
    so presence alone would misclassify it."""
    if row.get("source") == "tool":
        return True
    config = row.get("model_config")
    if isinstance(config, str):
        try:
            config = json.loads(config)
        except ValueError:
            return False
    if not isinstance(config, dict):
        return False
    markers = (config.get("_branched_from"), config.get("_delegate_from"))
    if include_reset:
        markers += (config.get("_reset_from"),)
    parent = row.get("parent_session_id")
    return parent in markers if parent else any(marker is not None for marker in markers)


def lock_ids(conn: psycopg.Connection, ids: Iterable[str]) -> None:
    """Serialize writers of these session ids until the transaction ends (sorted, so two writers cannot deadlock): a create
    cannot interleave with the delete that retires its id."""
    for sid in sorted(set(ids)):
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (sid,))


def own_profile(scope: Any) -> Optional[str]:
    """The profile owning the store of ``scope``: the folder name under ``<root>/profiles`` when it is a valid profile
    name, ``default`` for the default profile's store, else ``None`` (NULL beats a fabricated owner)."""
    home = scope.profile_dir
    if home.parent.name == "profiles" and PROFILE_ID_RE.fullmatch(home.name):
        return home.name
    return "default" if scope.name == "default" else None


_UPPER, _LOWER = "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz"


def ascii_lower_sql(expression: str) -> str:
    """``expression`` folded to ASCII lower case only (``LIKE`` in the store folds ASCII, never other scripts)."""
    return f"translate({expression}, '{_UPPER}', '{_LOWER}')"


def not_forked_from(child: str, parent: str) -> str:
    """`` AND ...`` clauses rejecting the children of ``parent`` that are not compression continuations of it: a branch,
    delegate or reset fork marked with the parent's id, or a tool session."""
    return "".join(f" AND COALESCE({marker(f'{child}.model_config', key)}, '') <> {parent}"
                   for key in ("_branched_from", "_delegate_from", "_reset_from")) + f" AND COALESCE({child}.source, '') <> 'tool'"


# The compression lineage of ``%s`` (bound twice): its ancestors and descendants over continuation edges.
LINEAGE_CTE = (
    "WITH RECURSIVE ancestors(id) AS (SELECT %s::text UNION SELECT parent.id FROM ancestors a "
    "JOIN sessions child ON child.id = a.id JOIN sessions parent ON parent.id = child.parent_session_id "
    "WHERE parent.end_reason = 'compression'" + not_forked_from("child", "parent.id") + "), "
    "descendants(id) AS (SELECT %s::text UNION SELECT child.id FROM descendants d JOIN sessions parent ON parent.id = d.id "
    "JOIN sessions child ON child.parent_session_id = parent.id WHERE parent.end_reason = 'compression'"
    + not_forked_from("child", "parent.id") + "), "
    "lineage(id) AS (SELECT id FROM ancestors UNION SELECT id FROM descendants) ")
