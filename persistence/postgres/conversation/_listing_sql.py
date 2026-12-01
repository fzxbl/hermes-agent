"""The WHERE builders and the rich-row reads of the session listings: the shared filters of a listing and a count, the local
reset lineages a listing folds into one row, and the rows a listing page is built from."""

from __future__ import annotations

import json
import re
from typing import Any, Iterable, Optional, Sequence

import psycopg

from persistence.conversation.sessions import COMPACT_EXCLUDED_COLUMNS, SESSION_ROW_COLUMNS, SessionListEntry
from persistence import SessionId

from ._common import (
    CONTINUATION_EDGE, LISTABLE_CHILD, RESET_CHILD, ascii_lower_sql, escape_like, ids_of, last_active_sql, marker, rows,
    session_record,
)
from ._previews import previews
from ._retirement import POLICY_PREFIX

__all__ = [
    "LAUNCH_STUB_FILTER", "chain_search_where", "entry_of", "filter_where", "local_lineage_index", "rich_rows",
    "session_unread", "source_clause", "superseded_clause", "where_sql",
]

_COMPACT_COLUMNS = tuple(column for column in SESSION_ROW_COLUMNS if column not in COMPACT_EXCLUDED_COLUMNS)
# A first prompt is durable in ``session_admissions`` from admission on, while its transcript row lands only at turn
# start: only a session with neither messages nor an admission is an empty launch stub.
LAUNCH_STUB_FILTER = "(s.message_count > 0 OR EXISTS (SELECT 1 FROM session_admissions a WHERE a.target_session_id = s.id))"
_LINEAGE_MESSAGE_FLOOR = (
    "(s.message_count >= %s OR (s.end_reason = 'compression' AND EXISTS (WITH RECURSIVE _lin(id) AS (SELECT s.id UNION "
    "SELECT child.id FROM _lin JOIN sessions parent ON parent.id = _lin.id JOIN sessions child ON child.parent_session_id = parent.id "
    f"WHERE parent.end_reason = 'compression' AND {CONTINUATION_EDGE.format(c='child')}) "
    "SELECT 1 FROM _lin JOIN sessions lin_s ON lin_s.id = _lin.id WHERE lin_s.message_count >= %s)))")


def where_sql(clauses: Sequence[str]) -> str:
    return f"WHERE {' AND '.join(clauses)}" if clauses else ""


def cwd_clause(cwd_prefix: str) -> tuple[str, list[str]]:
    """The cwd at or under ``cwd_prefix`` (``/`` or ``\\`` below it, ASCII case folded as ``LIKE`` does)."""
    prefix = cwd_prefix.rstrip("/\\") or cwd_prefix
    escaped = escape_like(prefix)
    folded = ascii_lower_sql("s.cwd")
    return (f"(s.cwd = %s OR {folded} LIKE {ascii_lower_sql('%s')} OR {folded} LIKE {ascii_lower_sql('%s')})",
            [prefix, f"{escaped}/%", f"{escaped}\\\\%"])


def workspace_clause(key: str) -> tuple[str, list[str]]:
    """``workspace_key(row) == key``: the git repo root equals ``key``, or a row without one has its cwd at or under it."""
    prefix = key.rstrip("/\\") or key
    clause, params = cwd_clause(prefix)
    return f"(s.git_repo_root = %s OR (COALESCE(s.git_repo_root, '') = '' AND {clause}))", [prefix, *params]


def source_clause(sources: Sequence[str], local_created: Optional[Sequence[str]] = None) -> tuple[str, list[Any]]:
    """The source predicate: with ``local_created``, a ``source='local'`` row matches only when its creating surface is one of
    them (the placeholder ``unknown`` is no surface)."""
    labels = list(sources or [])
    if not labels:
        return "", []
    surfaces = list(local_created or ())
    if not surfaces:
        return "s.source = ANY(%s)", [labels]
    non_local = [label for label in labels if label != "local"]
    local = "(s.source = 'local' AND s.created_source = ANY(%s))"
    if not non_local:
        return local, [surfaces]
    return f"(s.source = ANY(%s) OR {local})", [non_local, surfaces]


def filter_where(*, exclude_children: bool = False, sources: Optional[Sequence[str]] = None, session_key: Optional[str] = None,
                 exclude_sources: Sequence[str] = (), cwd_prefix: Optional[str] = None, min_message_count: int = 0,
                 archived_only: bool = False, include_archived: bool = False, include_subagents: bool = False,
                 local_created_sources: Optional[Sequence[str]] = None, workspace_key: Optional[str] = None) -> tuple[list[str], list[Any]]:
    """The ``sessions s`` filters a listing and a count share, so a paired total matches its rows. ``exclude_children`` hides
    sub-agent runs and compression continuations but keeps branch and reset children; ``include_subagents`` re-admits the
    sub-agent runs only."""
    delegate = marker("s.model_config", "_delegate_from")
    where: list[str] = []
    if exclude_children and include_subagents:
        where.append(f"({LISTABLE_CHILD} OR {delegate} IS NOT NULL)")
    elif exclude_children:
        where += [LISTABLE_CHILD, f"{delegate} IS NULL"]
    params: list[Any] = []
    source_sql, source_params = source_clause(list(sources or []), local_created_sources)
    for clause, values in (
        (source_sql, source_params),
        ("s.session_key = %s", [session_key] if session_key else []),
        ("s.source <> ALL(%s)", [list(exclude_sources)] if exclude_sources else []),
        cwd_clause(cwd_prefix) if cwd_prefix else ("", []),
        workspace_clause(workspace_key) if workspace_key else ("", []),
        (_LINEAGE_MESSAGE_FLOOR, [min_message_count] * 2 if min_message_count > 0 else []),
    ):
        if values:
            where.append(clause)
            params.extend(values)
    if archived_only:
        where.append("s.archived = 1")
    elif not include_archived:
        where.append("s.archived = 0")
    return where, params


# ── local reset lineages ──


def local_lineage_index(conn: psycopg.Connection) -> tuple[set[str], dict[str, tuple[str, list[str]]]]:
    """``(superseded, heads)`` of the local conversations a listing shows as one row: the listable roots of earlier reset
    segments, and the latest segment mapped to ``(owner, lineage)``."""
    superseded: set[str] = set()
    heads: dict[str, tuple[str, list[str]]] = {}
    for (raw,) in conn.execute("SELECT value FROM state_meta WHERE starts_with(key, %s)", (POLICY_PREFIX,)).fetchall():
        try:
            receipt = json.loads(raw)
        except ValueError:
            continue
        owner, lineage = (receipt.get("session_id"), receipt.get("lineage")) if isinstance(receipt, dict) else (None, None)
        if not (isinstance(owner, str) and isinstance(lineage, list) and len(lineage) > 1 and all(isinstance(s, str) for s in lineage)):
            continue
        ended = dict(conn.execute("SELECT id, end_reason FROM sessions WHERE id = ANY(%s)", (lineage,)).fetchall())
        starts = [sid for i, sid in enumerate(lineage) if i == 0 or ended.get(lineage[i - 1]) == "session_reset"]
        superseded.update(starts[:-1])
        heads[starts[-1]] = (owner, lineage)
    return superseded, heads


def superseded_clause(conn: psycopg.Connection, where: list[str], params: list[Any]) -> dict[str, tuple[str, list[str]]]:
    """Drop the earlier reset segments from a listing or count (one conversation, one row), before paging; returns the heads."""
    superseded, heads = local_lineage_index(conn)
    if superseded:
        where.append("NOT (s.id = ANY(%s))")
        params.append(sorted(superseded))
    return heads


# ── id and text queries ──


def chain_search_where(clauses: list[str], id_needle: str, search_needle: str) -> tuple[list[str], list[Any]]:
    """The ``id_query`` and ``search_text`` filters: a row is admitted when its own id or any id of its forward compression
    chain matches (a search also matches titles, and a punctuation-stripped form so ``an94`` finds ``AN-94``)."""
    extra: list[str] = []
    params: list[Any] = []

    def like(needle: str) -> str:
        return f"%{escape_like(needle)}%"
    cur = ascii_lower_sql("cq.cur_id")
    if id_needle:
        extra.append(f"EXISTS (SELECT 1 FROM chain cq WHERE cq.root_id = s.id AND {cur} LIKE %s)")
        params.append(like(id_needle))
    if search_needle:
        title = ascii_lower_sql("COALESCE(cs.title, '')")
        parts, values = [f"{title} LIKE %s", f"{cur} LIKE %s"], [like(search_needle)] * 2
        if compact := re.sub(r"[\W_]+", "", search_needle):
            parts.append(f"replace(replace(replace(replace({title}, '-', ''), '_', ''), '.', ''), ' ', '') LIKE %s")
            values.append(like(compact))
        extra.append("EXISTS (SELECT 1 FROM chain cq JOIN sessions cs ON cs.id = cq.cur_id WHERE cq.root_id = s.id AND ("
                     + " OR ".join(parts) + "))")
        params.extend(values)
    return [*clauses, *extra], params


# ── rich rows ──


def session_unread(row: dict[str, Any]) -> bool:
    """Unread: the row's activity postdates its ``last_read_at`` watermark (NULL reads as read)."""
    last_read = row.get("last_read_at")
    if last_read is None:
        return False
    return float(row.get("last_active") or row.get("started_at") or 0) > float(last_read)


def rich_rows(conn: psycopg.Connection, session_ids: Iterable[str], *, compact: bool = False) -> dict[str, dict[str, Any]]:
    """The listing rows of ``session_ids`` keyed by id: the row (a compact one without the prompt columns), its resolved
    system prompt, its ``last_active`` and its shaped ``preview``; an id with no row is absent."""
    ids = list(dict.fromkeys(sid for sid in session_ids if sid))
    if not ids:
        return {}
    columns = ", ".join(f"s.{c}" for c in _COMPACT_COLUMNS) if compact else "s.*, COALESCE(sp.prompt, s.system_prompt) AS _system_prompt_resolved"
    join = "" if compact else "LEFT JOIN system_prompts sp ON sp.hash = s.system_prompt_hash"
    found = {row["id"]: row for row in rows(
        conn, f"SELECT {columns}, {last_active_sql('s')} AS last_active FROM sessions s {join} WHERE s.id = ANY(%s)", (ids,))}
    shaped = previews(conn, found)
    for sid, row in found.items():
        if not compact:
            row["system_prompt"] = row.pop("_system_prompt_resolved")
        row["preview"] = shaped[sid]
    return found


def entry_of(row: dict[str, Any], *, compact: bool = False) -> SessionListEntry:
    """One listing entry of a rich row; a row that did not say ``unread`` takes the store's unread rule."""
    return SessionListEntry(
        session=session_record(row), preview=row.get("preview") or "", unread=bool(row["unread"]) if "unread" in row else session_unread(row),
        last_active=None if row.get("last_active") is None else float(row["last_active"]),
        lineage_root_id=None if row.get("_lineage_root_id") is None else SessionId(row["_lineage_root_id"]),
        lineage_ids=ids_of(row.get("_lineage_ids") or ()), continuation_kind=row.get("continuation_kind"), compact=compact)


# The reset child test as a listing needs it, re-exported for the recent browse.
RESET_CHILD_SQL = RESET_CHILD
