"""``SessionRepository`` on Postgres: the ``sessions`` rows of the bound profile's schema.

The verbs are split by topic across this module (creation, lifecycle and the single-row reads), ``sessions_titles_config``
(titles, ``model_config``, the prompt snapshot and tool pin, flags and backfills), ``sessions_delete`` (deletion and its
retirement fence), ``sessions_listing`` (listings, counts and multi-row reads) and ``stored_reads`` (the picker's facts);
the repository class here forwards each verb to the collaborator that owns it.

Every verb runs in one transaction on a pooled connection with ``search_path`` pinned to the profile schema, inside
``translated``. The system prompt snapshot and the ``tools[]`` pin live in the content-addressed ``system_prompts``
table; reads return the stored snapshot and never rebuild it. ``transcript_revision`` is bumped only by a rewrite of a
message row, which the messages repository owns; no session verb rewrites one.
"""

from __future__ import annotations

import functools
import json
import time
from typing import Any, Mapping, Optional

import psycopg

from persistence import PersistenceError, RetiredSessionError, SessionId
from persistence.conversation.sessions import (
    BOUNDARY_END_REASONS, END_REASON_SESSION_RESET, DeclaredScopeIdentity, NewSession, SessionEdge, SessionExists,
    SessionLineageKind, SessionRecord, bound_activity_description, is_automatic_end_reason, normalize_activity_provenance,
    parse_model_config, sanitize_title,
)
from persistence.conversation.messages import QUEUED_PROMPT_METADATA_KEY

from .._backend import PostgresStore, register_repository
from .._errors import translated
from . import _retirement
from ._common import (
    CHAIN_STEP_SQL, GET_SQL, RESET_CHILD, RESET_END_REASONS, RECOVERABLE_SQL, chain_ids, explicit_fork, lock_ids, marker,
    one, own_profile, rows, session_record, store_prompt, touch_prompts,
)
from .sessions_delete import SessionDeletion
from .sessions_listing import SessionListing
from .sessions_titles_config import TitlesConfig, unarchive_auto_lineage
from .stored_reads import PickerReads

__all__ = ["PostgresSessionRepository"]

_MARKER_OF_KIND = {
    SessionLineageKind.DELEGATE: "_delegate_from",
    SessionLineageKind.BRANCH: "_branched_from",
    SessionLineageKind.RESET: "_reset_from",
}
# The columns a later writer never overwrites once an earlier one set them (``user_id`` is never filled later at all).
_KEEP_EXISTING = (
    "session_key", "chat_id", "chat_type", "thread_id", "parent_session_id", "cwd", "profile_name", "transport_profile",
    "git_repo_root", "origin_json", "display_name",
)
# A creating surface that is no provenance: a later creator replaces it, and ``local`` never replaces anything.
_UNSET_CREATED = (None, "", "unknown", "local")
_BUMP_GENERATION_SQL = (
    "INSERT INTO conversation_generations (source, session_key, generation) VALUES (%s, %s, 1) "
    "ON CONFLICT (source, session_key) DO UPDATE SET generation = conversation_generations.generation + 1")
_INSERT_COLUMNS = (
    "id", "source", "created_source", "user_id", "session_key", "chat_id", "chat_type", "thread_id", "model", "model_config",
    "system_prompt_hash", "parent_session_id", "cwd", "profile_name", "transport_profile", "git_repo_root", "origin_json",
    "display_name", "started_at")
_DESCENDANTS_SQL = (
    "WITH RECURSIVE descendants(id, parent_session_id, started_at) AS ("
    "SELECT id, parent_session_id, started_at FROM sessions WHERE id = %s UNION "
    "SELECT s.id, s.parent_session_id, s.started_at FROM sessions s JOIN descendants d ON s.parent_session_id = d.id "
    f"WHERE {marker('s.model_config', '_delegate_from')} IS NULL AND {marker('s.model_config', '_branched_from')} IS NULL "
    f"AND NOT {RESET_CHILD.format(a='s')} AND COALESCE(s.source, '') <> 'tool') "
    "SELECT id, parent_session_id, started_at FROM descendants")
# A child inherits its parent's cwd and git columns, and its owner within the same ``agent:<ns>:`` key namespace.
_SAME_NAMESPACE = (
    "p.session_key IS NULL OR sessions.session_key IS NULL OR substr(p.session_key, 1, strpos(substr(p.session_key, 7), ':') + 6)"
    " = substr(sessions.session_key, 1, strpos(substr(sessions.session_key, 7), ':') + 6)")


def _inherit(column: str, extra: str = "") -> str:
    return (f"{column} = COALESCE(sessions.{column}, (SELECT p.{column} FROM sessions p "
            f"WHERE p.id = sessions.parent_session_id{extra}))")


_INHERIT_META = (
    "UPDATE sessions SET " + ", ".join((*(_inherit(c) for c in ("cwd", "git_repo_root", "git_branch")),
                                       _inherit("profile_name", f" AND ({_SAME_NAMESPACE})")))
    + " WHERE id = %s AND parent_session_id IS NOT NULL")
# A compression fork inherits its routing columns too; a delegate or branch child never does (peer recovery could
# repoint traffic into a subagent's session).
_INHERIT_ROUTING = (
    "UPDATE sessions SET " + ", ".join(_inherit(c) for c in (
        "user_id", "session_key", "chat_id", "chat_type", "thread_id", "display_name", "origin_json", "transport_profile"))
    + " WHERE id = %s AND parent_session_id IS NOT NULL AND EXISTS (SELECT 1 FROM sessions p "
    "WHERE p.id = sessions.parent_session_id AND p.end_reason = 'compression')"
    + "".join(f" AND COALESCE({marker('model_config', m)}, '') <> parent_session_id" for m in ("_delegate_from", "_branched_from")))


def _insert_values(spec: NewSession, config: Mapping[str, Any], owner: Optional[str], prompt_hash: Optional[str]) -> dict[str, Any]:
    return {
        "id": spec.session_id, "source": spec.source, "created_source": spec.source, "user_id": spec.user_id,
        "session_key": spec.session_key, "chat_id": spec.chat_id, "chat_type": spec.chat_type, "thread_id": spec.thread_id,
        "model": spec.model, "model_config": json.dumps(config) if config else None, "system_prompt_hash": prompt_hash,
        "parent_session_id": spec.parent_session_id, "cwd": spec.cwd, "profile_name": owner,
        "transport_profile": spec.transport_profile, "git_repo_root": spec.git_repo_root,
        "origin_json": json.dumps(dict(spec.origin)) if spec.origin else None, "display_name": spec.display_name,
        "started_at": time.time()}


def _merged_config(existing: Optional[str], incoming: Optional[str]) -> Optional[str]:
    """The stored config after an upsert: a row holding only a ``_reset_from`` marker takes the incoming config with the
    marker kept (and no delegate marker: a reset row is the chat itself), else the stored config stays."""
    current = parse_model_config(existing)
    if incoming is not None and list(current) == ["_reset_from"] and existing is not None:
        merged = {key: value for key, value in json.loads(incoming).items() if key != "_delegate_from"}
        return json.dumps({**merged, "_reset_from": current["_reset_from"]})
    return existing if existing is not None else incoming


def _upsert_changes(existing: Mapping[str, Any], values: Mapping[str, Any]) -> dict[str, Any]:
    """The columns the upsert changes on an existing row: the placeholder source, the unset ones, nothing else."""
    changes: dict[str, Any] = {}
    if existing["source"] == "unknown" and values["source"]:
        changes["source"] = values["source"]
    for column in ("model", "system_prompt_hash", *_KEEP_EXISTING):
        if existing[column] is None and values[column] is not None:
            changes[column] = values[column]
    if existing["system_prompt_hash"] is None and values["system_prompt_hash"] is not None:
        changes["system_prompt"] = None
    config = _merged_config(existing["model_config"], values["model_config"])
    if config != existing["model_config"]:
        changes["model_config"] = config
    if existing["created_source"] in _UNSET_CREATED:
        stamped = values["created_source"] if values["created_source"] != "local" else None
        if stamped is not None and stamped != existing["created_source"]:
            changes["created_source"] = stamped
    return changes


class _Lifecycle:
    """Creation, the end stamps, the git and activity stamps and the single-row reads."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # ── creation ──

    def create(self, spec: NewSession) -> SessionId:
        config = dict(spec.model_config or {})
        if kind_marker := _MARKER_OF_KIND.get(spec.lineage_kind):
            config[kind_marker] = spec.parent_session_id
        if spec.session_key and "_reset_from" in config and "_delegate_from" in config:
            config.pop("_delegate_from")  # a reset row is the chat itself: a delegate marker would hide it from every list
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [spec.session_id])
            existing = one(conn, "SELECT * FROM sessions WHERE id = %s FOR UPDATE", (spec.session_id,))
            if existing is None and _retirement.is_retired(conn, spec.session_id):
                raise RetiredSessionError(spec.session_id, "not_found")
            owner = (spec.profile_name or "").strip() or own_profile(self._store.scope)
            values = _insert_values(spec, config, owner, store_prompt(conn, spec.system_prompt))
            if existing is None:
                conn.execute(f"INSERT INTO sessions ({', '.join(_INSERT_COLUMNS)}) VALUES ({', '.join(['%s'] * len(_INSERT_COLUMNS))})",
                             tuple(values[column] for column in _INSERT_COLUMNS))
            elif changes := _upsert_changes(existing, values):
                conn.execute(f"UPDATE sessions SET {', '.join(f'{c} = %s' for c in changes)} WHERE id = %s",
                             (*changes.values(), spec.session_id))
            if values["system_prompt_hash"] is not None:
                touch_prompts(conn)
            if spec.parent_session_id:
                conn.execute(_INHERIT_META, (spec.session_id,))
                conn.execute(_INHERIT_ROUTING, (spec.session_id,))
            self._stamp_ancestors(conn, spec.session_id)
        return SessionId(spec.session_id)

    def _stamp_ancestors(self, conn: psycopg.Connection, session_id: str) -> None:
        """Copy the row's ``created_source`` onto the unset compression ancestors it continues, so a list page that
        shows the chain as its root still matches the creating surface. Each hop must be the parent's preferred
        continuation; another surface stops the walk."""
        found = conn.execute("SELECT parent_session_id, created_source FROM sessions WHERE id = %s", (session_id,)).fetchone()
        if found is None or found[1] in _UNSET_CREATED:
            return
        parent_id, surface = found
        current = session_id
        for _hop in range(1000):
            parent = parent_id and conn.execute(
                "SELECT parent_session_id, created_source FROM sessions WHERE id = %s", (parent_id,)).fetchone()
            if not parent or parent[1] not in (*_UNSET_CREATED, surface):
                return
            step = conn.execute(CHAIN_STEP_SQL, (parent_id,)).fetchone()
            if step is None or step[0] != current:
                return
            if parent[1] != surface:
                conn.execute("UPDATE sessions SET created_source = %s WHERE id = %s", (surface, parent_id))
            current, parent_id = parent_id, parent[0]

    def create_exclusive(self, session_id: SessionId, *, source: str, model: Optional[str] = None,
                         model_config: Optional[Mapping[str, Any]] = None, system_prompt: Optional[str] = None,
                         title: Optional[str] = None) -> SessionRecord:
        clean_title = sanitize_title(str(title)) if title is not None else None
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id])
            if conflict := _retirement.create_conflict(conn, session_id):
                existing = one(conn, GET_SQL + " WHERE s.id = %s", (session_id,)) if conflict[0] == "session_exists" else None
            else:
                existing = None
                conn.execute("INSERT INTO sessions (id, source, model, model_config, system_prompt, started_at) "
                             "VALUES (%s, %s, %s, %s, %s, %s)",
                             (session_id, source, model, json.dumps(dict(model_config)) if model_config else None,
                              system_prompt, time.time()))
                if clean_title:
                    self._titles.claim(conn, session_id, clean_title)
                    conn.execute("UPDATE sessions SET title = %s WHERE id = %s", (clean_title, session_id))
                return session_record(one(conn, GET_SQL + " WHERE s.id = %s", (session_id,)))
        if existing is not None:
            raise SessionExists(session_record(existing))
        raise RetiredSessionError(session_id, "session_deleted")

    # ── end, reopen, reset ──

    def end(self, session_id: SessionId, reason: str) -> None:
        with translated(), self._store.connection() as conn:
            self._stamp_end(conn, "UPDATE sessions SET ended_at = %s, end_reason = %s WHERE id = %s AND ended_at IS NULL",
                            (time.time(), reason, session_id), session_id, reason)

    @staticmethod
    def _stamp_end(conn: psycopg.Connection, sql: str, params: tuple, session_id: str, reason: str) -> int:
        """Run an end-stamp UPDATE; only a boundary this call wrote advances the peer's conversation generation."""
        changed = conn.execute(sql, params).rowcount
        if changed and reason in RESET_END_REASONS:
            peer = conn.execute("SELECT source, session_key FROM sessions WHERE id = %s", (session_id,)).fetchone()
            source, session_key = (str(value or "").strip() for value in peer) if peer else ("", "")
            if source and session_key:
                conn.execute(_BUMP_GENERATION_SQL, (source, session_key))
        return changed

    def retire_undrained_queue_rows(self, session_id: SessionId) -> int:
        with translated(), self._store.connection() as conn:
            return self._retire_queue(conn, session_id)

    @staticmethod
    def _retire_queue(conn: psycopg.Connection, session_id: str) -> int:
        """Deactivate the still-marked (never drained) busy-queue accept rows; deactivated, never deleted."""
        return conn.execute(
            "UPDATE messages SET active = 0 WHERE session_id = %s AND role = 'user' AND active = 1 "
            f"AND {marker('display_metadata', QUEUED_PROMPT_METADATA_KEY)} IN ('true', '1')", (session_id,)).rowcount

    def reopen(self, session_id: SessionId) -> None:
        with translated(), self._store.connection() as conn:
            self._retire_queue(conn, session_id)
            self._freeze_legacy_reset_children(conn, session_id)
            conn.execute("UPDATE sessions SET ended_at = NULL, end_reason = NULL WHERE id = %s", (session_id,))
            unarchive_auto_lineage(conn, session_id)  # resuming re-activates the chat: drop the idle sweep's archive

    @staticmethod
    def _freeze_legacy_reset_children(conn: psycopg.Connection, session_id: str) -> None:
        """Freeze markerless legacy reset children as ``_reset_from`` children, skipping explicit fork provenance and
        children that predate the parent itself."""
        for child in rows(
                conn,
                "SELECT child.id, child.model_config FROM sessions child WHERE child.parent_session_id = %s "
                f"AND {marker('child.model_config', '_reset_from')} IS NULL AND {marker('child.model_config', '_branched_from')} IS NULL "
                f"AND {marker('child.model_config', '_delegate_from')} IS NULL AND COALESCE(child.source, '') <> 'tool' "
                "AND child.started_at >= (SELECT p.started_at FROM sessions p WHERE p.id = child.parent_session_id) "
                "AND EXISTS (SELECT 1 FROM sessions p WHERE p.id = child.parent_session_id AND p.end_reason = ANY(%s) "
                "AND child.session_key IS NOT NULL AND child.session_key <> '' AND child.session_key = p.session_key)",
                (session_id, list(RESET_END_REASONS))):
            config = {**parse_model_config(child["model_config"]), "_reset_from": session_id}
            conn.execute("UPDATE sessions SET model_config = %s WHERE id = %s", (json.dumps(config), child["id"]))

    def promote_to_reset(self, session_id: SessionId, reason: str = END_REASON_SESSION_RESET) -> bool:
        if not session_id:
            return False
        try:
            with translated(), self._store.connection() as conn:
                return bool(self._stamp_end(
                    conn, "UPDATE sessions SET ended_at = %s, end_reason = %s WHERE id = %s AND (ended_at IS NULL "
                    f"OR end_reason IN ({RECOVERABLE_SQL}))", (time.time(), reason, session_id), session_id, reason))
        except PersistenceError:
            return False

    def reopen_if_explicitly_closed(self, session_id: SessionId, *, provenance: str, patience_s: Optional[float] = None) -> Optional[str]:
        if not session_id:
            return None
        with translated(), self._store.connection() as conn:
            if patience_s is not None:
                conn.execute("SELECT set_config('lock_timeout', %s, true)", (f"{max(1, int(patience_s * 1000))}ms",))
            row = one(conn, "SELECT ended_at, end_reason FROM sessions WHERE id = %s FOR UPDATE", (session_id,))
            if row is None or row["ended_at"] is None:
                return None
            reason = row["end_reason"]
            if reason == "compression" or reason in BOUNDARY_END_REASONS or is_automatic_end_reason(reason):
                return None
            if conn.execute(
                    "SELECT 1 FROM sessions child WHERE child.parent_session_id = %s AND "
                    f"COALESCE({marker('child.model_config', '_branched_from')}, '') <> %s AND "
                    f"COALESCE({marker('child.model_config', '_delegate_from')}, '') <> %s AND "
                    f"COALESCE({marker('child.model_config', '_reset_from')}, '') <> %s AND COALESCE(child.source, '') <> 'tool' LIMIT 1",
                    (session_id,) * 4).fetchone():
                return None  # a published continuation owns the lineage
            conn.execute("UPDATE sessions SET ended_at = NULL, end_reason = NULL WHERE id = %s AND ended_at = %s AND end_reason = %s",
                         (session_id, row["ended_at"], reason))
        return str(reason)

    # ── cwd, git and activity ──

    def update_cwd(self, session_id: SessionId, cwd: str, git_branch: Optional[str] = None,
                   git_repo_root: Optional[str] = None, *, replace_git_meta: bool = False) -> Optional[int]:
        if not session_id or not cwd:
            return None
        branch, repo_root = (git_branch or "").strip(), (git_repo_root or "").strip()
        with translated(), self._store.connection() as conn:
            current = conn.execute("SELECT cwd FROM sessions WHERE id = %s FOR UPDATE", (session_id,)).fetchone()
            if current is None:
                return None
            sets, params = ["cwd = %s", "git_metadata_generation = COALESCE(git_metadata_generation, 0) + 1"], [cwd]
            if current[0] != cwd or replace_git_meta:
                sets += ["git_branch = %s", "git_repo_root = %s"]
                params += [branch or None, repo_root or None]
            else:  # same cwd: only a captured (non-empty) value overwrites
                for column, value in (("git_branch", branch), ("git_repo_root", repo_root)):
                    if value:
                        sets.append(f"{column} = %s")
                        params.append(value)
            return int(conn.execute(f"UPDATE sessions SET {', '.join(sets)} WHERE id = %s RETURNING git_metadata_generation",
                                    (*params, session_id)).fetchone()[0])

    def publish_git_metadata(self, session_id: SessionId, cwd: str, generation: int, git_branch: Optional[str] = None,
                             git_repo_root: Optional[str] = None) -> bool:
        if not session_id or not cwd or not isinstance(generation, int) or isinstance(generation, bool) or generation < 1:
            return False
        fields = [(column, value) for column, value in (("git_branch", (git_branch or "").strip()),
                                                         ("git_repo_root", (git_repo_root or "").strip())) if value]
        if not fields:
            return False
        with translated(), self._store.connection() as conn:
            return conn.execute(
                f"UPDATE sessions SET {', '.join(f'{column} = %s' for column, _ in fields)} "
                "WHERE id = %s AND cwd = %s AND git_metadata_generation = %s",
                (*(value for _, value in fields), session_id, cwd, generation)).rowcount == 1

    def touch_activity(self, session_id: SessionId, at: Optional[float] = None, *, description: Optional[str] = None,
                       provenance: Optional[str] = None) -> None:
        if not session_id:
            return
        when = float(at if at is not None else time.time())
        with translated(), self._store.connection() as conn:
            conn.execute("SELECT set_config('lock_timeout', '500ms', true)")  # the activity patience
            conn.execute(
                "UPDATE sessions SET last_activity_at = %s, last_activity_description = %s, last_activity_provenance = %s "
                "WHERE id = %s AND (last_activity_at IS NULL OR last_activity_at < %s)",
                (when, bound_activity_description(description), normalize_activity_provenance(provenance), session_id, when))

    def clear_activity_labels(self, session_id: SessionId) -> None:
        if not session_id:
            return
        with translated(), self._store.connection() as conn:
            conn.execute("SELECT set_config('lock_timeout', '500ms', true)")
            conn.execute(
                "UPDATE sessions SET last_activity_description = '', last_activity_provenance = 'unknown' WHERE id = %s "
                "AND (COALESCE(last_activity_description, '') <> '' OR COALESCE(last_activity_provenance, 'unknown') <> 'unknown')",
                (session_id,))

    # ── single-row reads ──

    def get(self, session_id: SessionId) -> Optional[SessionRecord]:
        with translated(), self._store.connection() as conn:
            row = one(conn, GET_SQL + " WHERE s.id = %s", (session_id,))
        return session_record(row) if row else None

    def owns_session(self, session_id: SessionId) -> bool:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT profile_name FROM sessions WHERE id = %s", (session_id,)).fetchone()
        return row is not None and row[0] in (None, own_profile(self._store.scope))

    def store_owner(self) -> Optional[str]:
        return own_profile(self._store.scope)

    def resolve_id(self, id_or_prefix: str) -> Optional[SessionId]:
        from ._common import escape_like
        with translated(), self._store.connection() as conn:
            if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (id_or_prefix,)).fetchone():
                return SessionId(id_or_prefix)
            matches = conn.execute("SELECT id FROM sessions WHERE id LIKE %s ORDER BY started_at DESC LIMIT 2",
                                   (f"{escape_like(id_or_prefix)}%",)).fetchall()
        return SessionId(matches[0][0]) if len(matches) == 1 else None

    def is_kanban_owned(self, session_id: SessionId) -> bool:
        with translated(), self._store.connection() as conn:
            lineage = self._resume_lineage(conn, session_id)
            return bool(lineage) and conn.execute(
                "SELECT 1 FROM sessions WHERE id = ANY(%s) AND (source = 'kanban' OR created_source = 'kanban') LIMIT 1",
                (lineage,)).fetchone() is not None

    @staticmethod
    def _resume_lineage(conn: psycopg.Connection, session_id: str) -> list[str]:
        """The compression lineage a resume loads: the row's ancestors through its continuation edges, then the chain forward
        to its live tip; the row alone when it is not on the chain."""
        sql = "SELECT id, parent_session_id, source, model_config FROM sessions WHERE id = %s"
        session = one(conn, sql, (session_id,))
        if session is None or explicit_fork(session):
            return [session_id] if session else []
        root, seen = session, {session_id}
        while root["parent_session_id"] and not explicit_fork(root, include_reset=True):
            parent = one(conn, "SELECT id, parent_session_id, source, model_config, end_reason FROM sessions WHERE id = %s",
                         (root["parent_session_id"],))
            if not parent or parent["end_reason"] != "compression" or parent["id"] in seen:
                break
            root = parent
            seen.add(root["id"])
        lineage = chain_ids(conn, root["id"])
        return lineage if session_id in lineage else [session_id]

    def declared_scope_identity(self, session_id: SessionId) -> DeclaredScopeIdentity:
        with translated(), self._store.connection() as conn:
            row = one(conn, "SELECT source, parent_session_id, model_config FROM sessions WHERE id = %s", (session_id,))
        if row is None:
            return DeclaredScopeIdentity(is_fork_child=False, source="")
        return DeclaredScopeIdentity(is_fork_child=explicit_fork(row), source=str(row["source"] or "").strip())

    def descendants(self, session_id: SessionId) -> tuple[SessionEdge, ...]:
        with translated(), self._store.connection() as conn:
            found = conn.execute(_DESCENDANTS_SQL, (session_id,)).fetchall()
        return tuple(SessionEdge(session_id=SessionId(row[0]), parent_session_id=row[1], started_at=row[2]) for row in found)


# Each verb the repository forwards, by the collaborator that owns it.
_OWNERS: dict[str, tuple[str, ...]] = {
    "_lifecycle": (
        "create", "create_exclusive", "end", "reopen", "retire_undrained_queue_rows", "promote_to_reset",
        "reopen_if_explicitly_closed", "update_cwd", "publish_git_metadata", "touch_activity", "clear_activity_labels", "get",
        "owns_session", "store_owner", "resolve_id", "is_kanban_owned", "declared_scope_identity", "descendants"),
    "_titles": (
        "set_title", "set_auto_title", "set_title_source", "retitle_canonical_bot_chat", "replace_session_config",
        "patch_model_config", "advance_onboarding_run", "update_model", "set_runtime_lock", "set_yolo", "update_system_prompt",
        "request_prompt_refresh", "update_tool_pin", "set_archived", "set_pinned", "set_hidden", "set_read",
        "unarchive_recoverable", "backfill_repo_roots", "backfill_session_owners", "backfill_acp_session_cwds",
        "retag_worker_sessions", "get_title", "get_title_source", "get_by_title", "resolve_by_title", "next_title_in_lineage",
        "title_holder", "get_model_config_value", "session_ids_with_model_config_key", "prompt_refresh_epoch",
        "count_with_stored_prompt"),
    "_deletion": (
        "delete", "delete_many", "delete_if_empty", "delete_empty", "discard_unadmitted", "delete_targets",
        "is_empty_candidate", "count_empty"),
    "_listing": (
        "list_sessions", "search_sessions", "list_row", "summary", "records_created_surface", "last_active", "search_by_id",
        "count_sessions", "count_at_least", "count_by_source", "lifecycle_statuses", "roster_sessions",
        "list_gateway_sessions", "list_recent_sessions", "ids_owned_by", "list_cron_job_runs", "cron_run_identity",
        "list_skill_scaffolded_sessions", "list_unlinked_telegram_sessions", "distinct_session_cwds", "live_listing_facts",
        "first_session_started_at", "longest_session_id"),
    "_picker": ("sessions_in_workspace", "picker_session_facts", "subagent_session_ids"),
}


def _forward(owner_cls: type, owner: str, name: str) -> Any:
    target = getattr(owner_cls, name)

    @functools.wraps(target)  # keep the collaborator's real signature, so a caller-supplied contract (e.g. owner has no default) survives the facade
    def verb(self: PostgresSessionRepository, *args: Any, **kwargs: Any) -> Any:
        return getattr(getattr(self, owner), name)(*args, **kwargs)
    return verb


class PostgresSessionRepository:
    """Session rows of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._titles = TitlesConfig(store)
        self._lifecycle = _Lifecycle(store)
        self._lifecycle._titles = self._titles
        self._deletion = SessionDeletion(store)
        self._listing = SessionListing(store)
        self._picker = PickerReads(store)


# Each forwarding collaborator attribute to the class whose method it holds, so the facade can wrap the real function.
_OWNER_CLASSES: dict[str, type] = {
    "_lifecycle": _Lifecycle, "_titles": TitlesConfig, "_deletion": SessionDeletion,
    "_listing": SessionListing, "_picker": PickerReads,
}

for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresSessionRepository, _name, _forward(_OWNER_CLASSES[_owner], _owner, _name))

register_repository("sessions", PostgresSessionRepository)
