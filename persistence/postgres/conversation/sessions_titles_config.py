"""Titles, ``model_config``, the prompt snapshot and tool pin, the lifecycle flags and the backfills of the Postgres
session repository (``TitlesConfig``, the collaborator ``sessions.PostgresSessionRepository`` forwards to).

``model_config`` changes are read-modify-write under a row lock inside one transaction, so two writers of different keys
both land and a writer is never overwritten with a stale copy; a write against a missing row is a silent no-op.
"""

from __future__ import annotations

import json
import re
import time
from typing import Any, Callable, Mapping, Optional

import psycopg

from persistence import PersistenceError, SessionId
from persistence.conversation.sessions import (
    CANONICAL_BOT_CHAT_TITLE, ONBOARDING_RUN_KEY, RECOVERABLE_END_REASONS, RUNTIME_LOCK_KEY, YOLO_KEY, ArchiveChange,
    CanonicalTitleLocked, OnboardingAdvance, ReplaceSessionConfig, RuntimeLock, SessionRecord, TitleConflict, TitleSource,
    parse_model_config, sanitize_title,
)
from session_rules import onboarding_flow

from .._backend import PostgresStore
from .._errors import translated
from ._common import (
    GET_SQL, LINEAGE_CTE, RECOVERABLE_SQL, TITLE_SOURCES, ascii_lower_sql, compression_tip, escape_like, not_forked_from, one,
    own_profile, session_record, store_prompt, touch_prompts,
)

__all__ = ["TitlesConfig", "next_title_on", "unarchive_auto_lineage"]

_RANK = {TitleSource.DERIVED.value: 0, TitleSource.LLM.value: 1, TitleSource.USER.value: 2}
_NUMBERED = re.compile(r"^(.*?) #(\d+)$")
_PROFILE_REFRESH_KEY = "prompt_refresh.epoch"
_SESSION_REFRESH_PREFIX = "prompt_refresh.epoch:"
_RETAG_GATE = "kanban_worker_source_retagged:"
_EMPTY_SESSION = ("message_count = 0 AND ended_at IS NOT NULL AND archived = 0 AND NOT EXISTS ("
                  "SELECT 1 FROM messages WHERE messages.session_id = sessions.id)")
_ANCESTORS_SQL = (
    "WITH RECURSIVE ancestors(id) AS (SELECT %s::text UNION SELECT parent.id FROM ancestors a "
    "JOIN sessions child ON child.id = a.id JOIN sessions parent ON parent.id = child.parent_session_id "
    "WHERE parent.end_reason = 'compression'" + not_forked_from("child", "parent.id") + ") "
    "SELECT 1 FROM ancestors WHERE id = %s AND id <> %s LIMIT 1")
_LOCKED_TITLE_TEXT = ("This is the bot's canonical Bot Chat — its name is its identity, and renaming it would orphan "
                      "the conversation. To start fresh, create a new bot instead.")


def _rank(source: Optional[str]) -> int:
    """A stored title source's rank; a NULL one (a row before provenance) ranks as a user title."""
    return _RANK[TitleSource.USER.value] if source is None else _RANK.get(str(source), 0)


def _bot_chat_released(archived: Any, auto_archived: Any, tip_end_reason: Optional[str]) -> bool:
    """Whether an archived row titled "Bot Chat" no longer holds the name: archived deliberately (not by the idle sweep,
    whose re-activation undoes) and without a recoverable reaper stamp on its lineage tip."""
    return bool(archived) and not auto_archived and (tip_end_reason or "") not in RECOVERABLE_END_REASONS


def _set_lineage(conn: psycopg.Connection, column: str, session_id: str, value: Any, extra: str = "") -> list[str]:
    """Set one column across a whole compression lineage, returning the ids written: a listing projects roots forward to
    their tip, so writing only the tip would let the root resurrect it on refresh. ``extra`` is a trusted ``, col = expr``."""
    return [row[0] for row in conn.execute(
        LINEAGE_CTE + f"UPDATE sessions SET {column} = %s{extra} WHERE id IN (SELECT id FROM lineage) RETURNING id",
        (session_id, session_id, value)).fetchall()]


def unarchive_auto_lineage(conn: psycopg.Connection, session_id: str) -> bool:
    """Un-hide a lineage the idle sweep archived. A lineage holding any deliberately archived row is left alone: a manual
    archive stays until the user un-archives it. True when rows were un-hidden."""
    if conn.execute(LINEAGE_CTE + "SELECT 1 FROM sessions WHERE id IN (SELECT id FROM lineage) AND archived <> 0 "
                    "AND COALESCE(auto_archived, 0) = 0 LIMIT 1", (session_id, session_id)).fetchone():
        return False
    return conn.execute(LINEAGE_CTE + "UPDATE sessions SET archived = 0, auto_archived = 0 "
                        "WHERE id IN (SELECT id FROM lineage) AND archived <> 0", (session_id, session_id)).rowcount > 0


def _retire_bot_chat(conn: psycopg.Connection, session_id: str) -> None:
    """A deliberate archive of the canonical Bot Chat retires its name, so the next bot click mints a fresh one. The
    lineage's recoverable ``end_reason`` is cleared (``ended_at`` stays), its title released and the lineage un-hidden."""
    held = [row[0] for row in conn.execute(
        LINEAGE_CTE + "SELECT id FROM sessions WHERE id IN (SELECT id FROM lineage) AND title = %s",
        (session_id, session_id, CANONICAL_BOT_CHAT_TITLE)).fetchall()]
    if not held:
        return
    conn.execute(LINEAGE_CTE + f"UPDATE sessions SET end_reason = CASE WHEN end_reason IN ({RECOVERABLE_SQL}) THEN NULL "
                 "ELSE end_reason END, hidden = 0 WHERE id IN (SELECT id FROM lineage)", (session_id, session_id))
    conn.execute("UPDATE sessions SET title = NULL, title_source = NULL WHERE id = ANY(%s)", (held,))


def _merge(config: dict[str, Any], patch: Mapping[str, Any]) -> Optional[str]:
    """``patch`` merged into ``config`` (``None`` deletes a key) as the stored JSON, ``None`` when nothing is left."""
    for key, value in patch.items():
        if value is None:
            config.pop(key, None)
        else:
            config[key] = value
    return json.dumps(config) if config else None


def next_title_on(conn: psycopg.Connection, base_title: str) -> str:
    """The next free name in ``base_title``'s lineage (``name``, ``name #2``, ...), read on the caller's connection."""
    match = _NUMBERED.match(base_title)
    base = match.group(1) if match else base_title
    titles = [row[0] for row in conn.execute("SELECT title FROM sessions WHERE title = %s OR title LIKE %s", (base, f"{escape_like(base)} #%")).fetchall()]
    if not titles:
        return base
    numbers = [int(m.group(2)) for m in map(_NUMBERED.match, titles) if m]  # the unnumbered original counts as #1
    return f"{base} #{max([1, *numbers]) + 1}"


class TitlesConfig:
    """Titles, configuration, flags and backfills of the session rows."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # ── titles ──

    def claim(self, conn: psycopg.Connection, session_id: str, title: str) -> Optional[str]:
        """Free ``title`` for ``session_id`` inside the caller's transaction, or raise :class:`TitleConflict` when another
        session legitimately holds it. Returns the id whose title was cleared, else ``None``."""
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 1))", (title,))
        held = one(conn, f"SELECT id, archived, auto_archived, hidden, ({_EMPTY_SESSION}) AS ghost FROM sessions "
                         "WHERE title = %s AND id <> %s ORDER BY started_at, id LIMIT 1 FOR UPDATE", (title, session_id))
        if held is None:
            return None
        holder = held["id"]
        # A compressed ancestor holding the title cannot be freed by the user, so it transfers onto the tip.
        if conn.execute(_ANCESTORS_SQL, (session_id, holder, session_id)).fetchone():
            conn.execute("UPDATE sessions SET title = NULL WHERE id = %s", (holder,))
            return holder
        tip_end = conn.execute("SELECT end_reason FROM sessions WHERE id = %s", (compression_tip(conn, holder),)).fetchone()
        retired = title == CANONICAL_BOT_CHAT_TITLE and _bot_chat_released(held["archived"], held["auto_archived"], tip_end[0])
        # An ended, empty, visible ghost (an abandoned new chat no listing shows) yields too.
        if retired or (held["ghost"] and not held["hidden"]):
            conn.execute("UPDATE sessions SET title = NULL, title_source = NULL WHERE id = %s", (holder,))
            return holder
        raise TitleConflict(title, SessionId(holder))

    def write_title_in(self, conn: psycopg.Connection, session_id: str, title: Optional[str], source: str) -> list[str]:
        """Write a title under the provenance precedence inside the caller's transaction: a ``user`` write always lands, a
        derived or llm one only over an untitled row or a strictly lower authority. Read and write share one row lock, so a
        manual rename racing a generation is not clobbered. Returns the ids written: the session, then a holder the
        uniqueness rule freed the name from."""
        clean = sanitize_title(title)
        user = source == TitleSource.USER.value
        current = one(conn, "SELECT title, title_source, hidden FROM sessions WHERE id = %s FOR UPDATE", (session_id,))
        if current is None:
            return []
        # The canonical Bot Chat's name is its identity; hidden is what tells it from a visible session of that name.
        if (current["title"] or "") == CANONICAL_BOT_CHAT_TITLE and bool(current["hidden"]) and clean != CANONICAL_BOT_CHAT_TITLE:
            if user:
                raise CanonicalTitleLocked(SessionId(session_id))
            return []
        if not user and current["title"] is not None and _rank(current["title_source"]) >= _rank(source):
            return []
        cleared = self.claim(conn, session_id, clean) if clean else None
        changed = conn.execute("UPDATE sessions SET title = %s, title_source = %s WHERE id = %s",
                               (clean, source if clean else None, session_id)).rowcount
        return [sid for sid in (session_id if changed else None, cleared) if sid]

    def _write_title(self, session_id: str, title: Optional[str], source: str) -> bool:
        with translated(), self._store.connection() as conn:
            return bool(self.write_title_in(conn, session_id, title, source))

    def set_title(self, session_id: SessionId, title: Optional[str]) -> bool:
        return self._write_title(session_id, title, TitleSource.USER.value)

    def set_auto_title(self, session_id: SessionId, title: str, *, source: TitleSource) -> bool:
        if source is TitleSource.USER:
            raise ValueError(f"invalid automatic title source: {source.value!r}")
        return self._write_title(session_id, title, source.value)

    def set_title_source(self, session_id: SessionId, source: TitleSource) -> bool:
        with translated(), self._store.connection() as conn:
            return conn.execute("UPDATE sessions SET title_source = %s WHERE id = %s AND title IS NOT NULL",
                                (source.value, session_id)).rowcount > 0

    def retitle_canonical_bot_chat(self, session_id: SessionId, title: str) -> bool:
        with translated(), self._store.connection() as conn:
            return bool(conn.execute("UPDATE sessions SET title = %s, title_source = %s, hidden = 0 WHERE id = %s AND title = %s",
                                     (title, TitleSource.USER.value, session_id, CANONICAL_BOT_CHAT_TITLE)).rowcount)

    def get_title(self, session_id: SessionId) -> Optional[str]:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT title FROM sessions WHERE id = %s", (session_id,)).fetchone()
        return row[0] if row else None

    def get_title_source(self, session_id: SessionId) -> Optional[TitleSource]:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT title, title_source FROM sessions WHERE id = %s", (session_id,)).fetchone()
        return TITLE_SOURCES.get(row[1]) if row and row[0] is not None else None

    def get_by_title(self, title: str) -> Optional[SessionRecord]:
        with translated(), self._store.connection() as conn:
            row = one(conn, GET_SQL + " WHERE s.title = %s ORDER BY s.started_at DESC, s.id LIMIT 1", (title,))
            if row is None:
                return None
            if title == CANONICAL_BOT_CHAT_TITLE and row["archived"]:
                tip = conn.execute("SELECT end_reason FROM sessions WHERE id = %s", (compression_tip(conn, row["id"]),)).fetchone()
                if _bot_chat_released(row["archived"], row["auto_archived"], tip[0] if tip else row["end_reason"]):
                    return None
        return session_record(row)

    def resolve_by_title(self, title: str) -> Optional[SessionId]:
        exact = self.get_by_title(title)
        if title == CANONICAL_BOT_CHAT_TITLE:  # the canonical chat's identity is its exact title, never a numbered row
            return exact.session_id if exact else None
        with translated(), self._store.connection() as conn:
            numbered = conn.execute("SELECT id FROM sessions WHERE title LIKE %s ORDER BY started_at DESC, id DESC LIMIT 1",
                                    (f"{escape_like(title)} #%",)).fetchone()
        return SessionId(numbered[0]) if numbered else (exact.session_id if exact else None)

    def next_title_in_lineage(self, base_title: str) -> str:
        with translated(), self._store.connection() as conn:
            return next_title_on(conn, base_title)

    def title_holder(self, title: str, *, excluding: SessionId) -> Optional[SessionId]:
        if not title:
            return None
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT id FROM sessions WHERE title = %s AND id <> %s ORDER BY started_at, id LIMIT 1",
                               (title, excluding)).fetchone()
        return SessionId(row[0]) if row else None

    # ── model config ──

    def _patch(self, session_id: str, patch: Mapping[str, Any], sql: str = "UPDATE sessions SET model_config = %s WHERE id = %s",
               extra: tuple = ()) -> None:
        """Merge ``patch`` into the row's ``model_config`` and run ``sql`` (bound ``extra`` values, the merged config, the id)
        in one transaction; a missing row is a no-op."""
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT model_config FROM sessions WHERE id = %s FOR UPDATE", (session_id,)).fetchone()
            if row is None:
                return
            conn.execute(sql, (*extra[:1], _merge(parse_model_config(row[0]), patch), *extra[1:], session_id))

    def replace_session_config(self, session_id: SessionId, command: ReplaceSessionConfig) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("UPDATE sessions SET model_config = %s, model = COALESCE(%s, model) WHERE id = %s",
                         (json.dumps(dict(command.model_config)), command.model, session_id))

    def patch_model_config(self, session_id: SessionId, patch: Mapping[str, Optional[Any]]) -> None:
        if session_id and patch:
            self._patch(session_id, patch)

    def update_model(self, session_id: SessionId, model: str, provider: Optional[str] = None, *,
                     base_url: Optional[str] = None, api_mode: Optional[str] = None) -> None:
        patch: dict[str, Any] = {RUNTIME_LOCK_KEY: None}
        if model:
            patch["model"] = model
        if provider:
            route = {"provider": provider, "base_url": base_url or None, "api_mode": api_mode or None}
            # The nested route names its model: a fallback may later rewrite the model column, and a resume must still
            # pair this provider with this model.
            patch.update(route, gateway_runtime={**route, "model": model or None})
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT model_config FROM sessions WHERE id = %s FOR UPDATE", (session_id,)).fetchone()
            if row is not None:
                conn.execute("UPDATE sessions SET model = %s, model_config = %s WHERE id = %s",
                             (model, _merge(parse_model_config(row[0]), patch), session_id))

    def set_runtime_lock(self, session_id: SessionId, lock: RuntimeLock) -> None:
        stored = {**lock.as_mapping(), "updated_at": time.time()}
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT model_config FROM sessions WHERE id = %s FOR UPDATE", (session_id,)).fetchone()
            if row is not None:
                conn.execute("UPDATE sessions SET model_config = %s, model = COALESCE(%s, model) WHERE id = %s",
                             (_merge(parse_model_config(row[0]), {RUNTIME_LOCK_KEY: stored}), lock.model, session_id))

    def set_yolo(self, session_id: SessionId, enabled: bool) -> None:
        if session_id:
            self._patch(session_id, {YOLO_KEY: bool(enabled)})

    def get_model_config_value(self, session_id: SessionId, key: str, default: Any = None) -> Any:
        with translated(), self._store.connection() as conn:
            row = conn.execute("SELECT model_config FROM sessions WHERE id = %s", (session_id,)).fetchone()
        return parse_model_config(row[0] if row else None).get(key, default)

    def session_ids_with_model_config_key(self, key: str) -> tuple[SessionId, ...]:
        with translated(), self._store.connection() as conn:
            found = conn.execute("SELECT id FROM sessions WHERE cfg_marker(model_config, %s) IS NOT NULL "
                                 "ORDER BY started_at DESC, id DESC", (key,)).fetchall()
        return tuple(SessionId(row[0]) for row in found)

    def advance_onboarding_run(self, session_id: SessionId, event: Any, *, now: float) -> OnboardingAdvance:
        outcome: dict[str, Any] = {}

        def update(current: Any) -> Any:
            if not isinstance(current, dict):
                return current
            outcome["was_active"] = onboarding_flow.is_active(current)
            outcome["step"] = onboarding_flow.apply(current, event, onboarding_flow.Facts.from_stored(current["facts"]), now=now)
            return outcome["step"].record
        with translated(), self._store.connection() as conn:
            tip = compression_tip(conn, session_id)
            row = conn.execute("SELECT model_config FROM sessions WHERE id = %s FOR UPDATE", (tip,)).fetchone()
            if row is None:
                return OnboardingAdvance(session_id=None, was_active=False, step=None)
            config = parse_model_config(row[0])
            if (value := update(config.get(ONBOARDING_RUN_KEY))) is None:
                config.pop(ONBOARDING_RUN_KEY, None)
            else:
                config[ONBOARDING_RUN_KEY] = value
            conn.execute("UPDATE sessions SET model_config = %s WHERE id = %s", (json.dumps(config), tip))
        return OnboardingAdvance(session_id=SessionId(tip), was_active=outcome.get("was_active", False), step=outcome.get("step"))

    # ── the prompt snapshot and the tool pin ──

    def update_system_prompt(self, session_id: SessionId, system_prompt: Optional[str]) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("UPDATE sessions SET system_prompt_hash = %s, system_prompt = NULL WHERE id = %s",
                         (store_prompt(conn, system_prompt), session_id))
            touch_prompts(conn)

    def update_tool_pin(self, session_id: SessionId, tool_pin: Any) -> None:
        payload = json.dumps(tool_pin) if tool_pin is not None else None
        with translated(), self._store.connection() as conn:
            conn.execute("UPDATE sessions SET tool_names = %s WHERE id = %s", (store_prompt(conn, payload), session_id))
            touch_prompts(conn)

    def request_prompt_refresh(self, session_id: Optional[SessionId] = None) -> int:
        key = _PROFILE_REFRESH_KEY if session_id is None else _SESSION_REFRESH_PREFIX + session_id
        with translated(), self._store.connection() as conn:
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended('prompt_refresh', 2))")  # one counter orders every request
            newest = conn.execute(
                "SELECT MAX(value::bigint) FROM state_meta WHERE (key = %s OR starts_with(key, %s)) AND value ~ '^[0-9]+$'",
                (_PROFILE_REFRESH_KEY, _SESSION_REFRESH_PREFIX)).fetchone()[0]
            epoch = int(newest or 0) + 1
            conn.execute("INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                         (key, str(epoch)))
        return epoch

    def prompt_refresh_epoch(self, session_id: SessionId) -> int:
        with translated(), self._store.connection() as conn:
            newest = conn.execute("SELECT MAX(value::bigint) FROM state_meta WHERE key IN (%s, %s) AND value ~ '^[0-9]+$'",
                                  (_PROFILE_REFRESH_KEY, _SESSION_REFRESH_PREFIX + session_id)).fetchone()[0]
        return int(newest or 0)

    def count_with_stored_prompt(self) -> int:
        with translated(), self._store.connection() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM sessions WHERE system_prompt_hash IS NOT NULL "
                                    "OR system_prompt IS NOT NULL").fetchone()[0])

    # ── lifecycle flags ──

    def set_archived(self, session_id: SessionId, archived: bool, *, notify: bool = True) -> ArchiveChange:
        with translated(), self._store.connection() as conn:
            return self._archive(conn, session_id, archived, notify)

    def _archive(self, conn: psycopg.Connection, session_id: str, archived: bool, notify: bool) -> ArchiveChange:
        """The deliberate archive (or un-archive) of a lineage: it clears the idle sweep's ``auto_archived`` provenance, and
        archiving retires the canonical Bot Chat name in the same write."""
        before = conn.execute("SELECT archived FROM sessions WHERE id = %s", (session_id,)).fetchone()
        ids = _set_lineage(conn, "archived", session_id, int(archived), ", auto_archived = 0")
        if archived and ids:
            _retire_bot_chat(conn, session_id)
        newly = bool(archived and ids and before is not None and not before[0])
        return ArchiveChange(changed=bool(ids), archived_ids=tuple(SessionId(i) for i in dict.fromkeys(ids)) if newly and notify else ())

    def set_pinned(self, session_id: SessionId, pinned: bool) -> bool:
        with translated(), self._store.connection() as conn:
            done = bool(_set_lineage(conn, "pinned", session_id, int(pinned)))
            if pinned:
                row = conn.execute("SELECT hidden, title FROM sessions WHERE id = %s", (session_id,)).fetchone()
                # The hidden canonical Bot Chat stays hidden: it is reachable only through the bot row.
                if not (row and row[0] and (row[1] or "") == CANONICAL_BOT_CHAT_TITLE):
                    _set_lineage(conn, "hidden", session_id, 0)
        return done

    def set_hidden(self, session_id: SessionId, hidden: bool) -> bool:
        with translated(), self._store.connection() as conn:
            return bool(_set_lineage(conn, "hidden", session_id, int(hidden)))

    def set_read(self, session_id: SessionId, read: bool = True) -> bool:
        with translated(), self._store.connection() as conn:
            return bool(_set_lineage(conn, "last_read_at", session_id, time.time() if read else 0.0))

    def unarchive_recoverable(self, session_id: SessionId) -> bool:
        if not session_id:
            return False
        try:
            with translated(), self._store.connection() as conn:
                row = conn.execute("SELECT archived, end_reason FROM sessions WHERE id = %s", (session_id,)).fetchone()
                if not row or not row[0]:
                    return False
                tip_id = compression_tip(conn, session_id)  # the accidental stamp lives on the live tip
                tip = conn.execute("SELECT end_reason FROM sessions WHERE id = %s", (tip_id,)).fetchone() or row
                if (tip[0] or "") not in RECOVERABLE_END_REASONS or not self._archive(conn, session_id, False, True).changed:
                    return False
                # Clear the accidental end stamp, or a later deliberate archive would auto-resurrect on the next lookup.
                conn.execute("UPDATE sessions SET ended_at = NULL, end_reason = NULL WHERE id = %s", (tip_id,))
                return True
        except PersistenceError:
            return False

    # ── backfills ──

    def backfill_repo_roots(self, cwd_to_root: Mapping[str, str]) -> None:
        pairs = [(root, cwd) for cwd, root in cwd_to_root.items() if root and cwd]
        if not pairs:
            return
        with translated(), self._store.connection() as conn, conn.cursor() as cursor:
            cursor.executemany("UPDATE sessions SET git_repo_root = %s WHERE cwd = %s AND COALESCE(git_repo_root, '') = ''", pairs)

    def backfill_session_owners(self, *, stamp: Optional[str] = None) -> int:
        owner = (own_profile(self._store.scope) if stamp is None else stamp) or ""
        if not owner.strip():
            return 0
        with translated(), self._store.connection() as conn:
            return conn.execute("UPDATE sessions SET profile_name = %s WHERE profile_name IS NULL OR TRIM(profile_name) = ''",
                                (owner.strip(),)).rowcount

    def backfill_acp_session_cwds(self) -> int:
        with translated(), self._store.connection() as conn:
            return conn.execute(
                "UPDATE sessions SET cwd = cfg_marker(model_config, 'cwd') WHERE source = 'acp' AND COALESCE(cwd, '') = '' "
                "AND COALESCE(cfg_marker(model_config, 'cwd'), '') <> ''").rowcount

    def retag_worker_sessions(self, workspaces_root: str) -> int:
        prefix = str(workspaces_root).rstrip("/\\")
        if not prefix:
            return 0
        gate = _RETAG_GATE + prefix
        with translated(), self._store.connection() as conn:
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 3))", (gate,))
            gated = conn.execute("SELECT value FROM state_meta WHERE key = %s", (gate,)).fetchone()
            if gated and gated[0] == "1":
                return 0
            escaped = escape_like(prefix)
            retagged = conn.execute(
                "UPDATE sessions SET source = 'kanban' WHERE source = 'cli' AND (cwd = %s OR "
                f"{ascii_lower_sql('cwd')} LIKE {ascii_lower_sql('%s')} OR {ascii_lower_sql('cwd')} LIKE {ascii_lower_sql('%s')})",
                (prefix, f"{escaped}/%", f"{escaped}\\\\%")).rowcount
            conn.execute("INSERT INTO state_meta (key, value) VALUES (%s, '1') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (gate,))
            return retagged
