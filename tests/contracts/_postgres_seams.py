"""Test seams for the Postgres backend: the fixture hooks the contract suites call on the in-memory reference, given their Postgres meaning.

``ContractPostgresBackend`` serves any profile the suites name, each in a schema of its own, and attaches to every store handle it opens the seeding seams of the reference repositories: ``search.seed_session``, ``search.seed_message``, ``search.seed_deferred_rebuild``, ``usage.seed_session``, ``usage.set_session_archived``, ``sessions.seed_ledger_admission``, ``runtime.seed_local_receipt`` and ``runtime.seed_retirement``. Each seeds the rows main stores, through the contract verbs where one exists and otherwise through direct SQL on the handle's pooled connection. Every handle also carries ``owner_profile``, the profile the backend stamps as the store's owner. ``scope_store(scope)["sessions"][id]`` writes raw cells of one stored session row, ``begin_epoch(scope, instance_id)`` begins an authority epoch, ``replace_store(scope)`` and ``close_store_under(scope)`` supersede the pool under a scope's open handles. The seeding seams that call a repository verb (``sessions.create``, ``messages.append``) need that repository, which a later task registers. These are test plumbing; nothing here is product code.
"""

from __future__ import annotations

import json
import time
from datetime import datetime
from functools import partial
from typing import Any, Mapping, Optional, Sequence

import psycopg

from persistence import MessageId, ProfileScope, RowVisibility, SessionId
from persistence.conversation.messages import NewMessage
from persistence.conversation.sessions import NewSession
from persistence.core.canonical import canonical_json
from persistence.postgres import PostgresBackend, PostgresStore
from persistence.postgres._pool import _checked_schema
from tests.contracts._postgres_backend import schema_name

# ``main``'s state_meta key prefixes for the local policy receipt and the retirement marker.
_POLICY_PREFIX = "gateway.local_policy.v1:"
_RETIRED_PREFIX = "gateway.retired_session.v1."


def _write(store: PostgresStore, statement: str, params: Sequence[Any] = ()) -> int:
    """Run one statement in its own transaction on the store's schema; returns the changed row count."""
    with store.connection() as conn:
        return conn.execute(statement, tuple(params)).rowcount


# ── search: sessions and rows the filters read ──────────────────────────────


def _search_seed_session(store: PostgresStore, session_id: str, *, source: Optional[str] = None, model: Optional[str] = None,
                         started_at: Optional[float] = None, delegate_child: bool = False) -> SessionId:
    """A stored session row with the start time and source the filters read; a delegate child carries ``main``'s ``_delegate_from`` creation marker."""
    store.sessions.create(NewSession(SessionId(session_id), source, model=model))
    if started_at is not None:
        _write(store, "UPDATE sessions SET started_at = %s WHERE id = %s", (started_at, session_id))
    if delegate_child:
        _write(store, "UPDATE sessions SET model_config = %s WHERE id = %s", (json.dumps({"_delegate_from": "seed-parent"}), session_id))
    return SessionId(session_id)


_VISIBILITY_FLAGS = {RowVisibility.REWOUND: (0, 0), RowVisibility.COMPACTION_ARCHIVED: (0, 1)}


def _search_seed_message(store: PostgresStore, session_id: str, role: str, content: Any, *, timestamp: float,
                         tool_name: Optional[str] = None, tool_calls: Sequence[Mapping[str, Any]] = (),
                         display_kind: Optional[str] = None, visibility: RowVisibility = RowVisibility.ACTIVE,
                         message_uid: Optional[str] = None) -> MessageId:
    """One transcript row appended through the messages verb, then given the stored ``active``/``compacted`` flags of ``visibility``."""
    message = NewMessage(role, content, float(timestamp), tool_name=tool_name, tool_calls=tuple(tool_calls), display_kind=display_kind,
                         message_uid=message_uid)
    row_id = store.messages.append(SessionId(session_id), message)
    if visibility is not RowVisibility.ACTIVE:
        _write(store, "UPDATE messages SET active = %s, compacted = %s WHERE id = %s", (*_VISIBILITY_FLAGS[visibility], row_id))
    return row_id


_UPSERT_META = "INSERT INTO state_meta(key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"


def _search_seed_deferred_rebuild(store: PostgresStore, total: int, indexed: int) -> None:
    """The deferred rebuild markers ``main`` keeps in ``state_meta``: the high-water id (``total``) and the backfill progress (``indexed``)."""
    _write(store, _UPSERT_META, ("fts_rebuild_high_water", str(int(total))))
    _write(store, _UPSERT_META, ("fts_rebuild_progress", str(int(indexed))))


# ── usage: the session columns the totals filter reads ──────────────────────


def _usage_seed_session(store: PostgresStore, session_id: str, *, message_count: int = 0,
                        parent_session_id: Optional[str] = None, archived: bool = False) -> SessionId:
    """A ``cli`` session row with the stored message count, parent link and archived flag the totals filter reads."""
    parent = SessionId(parent_session_id) if parent_session_id else None
    store.sessions.create(NewSession(SessionId(session_id), "cli", parent_session_id=parent))
    _write(store, "UPDATE sessions SET message_count = %s, archived = %s WHERE id = %s", (message_count, int(archived), session_id))
    return SessionId(session_id)


def _usage_set_session_archived(store: PostgresStore, session_id: str, archived: bool) -> None:
    if not _write(store, "UPDATE sessions SET archived = %s WHERE id = %s", (int(archived), session_id)):
        raise KeyError(session_id)


# ── sessions: the admissions ledger the delete fence reads ──────────────────


def _seed_ledger_admission(store: PostgresStore, session_id: SessionId, *, status: str = "queued") -> None:
    """One ``session_admissions`` row targeting ``session_id`` in ``status``; a started row carries the owner epoch and generation the schema requires."""
    with store.connection() as conn:
        (count,) = conn.execute("SELECT COUNT(*) FROM session_admissions").fetchone()
        admission_id = f"seed-adm-{count}"
        conn.execute(
            "INSERT INTO session_admissions(admission_id, request_id, principal_id, target_session_id, lineage_json,"
            " payload_json, payload_digest, intent, status, owner_epoch, generation) VALUES (%s, %s, %s, %s, %s, %s, %s, 'queue', %s, %s, %s)",
            (admission_id, admission_id, "contract-seed", str(session_id), json.dumps([str(session_id)]), "{}", "", status,
             0, 0 if status == "started" else None))


# ── runtime: the local policy receipt and the retirement marker ────────────


def _seed_local_receipt(store: PostgresStore, session_id: str, receipt: Mapping[str, Any]) -> None:
    """``receipt`` stored as ``main`` keeps a local policy receipt: canonical JSON under ``POLICY_PREFIX + session_id``."""
    _write(store, _UPSERT_META, (_POLICY_PREFIX + session_id, canonical_json(dict(receipt))))


def _seed_retirement(store: PostgresStore, session_id: str, *, expires: bool = False) -> None:
    """The retirement marker ``main``'s ``retire_routes`` writes for ``session_id``, alone; ``expires`` makes it a sweep's marker."""
    value = {"retired_at": time.time(), "own": True, **({"expires": True} if expires else {})}
    _write(store, _UPSERT_META, (_RETIRED_PREFIX + session_id, json.dumps(value)))


# ── raw session cells (the reference's row-dict seam) ───────────────────────


def _cell(value: Any) -> Any:
    """A datetime is stored as ``main`` stores instants, epoch seconds; anything else lands as given."""
    return value.timestamp() if isinstance(value, datetime) else value


def _session_columns(store: PostgresStore) -> set[str]:
    with store.connection() as conn:
        rows = conn.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'sessions'")
        return {row[0] for row in rows}


class _SessionCells:
    """One stored session row: assigning a cell writes that column as given, bypassing every typed write path."""

    def __init__(self, store: PostgresStore, session_id: str) -> None:
        self._store = store
        self._session_id = session_id

    def __setitem__(self, column: str, value: Any) -> None:
        self.update({column: value})

    def update(self, cells: Optional[Mapping[str, Any]] = None, **more: Any) -> None:
        cells = {**(cells or {}), **more}
        unknown = set(cells) - _session_columns(self._store)
        if unknown:
            raise KeyError(f"sessions has no column {sorted(unknown)}")
        assignments = ", ".join(f'"{column}" = %s' for column in cells)
        params = [_cell(value) for value in cells.values()]
        if not _write(self._store, f"UPDATE sessions SET {assignments} WHERE id = %s", (*params, self._session_id)):
            raise KeyError(self._session_id)


class _SessionRows:
    """The stored session rows of one profile, by id."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def __getitem__(self, session_id: str) -> _SessionCells:
        with self._store.connection() as conn:
            found = conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,)).fetchone()
        if found is None:
            raise KeyError(session_id)
        return _SessionCells(self._store, session_id)


# ── the authority epoch ─────────────────────────────────────────────────────


def _begin_epoch(conn: psycopg.Connection, instance_id: str) -> int:
    """The write ``main``'s ``begin_runtime_epoch`` makes: the singleton epoch row advanced and stamped with ``instance_id``."""
    row = conn.execute(
        "INSERT INTO runtime_epoch(singleton, epoch, instance_id) VALUES (1, 1, %s)"
        " ON CONFLICT (singleton) DO UPDATE SET epoch = runtime_epoch.epoch + 1, instance_id = EXCLUDED.instance_id RETURNING epoch",
        (instance_id,)).fetchone()
    return int(row[0])


# ── the backend ─────────────────────────────────────────────────────────────


def _attach_seams(store: PostgresStore) -> PostgresStore:
    store.owner_profile = store.scope.name
    for attribute, name, seam in (
        ("search", "seed_session", _search_seed_session),
        ("search", "seed_message", _search_seed_message),
        ("search", "seed_deferred_rebuild", _search_seed_deferred_rebuild),
        ("usage", "seed_session", _usage_seed_session),
        ("usage", "set_session_archived", _usage_set_session_archived),
        ("sessions", "seed_ledger_admission", _seed_ledger_admission),
        ("runtime", "seed_local_receipt", _seed_local_receipt),
        ("runtime", "seed_retirement", _seed_retirement),
    ):
        # A seam whose repository is not registered yet stays absent; the suite that needs it fails there, not here.
        repository = getattr(store, attribute, None)
        if repository is not None:
            setattr(repository, name, partial(seam, store))
    return store


class ContractPostgresBackend(PostgresBackend):
    """The Postgres backend as the contract suites drive it: every profile they name is served in a schema of its own, and every handle carries the seeding seams."""

    def __init__(self, scopes_to_schema: Mapping[str, str], dsn: str, *, token: str) -> None:
        super().__init__(scopes_to_schema, dsn)
        self._token = token

    def schemas(self) -> list[str]:
        """Every schema this backend served, for the fixture's cleanup."""
        return list(self._scopes_to_schema.values())

    def open(self, scope: ProfileScope) -> PostgresStore:
        # PostgresBackend has no public hook to serve one more profile, so this fixture class, and nothing else in the suite, adds the schema to its private map.
        with self._lock:
            self._scopes_to_schema.setdefault(scope.hermes_home_key, _checked_schema(schema_name(self._token, scope)))
        return _attach_seams(super().open(scope))

    def scope_store(self, scope: ProfileScope) -> dict[str, Any]:
        """The reference's namespace shape over ``scope``'s store: ``["sessions"][id]`` writes raw cells of one stored row."""
        return {"sessions": _SessionRows(self.open(scope))}

    def begin_epoch(self, scope: ProfileScope, instance_id: str) -> int:
        """Begin an authority epoch on ``scope``'s store in one transaction, as the reference's authority state does on its own."""
        with self.open(scope).connection() as conn:
            return _begin_epoch(conn, instance_id)

    def close_store_under(self, scope: ProfileScope) -> None:
        """Force-close ``scope``'s pool under its open handles, as a profile delete's sweep closes a store; the next open builds a fresh pool on the same schema."""
        self._supersede_pool(scope)

    def replace_store(self, scope: ProfileScope) -> None:
        """Supersede ``scope``'s pool so a handle opened before no longer serves the store a new open reaches; the rows stay."""
        self._supersede_pool(scope)

    def _supersede_pool(self, scope: ProfileScope) -> None:
        with self._lock:
            pool = self._pools.pop(scope.hermes_home_key, None)
        if pool is not None:
            pool.close()
