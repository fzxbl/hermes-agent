"""The routing index of the Postgres ``RoutingRepository``: ``gateway_routing`` rows, route retirement and route fences.

The store keeps the entry text as given and reads only ``$.session_id`` from it. A save checks retirement under the advisory
lock of the entry's session, the lock a delete holds while it retires that session and drops its routes, so a route to a
retired session cannot land after the delete. The writes themselves are single statements (``INSERT ... ON CONFLICT``).
"""

from __future__ import annotations

import json
import time
from collections.abc import Iterable, Mapping
from typing import Any, Optional

import psycopg

from persistence import JsonValue, PermanentStoreError
from persistence.authority.vocabulary import RETRY_HORIZON_S
from persistence.gateway.routing import route_namespace

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import lock_ids
from ..conversation._retirement import RETIRED_PREFIX, _mark_retired

__all__ = ["Index", "entry_session_id", "parse_entry"]

ROUTE_FENCE_PREFIX = "gateway.retired_route.v1."

_UPSERT = (
    "INSERT INTO gateway_routing (scope, session_key, entry_json, updated_at) VALUES (%s, %s, %s, %s) "
    "ON CONFLICT (scope, session_key) DO UPDATE SET entry_json = EXCLUDED.entry_json, updated_at = EXCLUDED.updated_at")


def route_fence_key(namespace: str, session_id: str) -> str:
    return f"{ROUTE_FENCE_PREFIX}{namespace}:{session_id}"


def parse_entry(text: Any) -> Any:
    """The parsed entry text; text that is not JSON is a permanent refusal, as the save reads the entry's ``session_id``."""
    try:
        return json.loads(text)
    except (ValueError, TypeError, RecursionError) as exc:
        raise PermanentStoreError(f"malformed JSON: {exc}") from exc


def entry_session_id(entry: Any) -> Optional[str]:
    """The ``session_id`` of a parsed entry; ``None`` for an entry that is not an object or names none."""
    value = entry.get("session_id") if isinstance(entry, dict) else None
    return str(value) if isinstance(value, (str, int, float)) and not isinstance(value, bool) else None


def _loads(raw: Any) -> Any:
    try:
        return json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return None


def _scoped_to_owner(marker: Any) -> bool:
    """Whether a retirement marker is this store's own (``own`` set); a marker that is not JSON is unscoped."""
    value = _loads(marker)
    return isinstance(value, dict) and value.get("own") is not None


def _aged_sweep_fence(fence: Any, now: float) -> bool:
    value = _loads(fence)
    if not isinstance(value, dict) or not value.get("expires"):
        return False
    retired_at = value.get("retired_at")
    return isinstance(retired_at, (int, float)) and retired_at < now - RETRY_HORIZON_S


def retired_flags(conn: psycopg.Connection, routes: list[tuple[str, Any]], now: float) -> list[bool]:
    """Whether a routing save must skip each ``(session_key, parsed entry)``, judged against the profile the route belongs to:
    this store's own marker for a launch (``main``) route, that profile's fence for a secondary's. A launch-keyed route to an
    id this store holds no session of can only name another profile's session, so a secondary's fence covers it too. A sweep's
    fence stops fencing at the horizon by itself; a delete's never does. An unscoped marker (no ``own``) fences every route."""
    named = [(route_namespace(key), entry_session_id(entry)) for key, entry in routes]
    sids = sorted({sid for _, sid in named if sid is not None})
    if not sids:
        return [False] * len(routes)
    keys = [RETIRED_PREFIX + sid for sid in sids] + [route_fence_key(ns, sid) for ns, sid in named if sid is not None]
    stored = dict(conn.execute("SELECT key, value FROM state_meta WHERE key = ANY(%s)", (keys,)).fetchall())
    held = {row[0] for row in conn.execute("SELECT id FROM sessions WHERE id = ANY(%s)", (sids,)).fetchall()}
    flags = []
    for namespace, sid in named:
        if sid is None:
            flags.append(False)
            continue
        own = stored.get(RETIRED_PREFIX + sid)
        fence = stored.get(route_fence_key(namespace, sid))
        marked = own is not None and (namespace == "main" or not _scoped_to_owner(own))
        fenced = fence is not None and not _aged_sweep_fence(fence, now) and (namespace != "main" or sid not in held)
        flags.append(marked or fenced)
    return flags


def _reclaim_expired(conn: psycopg.Connection, cutoff: float) -> None:
    """Drop the sweep (``expires``) fences retired before ``cutoff``."""
    for key, value in conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s)", (ROUTE_FENCE_PREFIX,)).fetchall():
        marker = _loads(value)
        retired_at = marker.get("retired_at") if isinstance(marker, dict) else None
        if isinstance(marker, dict) and marker.get("expires") and isinstance(retired_at, (int, float)) and retired_at < cutoff:
            conn.execute("DELETE FROM state_meta WHERE key = %s", (key,))


class Index:
    """The routing index of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def upsert_routing_entry(self, session_key: str, entry_json: str, *, routing_scope: str = "") -> None:
        if not session_key or not entry_json:
            return
        entry = parse_entry(entry_json)
        sid = entry_session_id(entry)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [sid] if sid else [])
            if retired_flags(conn, [(session_key, entry)], time.time())[0]:
                return
            conn.execute(_UPSERT, (routing_scope, session_key, entry_json, time.time()))

    def replace_routing_entries(self, entries: Mapping[str, str], *, routing_scope: str = "") -> set[str]:
        pairs = [(key, text, parse_entry(text)) for key, text in entries.items() if key and text]
        sids = {sid for _, _, entry in pairs if (sid := entry_session_id(entry)) is not None}
        now = time.time()
        with translated(), self._store.connection() as conn:
            lock_ids(conn, sids)
            conn.execute("DELETE FROM gateway_routing WHERE scope = %s", (routing_scope,))
            flags = retired_flags(conn, [(key, entry) for key, _, entry in pairs], now)
            skipped = {key for (key, _, _), retired in zip(pairs, flags) if retired}
            for (key, text, _), retired in zip(pairs, flags):
                if not retired:
                    conn.execute(_UPSERT, (routing_scope, key, text, now))
        return skipped

    def fence_retired_routes(self, session_ids: Iterable[str], *, namespace: str, expiring: Iterable[str] = ()) -> None:
        ids = sorted({str(sid) for sid in session_ids if sid})
        if not ids:
            return
        sweeping = set(expiring)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, ids)
            _reclaim_expired(conn, time.time() - RETRY_HORIZON_S)
            fenced: dict[str, set[str]] = {}
            for sid in ids:
                names = {namespace}
                if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (sid,)).fetchone() is None:
                    names.add("main")
                for name in names:
                    _mark_retired(conn, route_fence_key(name, sid), expires=sid in sweeping, own=False)
                fenced[sid] = names
            for scope, key, text in conn.execute("SELECT scope, session_key, entry_json FROM gateway_routing").fetchall():
                if route_namespace(key) in fenced.get(entry_session_id(_loads(text)) or "", ()):
                    conn.execute("DELETE FROM gateway_routing WHERE scope = %s AND session_key = %s", (scope, key))

    def route_retired(self, session_key: str, entry_json: str) -> bool:
        entry = parse_entry(entry_json)
        with translated(), self._store.connection() as conn:
            return retired_flags(conn, [(session_key, entry)], time.time())[0]

    def load_routing_entries(self, *, routing_scope: str = "") -> dict[str, str]:
        with translated(), self._store.connection() as conn:
            rows = conn.execute("SELECT session_key, entry_json FROM gateway_routing WHERE scope = %s", (routing_scope,)).fetchall()
        return dict(rows)

    def routing_entry_for_session(self, session_id: str) -> Mapping[str, JsonValue] | None:
        with translated(), self._store.connection() as conn:
            rows = conn.execute("SELECT entry_json FROM gateway_routing").fetchall()
        for (text,) in rows:
            entry = _loads(text)
            if isinstance(entry, dict) and entry.get("session_id") == session_id:
                return entry
        return None

    def sweep_routing_entries_for_sessions(self, session_ids: Iterable[str]) -> int:
        with translated(), self._store.connection() as conn:
            return delete_routes_for_sessions(conn, {str(sid) for sid in session_ids})


def routes_for_sessions(conn: psycopg.Connection, session_ids: set[str]) -> list[tuple[str, str, str]]:
    """``(scope, session_key, session_id)`` of the routing rows naming any of ``session_ids``; the target id lives only inside
    ``entry_json``, so matching is in Python."""
    if not session_ids:
        return []
    found = []
    for scope, key, text in conn.execute("SELECT scope, session_key, entry_json FROM gateway_routing").fetchall():
        entry = _loads(text)
        target = entry.get("session_id") if isinstance(entry, dict) else None
        if isinstance(target, str) and target in session_ids:
            found.append((scope, key, target))
    return found


def delete_routes_for_sessions(conn: psycopg.Connection, session_ids: set[str]) -> int:
    doomed = routes_for_sessions(conn, session_ids)
    for scope, key, _ in doomed:
        conn.execute("DELETE FROM gateway_routing WHERE scope = %s AND session_key = %s", (scope, key))
    return len(doomed)
