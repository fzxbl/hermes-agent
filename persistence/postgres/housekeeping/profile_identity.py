"""``ProfileIdentityRepository`` on Postgres: the profile rekey and purge of the bound schema, each one transaction.

A facet whose table or column the schema lacks (the lazily created telegram topic tables, the delivery ledger and
its ``adapter_profile`` column) is skipped and counted ``None``. The rekey also moves the API binding and local
policy receipts held in ``state_meta``.
"""

from __future__ import annotations

import json
import time
from typing import Any, Optional

from persistence.housekeeping.profile_identity import (
    ProfileIdentityCollision, ProfilePurgeCounts, ProfileRekeyCounts, profile_namespace,
)

from .._backend import PostgresStore, register_repository
from .._errors import translated

__all__ = ["PostgresProfileIdentityRepository"]

# Mirrors the key prefixes the receipts are stored under (persistence/sqlite/conversation/_store/local.py).
_API_BINDING_PREFIX = "gateway.api.binding.v1."
_POLICY_PREFIX = "gateway.local_policy.v1:"
_OPTIONAL_TABLES = ("telegram_dm_topic_mode", "telegram_dm_topic_bindings", "delivery_obligations")


def _optional_columns(conn: Any) -> dict[str, set[str]]:
    """Column sets of the lazily created tables that exist in the profile schema (``{}`` when none do)."""
    rows = conn.execute(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = ANY(%s)", (list(_OPTIONAL_TABLES),)).fetchall()
    columns: dict[str, set[str]] = {}
    for table, column in rows:
        columns.setdefault(table, set()).add(column)
    return columns


def _moved_key(key: object, old_ns: str, new_ns: str) -> Optional[str]:
    return new_ns + key[len(old_ns):] if isinstance(key, str) and key.startswith(old_ns) else None


def _rekey_entry(entry: dict, old: str, new: str) -> bool:
    """Move one serialized session entry from profile ``old`` to ``new``; True when its key or origin changed."""
    changed = False
    if (moved := _moved_key(entry.get("session_key"), profile_namespace(old), profile_namespace(new))) is not None:
        entry["session_key"], changed = moved, True
    origin = entry.get("origin")
    if isinstance(origin, dict) and origin.get("profile") == old:
        origin["profile"], changed = new, True
    return changed


def _loads_object(raw: Any) -> Optional[dict]:
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _rekey_receipts(conn: Any, prefix: str, old: str, new: str) -> int:
    """Rewrite the receipts under ``prefix``: the top-level ``route`` and the ``entry``. ``profile_id`` stays."""
    rewritten = 0
    for key, raw in conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s)", (prefix,)).fetchall():
        if (payload := _loads_object(raw)) is None:
            continue
        changed = False
        if (route := _moved_key(payload.get("route"), profile_namespace(old), profile_namespace(new))) is not None:
            payload["route"], changed = route, True
        entry = payload.get("entry")
        if isinstance(entry, dict) and _rekey_entry(entry, old, new):
            changed = True
        if changed:
            conn.execute("UPDATE state_meta SET value = %s WHERE key = %s", (json.dumps(payload, ensure_ascii=False), key))
            rewritten += 1
    return rewritten


def _check_collisions(conn: Any, old: str, new: str, columns: dict[str, set[str]]) -> None:
    old_ns, new_ns = profile_namespace(old), profile_namespace(new)
    clash = conn.execute(
        "SELECT o.scope, %s || substr(o.session_key, %s) FROM gateway_routing o JOIN gateway_routing t "
        "ON t.scope = o.scope AND t.session_key = %s || substr(o.session_key, %s) "
        "WHERE left(o.session_key, %s) = %s LIMIT 1",
        (new_ns, len(old_ns) + 1, new_ns, len(old_ns) + 1, len(old_ns), old_ns)).fetchone()
    if clash is not None:
        raise ProfileIdentityCollision(new, f"profile routing collision in scope {clash[0]!r}: {clash[1]!r}")
    for table, keys in (("telegram_dm_topic_mode", ("chat_id",)), ("telegram_dm_topic_bindings", ("chat_id", "thread_id"))):
        if "profile_name" not in columns.get(table, set()):
            continue
        equal = " AND ".join(f"t.{key} = o.{key}" for key in keys)
        if conn.execute(f"SELECT 1 FROM {table} o JOIN {table} t ON t.profile_name = %s AND {equal} "
                        "WHERE o.profile_name = %s LIMIT 1", (new, old)).fetchone() is not None:
            raise ProfileIdentityCollision(new, f"profile identity collision in {table}")


def _rekey_sessions(conn: Any, old: str, new: str) -> dict[str, int]:
    old_ns, new_ns = profile_namespace(old), profile_namespace(new)
    counts = {
        "sessions_profile_name": conn.execute(
            "UPDATE sessions SET profile_name = %s WHERE profile_name = %s", (new, old)).rowcount,
        "gateway_heartbeats_profile": conn.execute(
            "UPDATE gateway_heartbeats SET profile = %s WHERE profile = %s", (new, old)).rowcount,
        "sessions_session_key": conn.execute(
            "UPDATE sessions SET session_key = %s || substr(session_key, %s) WHERE left(session_key, %s) = %s",
            (new_ns, len(old_ns) + 1, len(old_ns), old_ns)).rowcount,
    }
    origins = 0
    for session_id, raw in conn.execute("SELECT id, origin_json FROM sessions WHERE origin_json IS NOT NULL").fetchall():
        payload = _loads_object(raw)
        if payload is not None and payload.get("profile") == old:
            payload["profile"] = new
            conn.execute("UPDATE sessions SET origin_json = %s WHERE id = %s",
                         (json.dumps(payload, ensure_ascii=False), session_id))
            origins += 1
    counts["sessions_origin_json"] = origins
    return counts


def _rekey_optional(conn: Any, old: str, new: str, columns: dict[str, set[str]]) -> dict[str, int]:
    old_ns, new_ns = profile_namespace(old), profile_namespace(new)
    key_args = (new_ns, len(old_ns) + 1, len(old_ns), old_ns)
    key_sql = "SET session_key = %s || substr(session_key, %s) WHERE left(session_key, %s) = %s"
    counts: dict[str, int] = {}
    if "delivery_obligations" in columns:
        if "adapter_profile" in columns["delivery_obligations"]:
            counts["delivery_obligations_adapter_profile"] = conn.execute(
                "UPDATE delivery_obligations SET adapter_profile = %s WHERE adapter_profile = %s", (new, old)).rowcount
        counts["delivery_obligations_session_key"] = conn.execute(
            f"UPDATE delivery_obligations {key_sql}", key_args).rowcount
    for table in ("telegram_dm_topic_mode", "telegram_dm_topic_bindings"):
        if "profile_name" in columns.get(table, set()):
            counts[f"{table}_profile_name"] = conn.execute(
                f"UPDATE {table} SET profile_name = %s WHERE profile_name = %s", (new, old)).rowcount
    if "session_key" in columns.get("telegram_dm_topic_bindings", set()):
        counts["telegram_dm_topic_bindings_session_key"] = conn.execute(
            f"UPDATE telegram_dm_topic_bindings {key_sql}", key_args).rowcount
    return counts


def _rekey_routing(conn: Any, old: str, new: str) -> int:
    old_ns, new_ns = profile_namespace(old), profile_namespace(new)
    rows = conn.execute("SELECT scope, session_key, entry_json FROM gateway_routing WHERE left(session_key, %s) = %s",
                        (len(old_ns), old_ns)).fetchall()
    for scope, session_key, entry_json in rows:
        payload = _loads_object(entry_json) if entry_json else None
        if payload is not None:
            _rekey_entry(payload, old, new)
            entry_json = json.dumps(payload, ensure_ascii=False)
        conn.execute("UPDATE gateway_routing SET session_key = %s, entry_json = %s WHERE scope = %s AND session_key = %s",
                     (new_ns + session_key[len(old_ns):], entry_json, scope, session_key))
    return len(rows)


def _purge_optional(conn: Any, name: str, columns: dict[str, set[str]]) -> dict[str, int]:
    ns = profile_namespace(name)
    counts: dict[str, int] = {}
    if "delivery_obligations" in columns:
        # Terminalize, never delete: only non-terminal rows change; delivered history stays as it was.
        by_profile = "adapter_profile = %s OR " if "adapter_profile" in columns["delivery_obligations"] else ""
        params = (time.time(), name, len(ns), ns) if by_profile else (time.time(), len(ns), ns)
        counts["delivery_obligations"] = conn.execute(
            f"UPDATE delivery_obligations SET state = 'abandoned', updated_at = %s WHERE ({by_profile}left(session_key, %s) = %s) "
            "AND state NOT IN ('delivered', 'abandoned')", params).rowcount
    if "profile_name" in columns.get("telegram_dm_topic_mode", set()):
        counts["telegram_dm_topic_mode"] = conn.execute(
            "DELETE FROM telegram_dm_topic_mode WHERE profile_name = %s", (name,)).rowcount
    bindings = columns.get("telegram_dm_topic_bindings", set())
    if "session_key" in bindings:
        by_profile = "profile_name = %s OR " if "profile_name" in bindings else ""
        params = (name, len(ns), ns) if by_profile else (len(ns), ns)
        counts["telegram_dm_topic_bindings"] = conn.execute(
            f"DELETE FROM telegram_dm_topic_bindings WHERE {by_profile}left(session_key, %s) = %s", params).rowcount
    return counts


class PostgresProfileIdentityRepository:
    """Profile identity rewrite and purge inside the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def rekey_profile(self, old_name: str, new_name: str) -> ProfileRekeyCounts:
        old, new = (old_name or "").strip(), (new_name or "").strip()
        if not old or not new or old == new:
            return ProfileRekeyCounts()
        with translated(), self._store.connection() as conn, conn.transaction():
            columns = _optional_columns(conn)
            _check_collisions(conn, old, new, columns)
            counts = _rekey_sessions(conn, old, new)
            counts.update(_rekey_optional(conn, old, new, columns))
            counts["gateway_routing"] = _rekey_routing(conn, old, new)
            counts["api_binding_receipts"] = _rekey_receipts(conn, _API_BINDING_PREFIX, old, new)
            counts["local_policy_receipts"] = _rekey_receipts(conn, _POLICY_PREFIX, old, new)
        return ProfileRekeyCounts(**counts)

    def purge_profile(self, profile: str) -> ProfilePurgeCounts:
        name = (profile or "").strip()
        if not name:
            return ProfilePurgeCounts()
        ns = profile_namespace(name)
        with translated(), self._store.connection() as conn, conn.transaction():
            columns = _optional_columns(conn)
            counts = {
                "gateway_routing": conn.execute(
                    "DELETE FROM gateway_routing WHERE left(session_key, %s) = %s", (len(ns), ns)).rowcount,
                "gateway_heartbeats": conn.execute("DELETE FROM gateway_heartbeats WHERE profile = %s", (name,)).rowcount,
            }
            counts.update(_purge_optional(conn, name, columns))
        return ProfilePurgeCounts(**counts)


register_repository("profile_identity", PostgresProfileIdentityRepository)
