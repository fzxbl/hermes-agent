"""The lineage writes of the bindings repository: compression adoption, the local ``/new`` reset and the boot hand-off of moved
receipts. Each verb is one transaction under the epoch fence and the locks of the sessions it moves."""

from __future__ import annotations

import json
import time
from typing import Any, Mapping

import psycopg

from persistence.authority.bindings import SessionBinding
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal
from persistence.core.identity import JsonValue, SessionId
from session_rules.surfaces import created_surface

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import lock_ids, one, own_profile
from ..conversation.sessions import _Lifecycle
from ..conversation.sessions_titles_config import _rank
from . import admissions_rows as rows
from . import runtime_guards as guards
from . import runtime_local as local
from .bindings_lineage import (
    RECEIPT_PREFIX, adoptable_compression, advance_local_target, binding_of, commit_local_target, meta, receipt_of, stored_receipt,
    with_adopted_compression,
)

__all__ = ["Resets", "hand_off_conversations", "local_child", "moved_receipts", "title_follows_head"]

_LANE = ("session_key", "source", "user_id", "chat_id", "chat_type", "thread_id", "display_name", "origin_json", "transport_profile")
_INHERITED = ("git_branch", "git_repo_root", "user_id", "session_key", "chat_id", "chat_type", "thread_id", "display_name", "origin_json",
              "tool_names")
_INSERT_CHILD = (
    "INSERT INTO sessions (id, source, created_source, model, parent_session_id, model_config, cwd, profile_name, started_at, "
    + ", ".join(_INHERITED) + ") VALUES (" + ", ".join(["%s"] * (9 + len(_INHERITED))) + ")")


def moved_receipts(conn: psycopg.Connection) -> dict[str, tuple[str, str]]:
    """Owner -> (current target, its source) for receipts whose target row now carries another route."""
    moved: dict[str, tuple[str, str]] = {}
    for key, raw in conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s)", (RECEIPT_PREFIX,)).fetchall():
        try:
            receipt = json.loads(raw)
            target = receipt["entry"]["session_id"]
            route = receipt.get("route")
        except (TypeError, ValueError, KeyError, AttributeError):
            continue
        row = conn.execute("SELECT id, source, session_key FROM sessions WHERE id = %s", (target,)).fetchone()
        if row is not None and row[2] is not None and row[2] != route:
            moved[key[len(RECEIPT_PREFIX):]] = (row[0], row[1])
    return moved


def _segment_root(conn: psycopg.Connection, segments: list[str], target: str) -> str:
    """The first row of ``target``'s ``/new`` segment: back through the compressions behind it."""
    if target not in segments:
        return target
    index = segments.index(target)
    while index > 0:
        row = conn.execute("SELECT end_reason FROM sessions WHERE id = %s", (segments[index - 1],)).fetchone()
        if row is None or row[0] != "compression":
            break
        index -= 1
    return segments[index]


def title_follows_head(conn: psycopg.Connection, owner: str, head: str) -> None:
    """The conversation's name moves to its head over a title of lower provenance there."""
    row = conn.execute("SELECT title, title_source, hidden FROM sessions WHERE id = %s", (owner,)).fetchone()
    if head == owner or row is None or not row[0]:
        return
    kept = conn.execute("SELECT title, title_source FROM sessions WHERE id = %s", (head,)).fetchone()
    if kept is None or (kept[0] and _rank(kept[1]) >= _rank(row[1])):
        return
    conn.execute("UPDATE sessions SET title = NULL WHERE id IN (%s, %s)", (owner, head))
    conn.execute("UPDATE sessions SET title = %s, title_source = %s, hidden = %s WHERE id = %s", (*row, head))


def hand_off_conversations(conn: psycopg.Connection, moved: Mapping[str, tuple[str, str]]) -> dict[str, tuple[str, str]]:
    """Retire each moved receipt and give its conversation's other segments the lane identity of its current target, the title
    following the head; a receipt with a malformed lineage stays."""
    handed: dict[str, tuple[str, str]] = {}
    columns = ", ".join(_LANE)
    for owner, (target, source) in moved.items():
        try:
            lineage = json.loads(meta(conn, RECEIPT_PREFIX + owner) or "null").get("lineage", [owner])
        except (TypeError, ValueError, AttributeError):
            lineage = [owner]
        if not isinstance(lineage, list) or not all(isinstance(sid, str) for sid in lineage):
            continue
        segments = list(dict.fromkeys([owner, *lineage]))
        conn.execute(f"UPDATE sessions SET ({columns}) = (SELECT {columns} FROM sessions WHERE id = %s) WHERE id = ANY(%s) AND id <> %s",
                     (target, segments, target))
        title_follows_head(conn, owner, _segment_root(conn, segments, target))
        handed[owner] = (target, source)
    for owner in handed:
        conn.execute("DELETE FROM state_meta WHERE key IN (%s, %s)", (RECEIPT_PREFIX + owner, local.LEGACY_PREFIX + owner))
    return handed


def local_child(store: PostgresStore, conn: psycopg.Connection, parent: Mapping[str, Any], child_id: str, policy: Mapping[str, Any],
                config: Mapping[str, Any]) -> None:
    """Insert a local child of ``parent`` (a reset or a branch): routing, owner and display columns copied from the parent, no pin
    or archive state, ``config`` as its model config."""
    created = created_surface(parent["created_source"]) or created_surface(policy["source"])
    conn.execute(_INSERT_CHILD, (child_id, policy["source"], created, policy["model"], parent["id"],
                                 json.dumps(dict(config)), policy["cwd"] or parent["cwd"],
                                 parent["profile_name"] or own_profile(store.scope), time.time(), *(parent[name] for name in _INHERITED)))


class Resets:
    """``adopt_untracked_compression``, ``reset_target`` and ``release_handed_off_receipts`` of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def adopt_untracked_compression(self, *, epoch: int, session_id: SessionId, expected: SessionBinding) -> None:
        sid = str(session_id)
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            lock_ids(conn, [sid])
            saved = stored_receipt(conn, sid)
            if binding_of(saved) != expected:
                return
            receipt = receipt_of(expected)
            adoptable = adoptable_compression(conn, receipt)
            if adoptable is None:
                return
            children, routed = adoptable
            receipt = with_adopted_compression(receipt, children)
            local.validate_lineage(conn, receipt)
            commit_local_target(conn, receipt, dict(routed, session_id=children[-1]))

    def reset_target(self, *, epoch: int, parent_session_id: SessionId, entry: Mapping[str, JsonValue]) -> None:
        parent_id, child_id = str(parent_session_id), str(entry["session_id"])
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            lock_ids(conn, [parent_id, child_id])
            parent = one(conn, "SELECT * FROM sessions WHERE id = %s", (parent_id,))
            if parent is None or parent["end_reason"] == "compression":
                raise AuthorityRefusal("admission_conflict")
            lock_ids(conn, [parent["chat_id"] or parent_id])
            receipt = stored_receipt(conn, parent["chat_id"] or "")
            logical_id = receipt["session_id"]
            if local.validate_lineage(conn, receipt) != parent_id:
                raise AuthorityRefusal("admission_conflict")
            guards.require_not_executing(conn, list(dict.fromkeys([logical_id, parent_id])))
            local_child(self._store, conn, parent, child_id, receipt["policy"], {"_reset_from": parent_id})
            _Lifecycle._stamp_end(conn, "UPDATE sessions SET ended_at = %s, end_reason = 'session_reset' WHERE id = %s",
                                  (time.time(), parent_id), parent_id, "session_reset")
            advance_local_target(conn, parent_id, child_id, entry=json.loads(canonical_json(dict(entry))))
            conn.execute("UPDATE sessions SET runtime_generation = runtime_generation + 1 WHERE id = %s", (logical_id,))

    def release_handed_off_receipts(self, *, epoch: int, lanes: frozenset[str]) -> dict[str, tuple[str, str]]:
        with translated(), self._store.connection() as conn:
            rows.epoch_fence(conn, epoch)
            return hand_off_conversations(conn, {owner: pair for owner, pair in moved_receipts(conn).items() if pair[1] in lanes})
