"""The mutation commands that publish a new physical target or route inside the receipt write: compress commits a prepared summary
(in place, or as a rotation), branch an independent local route with its copied transcript and frozen policy, reset a fresh target
for a local conversation.

Each runs the same fences the sqlite blueprint runs (the local receipt and its lineage, the idle and advanceable guards, the prepared
snapshot) on the transaction's connection, then writes its rows, advances the local receipt and routing entry where the target moves,
and bumps the execution generation.
"""

from __future__ import annotations

import time
import uuid
from typing import Any, Mapping, Optional

import psycopg

from persistence import RowVisibility
from persistence.authority.bindings import local_session_id
from persistence.authority.runtime import PreparedMutation
from persistence.conversation.lineage import CompressionChild
from persistence.conversation.messages import NewMessage
from persistence.conversation.sessions import TitleSource
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal
from persistence.core.identity import SessionId
from session_rules.route_entries import Platform, SessionEntry, SessionSource, _now, build_session_key

from .._backend import PostgresStore
from ..conversation import _message_rows as message_rows
from ..conversation._common import lock_ids, one
from ..conversation._retirement import POLICY_PREFIX
from ..conversation.lineage_publish import publish_on
from ..conversation.messages_compact import compact_on
from ..conversation.sessions import _Lifecycle
from ..conversation.sessions_titles_config import TitlesConfig, next_title_on
from . import runtime_guards as guards
from . import runtime_local as local
from .bindings_lineage import advance_local_target, claim_route
from .bindings_resets import local_child, title_follows_head
from .runtime_picks import picks_on

__all__ = ["branch", "compress", "reset"]

Handled = tuple[set[str], dict[str, Any]]


def _receipt_target(conn: psycopg.Connection, session_id: str) -> tuple[dict[str, Any], str]:
    saved = local.receipt(conn, session_id)
    if saved is None:
        raise AuthorityRefusal("runtime_coordination_required")
    return saved, local.validate_lineage(conn, saved)


def _bump_generation(conn: psycopg.Connection, session_id: str) -> int:
    return int(conn.execute("UPDATE sessions SET runtime_generation = runtime_generation + 1 WHERE id = %s RETURNING runtime_generation",
                            (session_id,)).fetchone()[0])


def _profile_from_session_key(session_key: Optional[str]) -> Optional[str]:
    """Profile namespace encoded in an ``agent:<ns>:...`` gateway session key, else None: ``"default"`` for ``main``, ``"main"`` for the
    marked ``main~``, else the slot is the profile id."""
    parts = str(session_key or "").split(":")
    if len(parts) < 2 or parts[0] != "agent":
        return None
    namespace = parts[1] or "main"
    if namespace == "main":
        return "default"
    return "main" if namespace == "main~" else namespace


def compress(store: PostgresStore, conn: psycopg.Connection, session_id: str, prepared: Optional[PreparedMutation]) -> Handled:
    snapshot = guards.validate_prepared(conn, session_id, prepared)
    policy, target, values = snapshot.receipt["policy"], snapshot.target, prepared.values
    handoff = [NewMessage.from_live(message) for message in values["messages"]]
    if values["in_place"]:
        child, affected = target, {session_id, target}
        compact_on(conn, SessionId(target), handoff)
    else:
        child, affected = uuid.uuid4().hex, set()  # a rotation's publication already advances the logical revision
        publish_on(conn, store, SessionId(target), CompressionChild(session_id=SessionId(child), source=policy["source"], model=policy["model"],
                                                                    model_config={"_compressed_from": target}, cwd=policy["cwd"]),
                   handoff, require_compression_lease=False)
        advance_local_target(conn, target, child)
        # The conversation's name moves to the live segment, as an automatic rotation's does.
        title_follows_head(conn, target, child)
    generation = _bump_generation(conn, session_id)
    return affected, {"target_session_id": child, "previous_target_session_id": target, "execution_generation": generation,
                      "message_count": len(handoff), "summary": values.get("summary")}


def reset(store: PostgresStore, conn: psycopg.Connection, session_id: str) -> Handled:
    saved, target = _receipt_target(conn, session_id)
    guards.require_target_advanceable(conn, list(dict.fromkeys([session_id, target])))
    parent = one(conn, "SELECT * FROM sessions WHERE id = %s", (target,))
    previous, now, child_id = SessionEntry.from_dict(saved["entry"]), _now(), uuid.uuid4().hex
    entry = SessionEntry(previous.session_key, child_id, now, now, origin=previous.origin, platform=previous.platform, chat_type=previous.chat_type,
                         display_name=previous.display_name, is_fresh_reset=True)
    lock_ids(conn, [child_id])
    local_child(store, conn, parent, child_id, saved["policy"], {"_reset_from": target})
    _Lifecycle._stamp_end(conn, "UPDATE sessions SET ended_at = %s, end_reason = 'session_reset' WHERE id = %s", (time.time(), target), target,
                          "session_reset")
    advance_local_target(conn, target, child_id, entry=entry.to_dict())
    generation = _bump_generation(conn, session_id)
    # advance_local_target already advances the logical owner's revision.
    return set(), {"target_session_id": child_id, "previous_target_session_id": target, "execution_generation": generation}


def _branch_boundary(conn: psycopg.Connection, target: str, through: Optional[int]) -> int:
    """Highest row id the branch copies. ``through`` must name an active row of the physical target; rows appended later have larger ids and
    stay out, and the tool results that directly follow an assistant boundary answer its calls, so they belong to it."""
    if through is None:
        return int(conn.execute("SELECT COALESCE(MAX(id), 0) FROM messages WHERE session_id = %s AND active = 1", (target,)).fetchone()[0])
    row = message_rows.load_row(conn, target, through)
    if row is None or row.visibility is not RowVisibility.ACTIVE:
        raise AuthorityRefusal("invalid_params")
    if row.message.role == "assistant":
        for later_id, role in conn.execute("SELECT id, role FROM messages WHERE session_id = %s AND active = 1 AND id > %s ORDER BY id", (target, through)):
            if role != "tool":
                break
            through = later_id
    return int(through)


def _child_policy(policy: Mapping[str, Any], child: str, prepared: Optional[PreparedMutation], session_id: str) -> dict[str, Any]:
    """The parent's frozen policy, except editor MCP servers: the gateway prepared the child's own selection under the child's own scope.
    Copying the parent's would share its scope, borrowed credentials and live connections. A branch starts at Default (``ask``)."""
    if "edit_approval_policy" in policy:
        policy = {**policy, "edit_approval_policy": "ask"}
    if prepared is None:
        if policy.get("editor_mcp_json"):
            raise AuthorityRefusal("runtime_coordination_required")
        return dict(policy)
    # Prepared against the parent's selection and the child id this commit derives; anything else moved.
    if child != prepared.values["child"] or policy.get("editor_mcp_json") != prepared.values["parent_editor_mcp_json"]:
        raise guards.revision_conflict(session_id)
    return {**policy, "editor_mcp_json": prepared.values["editor_mcp_json"], "toolsets": prepared.values["toolsets"],
            "config_secret_ref": prepared.values["config_secret_ref"]}


def branch(store: PostgresStore, conn: psycopg.Connection, session_id: str, payload: Mapping[str, Any], prepared: Optional[PreparedMutation]) -> Handled:
    saved, target = _receipt_target(conn, session_id)
    guards.require_idle(conn, list(dict.fromkeys([session_id, target])))
    request_id = prepared.values["request_id"] if prepared else "branch:" + uuid.uuid4().hex
    child = str(local_session_id(saved["profile_id"], saved["principal_id"], request_id))
    policy = _child_policy(saved["policy"], child, prepared, session_id)
    through = payload.get("through_message_id")
    boundary = _branch_boundary(conn, target, through)
    lock_ids(conn, [child])
    # The child keeps the parent's owning profile: a served secondary's origin names it, and restore compares the stored origin exactly.
    source = SessionSource(Platform.LOCAL, child, user_id=saved["principal_id"], chat_type="dm", profile=saved["entry"]["origin"].get("profile"))
    route = build_session_key(source, profile=_profile_from_session_key(saved["route"]))
    now = _now()
    entry = SessionEntry(route, child, now, now, origin=source, platform=Platform.LOCAL)
    parent = one(conn, "SELECT * FROM sessions WHERE id = %s", (target,))
    local_child(store, conn, parent, child, policy, {"_branched_from": target})
    conn.execute("UPDATE sessions SET session_key = %s, chat_id = %s, origin_json = %s, system_prompt_hash = %s WHERE id = %s",
                 (route, child, canonical_json(source.to_dict()), parent["system_prompt_hash"], child))
    copied = [row for _sid, row in message_rows.load(conn, [target], " AND active = 1 AND id <= %s", (boundary,))]
    message_rows.clone_rows(conn, child, copied)
    titles = TitlesConfig(store)
    if payload.get("title"):
        titles.write_title_in(conn, child, payload["title"], TitleSource.USER.value)
    else:
        # Untitled branch: the next name in the parent's lineage ("my session" -> "my session #2"), so the child is its own titled sidebar row.
        titles.write_title_in(conn, child, next_title_on(conn, parent["title"] or "branch"), TitleSource.DERIVED.value)
    receipt = dict(profile_id=saved["profile_id"], principal_id=saved["principal_id"], request_id=request_id, session_id=child, route=route,
                   entry=entry.to_dict(), policy=policy)
    # The copied policy holds the parent's picks; the child's refresh must keep them as picks, not defaults.
    receipt["picks"] = sorted(picks_on(conn, session_id))
    claim_route(conn, route, entry.to_dict())
    conn.execute("INSERT INTO state_meta (key, value) VALUES (%s, %s)", (POLICY_PREFIX + child, canonical_json(receipt)))
    return {session_id}, {"branched_session_id": child, "copied_messages": len(copied)}
