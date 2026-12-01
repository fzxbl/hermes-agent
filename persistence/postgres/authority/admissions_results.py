"""The stored settlement results and the discarded-turn closer.

A settlement's result is kept in ``state_meta`` under ``RESULT_PREFIX + admission_id`` (compacted, then encoded so the reply is
stored once); ``resolve_unknown`` and ``settle`` write it in their own transaction. The closer ends a turn that will never
finish with a Hermes-authored boundary row on the conversation's current physical transcript.
"""

from __future__ import annotations

import json
import time
from dataclasses import replace
from typing import Any, Mapping, Optional

import psycopg

from persistence.conversation.messages import NewMessage
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal
from session_rules.results import compact_result
from session_rules.turns import FAILED_TURN_DISPLAY_KIND, PARTIAL_FAILED_TURN_NOTICE

from ..conversation import _message_rows as messages
from ..conversation._common import chain_ids, lock_ids
from ..conversation._retirement import POLICY_PREFIX, RESULT_PREFIX, decoded_result, encoded_result

__all__ = ["close_discarded_turn", "has_result", "load_result", "store_result"]

_UPSERT = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"


def store_result(conn: psycopg.Connection, row: Mapping[str, Any], result: Mapping[str, Any]) -> None:
    """``result`` compacted against the row's user text, encoded and stored; a stored result is replaced."""
    payload = json.loads(row["payload_json"])
    user_message = payload.get("text") if isinstance(payload, dict) else None
    stored = canonical_json(encoded_result(compact_result(result, user_message=user_message)))
    conn.execute(_UPSERT, (RESULT_PREFIX + row["admission_id"], stored))


def load_result(conn: psycopg.Connection, admission_id: str) -> Optional[dict[str, Any]]:
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (RESULT_PREFIX + admission_id,)).fetchone()
    return None if saved is None else decoded_result(saved[0])


def has_result(conn: psycopg.Connection, admission_id: str) -> bool:
    return conn.execute("SELECT 1 FROM state_meta WHERE key = %s", (RESULT_PREFIX + admission_id,)).fetchone() is not None


def _physical_target(conn: psycopg.Connection, session_id: str) -> str:
    """The current transcript of a local owner: its policy receipt's newest segment, else the session itself."""
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (POLICY_PREFIX + session_id,)).fetchone()
    if saved is None:
        return session_id
    receipt = json.loads(saved[0])
    lineage = receipt.get("lineage")
    if receipt.get("session_id") != session_id or not isinstance(lineage, list) or not lineage:
        raise AuthorityRefusal("storage_unavailable")
    return lineage[-1]


def _turn_target(conn: psycopg.Connection, session_id: str) -> str:
    """The compression tip of the local physical target the closer writes to."""
    target = _physical_target(conn, session_id)
    if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (target,)).fetchone() is None:
        raise AuthorityRefusal("not_found")
    return chain_ids(conn, target)[-1]


def close_discarded_turn(conn: psycopg.Connection, row: Mapping[str, Any], notice: Optional[str] = None, *,
                         replace_after: Optional[int] = None, display_metadata: Optional[Mapping[str, Any]] = None) -> bool:
    """Close a discarded turn the way a failed turn is closed, on the caller's transaction; whether a row was written.

    The lost input stays in the transcript for the user to resend, but an open ``user`` tail would be merged into the follower's
    provider request, re-sending the discarded turn as context. A boundary (``display_kind=failed_turn``) ends it, with a hedged
    copy because the turn's side effects are unknown. A tail that is an assistant ``tool_calls`` row without results is open too.
    Idempotent on the durable tail. ``notice`` replaces the hedged copy and is written even on a closed tail. ``replace_after`` (the
    claim's transcript mark): a failed-turn boundary newer than it is this turn's own, so ``notice`` replaces its copy instead of
    stacking a second boundary. ``display_metadata`` rides the boundary so a reopened chat redraws the error card.
    """
    target = _turn_target(conn, row["target_session_id"])
    lock_ids(conn, [target])
    tail = conn.execute("SELECT role, tool_calls, id, display_kind FROM messages WHERE session_id = %s AND active = 1 "
                        "AND role NOT IN ('session_meta', 'system') ORDER BY id DESC LIMIT 1", (target,)).fetchone()
    if (notice is not None and type(replace_after) is int and tail is not None and tail[0] == "assistant"
            and tail[3] == FAILED_TURN_DISPLAY_KIND and tail[2] > replace_after):
        stored = messages.load_row(conn, target, tail[2])
        stored.message = replace(stored.message, content=notice, display_metadata=dict(display_metadata) if display_metadata else None)
        messages.write_row(conn, stored)
        messages.bump_revision(conn, target)
        messages.sync_display(conn, target)
        return True
    if notice is None and (tail is None or not (tail[0] == "user" or (tail[0] == "assistant" and tail[1] not in (None, "", "[]")))):
        return False
    boundary = NewMessage(role="assistant", content=notice or PARTIAL_FAILED_TURN_NOTICE, timestamp=time.time(),
                          display_kind=FAILED_TURN_DISPLAY_KIND, display_metadata=dict(display_metadata) if display_metadata else None)
    messages.insert_rows(conn, target, [boundary])
    return True
