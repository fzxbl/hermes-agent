"""The deletion fence: the retired-id marker, the terminal receipts, the routes and the spillover candidates every delete
path publishes in its own transaction.

A deleted id is never creatable again, so each delete writes a ``RETIRED_PREFIX`` marker beside the receipts that keep an
exact retry of a settled request answerable. The worker ledger tables are not part of this backend's schema, so only
admissions hold a session against its deletion here.
"""

from __future__ import annotations

import hashlib
import json
import time
from typing import Any, Iterable, Optional

import psycopg

from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal, UnknownExecution
from session_rules.media import admission_media_references, hosted_document_references, retirement_candidates_in_text

from ._common import rows

__all__ = [
    "ADMISSION_PREFIX", "IDENTITY_PREFIX", "MEDIA_PREFIX", "POLICY_PREFIX", "RESULT_PREFIX", "RETIRED_PREFIX", "SPILLOVER_PREFIX",
    "create_conflict", "decoded_result", "encoded_result", "is_retired", "local_conversation_ids", "owned_lineage_ids",
    "retire_media", "retire_prunable", "retire_sessions",
]

RETIRED_PREFIX = "gateway.retired_session.v1."
VIEWER_CLOSE_PREFIX = "gateway.viewer_close.v1:"
API_SETTINGS_PREFIX = "gateway.api.settings.v1."
POLICY_PREFIX = "gateway.local_policy.v1:"
API_BINDING_PREFIX = "gateway.api.binding.v1."
API_DECLARED_PREFIX = "gateway.api.conversation.v1."
MEDIA_PREFIX = "gateway.media.retired.v1."
SPILLOVER_PREFIX = "gateway.spillover.retired.v1."
RESULT_PREFIX = "gateway.admission.result.v1."
ADMISSION_PREFIX = "gateway.terminal_admission.v1."
IDENTITY_PREFIX = "gateway.terminal_identity.v1."
MUTATION_PREFIX = "gateway.mutation.v1."
_STORED = "_stored"
_TRANSCRIPT_FIELDS = frozenset({"messages", "last_reasoning", "tools", "_turn_user_row"})
_MUTATION_TRANSCRIPT_FIELDS = ("target_message", "summary", "title")
_RECEIPT_SESSION_PATHS = (("result", "session_id"), ("result", "target_message", "session_id"),
                          ("result", "target_session_id"), ("result", "previous_target_session_id"))
_DERIVED_LOCAL_PREFIXES = ("bot-chat:", "a2a:")
_LIVE_LEDGER_SQL = ("SELECT 1 FROM session_admissions WHERE target_session_id = %s "
                    "AND status IN ('queued', 'started', 'unknown') LIMIT 1")
_UPSERT = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
_ADD_ONCE = "INSERT INTO state_meta (key, value) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING"


def _admission_fingerprint(target: str, payload: dict) -> str:
    encoded = json.dumps({"target": target, "payload": payload}, ensure_ascii=False, sort_keys=True,
                         separators=(",", ":"), allow_nan=False).encode("utf-8", errors="surrogatepass")
    return hashlib.sha256(encoded).hexdigest()


def _loads(raw: Any) -> Any:
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def _prefixed(conn: psycopg.Connection, prefix: str) -> list[tuple[str, str]]:
    return conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s)", (prefix,)).fetchall()


def is_retired(conn: psycopg.Connection, session_id: str) -> bool:
    return conn.execute("SELECT 1 FROM state_meta WHERE key = %s", (RETIRED_PREFIX + session_id,)).fetchone() is not None


def create_conflict(conn: psycopg.Connection, session_id: str) -> Optional[tuple[str, str]]:
    """``(code, message)`` refusing a create of the explicit ``session_id``: a live row or a deleted (retired) id."""
    if conn.execute("SELECT 1 FROM sessions WHERE id = %s", (session_id,)).fetchone():
        return "session_exists", "Session already exists"
    if is_retired(conn, session_id):
        return "session_deleted", "Session was deleted; its id cannot be reused"
    return None


# ── local conversations: a creation id and the receipt lineage of its reset segments ──


def local_lineage_owner(conn: psycopg.Connection, session_id: str) -> str:
    """The creation id whose receipt lineage holds segment ``session_id`` (a reset or compression child carries it as
    ``chat_id``); ``session_id`` itself otherwise."""
    row = conn.execute("SELECT chat_id FROM sessions WHERE id = %s", (session_id,)).fetchone()
    owner = row[0] if row else None
    if not owner or owner == session_id:
        return session_id
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (POLICY_PREFIX + owner,)).fetchone()
    receipt = _loads(saved[0]) if saved else None
    lineage = receipt.get("lineage") if isinstance(receipt, dict) else None
    return owner if isinstance(lineage, list) and session_id in lineage else session_id


def local_conversation_ids(conn: psycopg.Connection, session_id: str) -> list[str]:
    """Every row of the local conversation ``session_id`` belongs to: its creation id first, then each lineage segment."""
    owner = local_lineage_owner(conn, session_id)
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (POLICY_PREFIX + owner,)).fetchone()
    receipt = _loads(saved[0]) if saved else None
    lineage = receipt.get("lineage") if isinstance(receipt, dict) else None
    if not isinstance(lineage, list):
        return [session_id]
    return list(dict.fromkeys([owner, *(sid for sid in lineage if isinstance(sid, str))]))


def owned_lineage_ids(conn: psycopg.Connection, session_id: str) -> list[str]:
    """``[session_id]`` outside a local reset lineage, else the whole conversation with ``session_id`` first."""
    return list(dict.fromkeys([session_id, *local_conversation_ids(conn, session_id)]))


# ── the markers ────────────────────────────────────────────────────────────


def _mark_retired(conn: psycopg.Connection, key: str, *, expires: bool, own: bool = True) -> None:
    """Publish the retirement marker of ``key``. A marker is a fact, not a receipt: re-retiring replaces it. An
    ``expires`` (sweep) marker ages out at the retry horizon and never overwrites a permanent one. A permanent marker
    without ``own`` (an earlier release's, maybe another profile's shared fence) stays unscoped, so a write over it
    drops ``own``; one over an own or expiring marker keeps it. A route fence (``own=False``) never carries ``own``."""
    value = {"retired_at": time.time(), **({"own": True} if own else {}), **({"expires": True} if expires else {})}
    if conn.execute(_ADD_ONCE + " RETURNING 1", (key, json.dumps(value))).fetchone():
        return
    stored = conn.execute("SELECT value FROM state_meta WHERE key = %s FOR UPDATE", (key,)).fetchone()
    current = _loads(stored[0]) if stored else None
    if expires:
        if isinstance(current, dict) and current.get("expires"):
            conn.execute("UPDATE state_meta SET value = %s WHERE key = %s", (json.dumps(value), key))
        return
    scoped = isinstance(current, dict) and (current.get("own") is not None or current.get("expires"))
    conn.execute("UPDATE state_meta SET value = %s WHERE key = %s",
                 (json.dumps(value if scoped else {k: v for k, v in value.items() if k != "own"}), key))


def _entry_session_id(raw: Any) -> Optional[str]:
    value = _loads(raw)
    return value.get("session_id") if isinstance(value, dict) else None


def _retire_routes(conn: psycopg.Connection, session_ids: Iterable[str], expiring: set[str]) -> None:
    ids = list(session_ids)
    for sid in ids:
        _mark_retired(conn, RETIRED_PREFIX + sid, expires=sid in expiring)
    keys = [prefix + sid for sid in ids for prefix in (API_SETTINGS_PREFIX, VIEWER_CLOSE_PREFIX)]
    if keys:
        conn.execute("DELETE FROM state_meta WHERE key = ANY(%s)", (keys,))
    targets = set(ids)
    for scope, session_key, entry in conn.execute("SELECT scope, session_key, entry_json FROM gateway_routing").fetchall():
        if _entry_session_id(entry) in targets:
            conn.execute("DELETE FROM gateway_routing WHERE scope = %s AND session_key = %s", (scope, session_key))


def _policy_target(raw: Any) -> Optional[str]:
    """The physical target a creation receipt currently routes to; ``None`` for a malformed receipt."""
    value = _loads(raw)
    entry = value.get("entry") if isinstance(value, dict) else None
    return entry.get("session_id") if isinstance(entry, dict) else None


def _retire_local_receipts(conn: psycopg.Connection, session_ids: Iterable[str]) -> None:
    """A local creation policy goes exactly when its route does (its current target is deleted); an API binding and
    the declared conversation key that resolves to a deleted id go with it, so that key starts a fresh session."""
    targets = set(session_ids)
    if not targets:
        return
    gone = [key for key, value in _prefixed(conn, POLICY_PREFIX) if _policy_target(value) in targets]
    gone += [key for key, value in _prefixed(conn, API_DECLARED_PREFIX) if value in targets]
    gone += [API_BINDING_PREFIX + sid for sid in targets]
    conn.execute("DELETE FROM state_meta WHERE key = ANY(%s)", (gone,))


def _retire_mutation_receipts(conn: psycopg.Connection, session_ids: Iterable[str]) -> None:
    """Keep each exact-retry mutation receipt (digest, ids, revision) but drop the content a rewind, compress or rename
    result carries, so a retry after the delete cannot read it back."""
    targets = set(session_ids)
    if not targets:
        return
    for key, raw in _prefixed(conn, MUTATION_PREFIX):
        receipt = _loads(raw)
        if not isinstance(receipt, dict):
            continue
        if not any(_walk(receipt, path) in targets for path in _RECEIPT_SESSION_PATHS):
            continue
        result = receipt.get("result")
        if isinstance(result, dict) and any(f in result for f in _MUTATION_TRANSCRIPT_FIELDS):
            receipt["result"] = {k: (None if k in _MUTATION_TRANSCRIPT_FIELDS else v) for k, v in result.items()}
            conn.execute("UPDATE state_meta SET value = %s WHERE key = %s", (canonical_json(receipt), key))


def _walk(value: Any, path: tuple[str, ...]) -> Any:
    for step in path:
        if not isinstance(value, dict):
            return None
        value = value.get(step)
    return value


# ── the terminal receipts of the admissions a delete removes ──


def _compact_result(conn: psycopg.Connection, admission_id: str) -> None:
    """A retired result keeps the exact-retry outcome but not the transcript copies a turn result carries."""
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (RESULT_PREFIX + admission_id,)).fetchone()
    if saved is None:
        return
    value = decoded_result(saved[0])
    result = value.get("result")
    if isinstance(result, dict):
        value["result"] = {**{k: v for k, v in result.items() if k not in _TRANSCRIPT_FIELDS}, "messages": []}
    conn.execute("UPDATE state_meta SET value = %s WHERE key = %s",
                 (canonical_json(encoded_result(value)), RESULT_PREFIX + admission_id))


def encoded_result(result: Any) -> Any:
    """The stored row keeps the reply once: the closing assistant message that carries exactly ``final_response`` stores
    ``content`` null with ``_stored: {v: 1, reply_ref: index}``; a result already carrying ``_stored`` is escaped."""
    if not isinstance(result, dict):
        return result
    if _STORED in result:
        return {**result, _STORED: {"v": 1, "raw": result[_STORED]}}
    value = result.get("result")
    if not isinstance(value, dict) or not isinstance(value.get("messages"), list):
        return result
    reply, messages = value.get("final_response"), list(value["messages"])
    last = next((i for i in range(len(messages) - 1, -1, -1)
                 if isinstance(messages[i], dict) and messages[i].get("role") == "assistant"), None)
    if not (isinstance(reply, str) and reply and last is not None and messages[last].get("content") == reply):
        return result
    messages[last] = {**messages[last], "content": None}
    return {**result, "result": {**value, "messages": messages}, _STORED: {"v": 1, "reply_ref": last}}


def decoded_result(text: str) -> dict:
    """Reverse :func:`encoded_result` for a row carrying exactly its envelope; any other row is returned as stored."""
    result = json.loads(text)
    if not isinstance(result, dict) or not isinstance(envelope := result.get(_STORED), dict):
        return result
    if envelope.keys() == {"v", "raw"} and type(envelope["v"]) is int and envelope["v"] == 1:
        result[_STORED] = envelope["raw"]
        return result
    value, ref = result.get("result"), envelope.get("reply_ref")
    messages = value.get("messages") if isinstance(value, dict) else None
    if not (envelope.keys() == {"v", "reply_ref"} and type(envelope["v"]) is int and envelope["v"] == 1
            and type(ref) is int and isinstance(messages, list) and 0 <= ref < len(messages)
            and isinstance(value.get("final_response"), str) and isinstance(messages[ref], dict)
            and messages[ref].get("role") == "assistant" and messages[ref].get("content", 0) is None):
        return result
    messages[ref] = {k: value["final_response"] if k == "content" else v for k, v in messages[ref].items()}
    del result[_STORED]
    return result


def retire_media(conn: psycopg.Connection, payload: dict, request_id: str, media_root: Optional[str]) -> None:
    hosted = hosted_document_references(request_id, payload, media_root) if media_root is not None else []
    references = [*admission_media_references(payload), *hosted, *payload.get("api_turn_v1", {}).get("media", [])]
    for reference in references:
        key = MEDIA_PREFIX + hashlib.sha256(reference["path"].encode()).hexdigest()
        conn.execute(_ADD_ONCE, (key, json.dumps(reference)))


def _retire_terminal_receipts(conn: psycopg.Connection, session_ids: Iterable[str], media_root: str) -> None:
    for sid in session_ids:
        admissions = rows(conn, "SELECT * FROM session_admissions WHERE target_session_id = %s", (sid,))
        states = {row["status"] for row in admissions} - {"terminal"}
        if states:
            raise UnknownExecution("session", sid) if "unknown" in states else AuthorityRefusal("session_busy")
        for row in admissions:
            retire_media(conn, json.loads(row["payload_json"]), row["request_id"], media_root)
            # Keep the digest for exact retries, not another copy of user input and history.
            row.update(payload_json="{}", lineage_json="[]", retired_at=time.time())
            _compact_result(conn, row["admission_id"])
            conn.execute(_UPSERT, (ADMISSION_PREFIX + row["admission_id"], canonical_json(row)))
            identity = _admission_fingerprint(sid, {"principal": row["principal_id"], "request": row["request_id"]})
            conn.execute(_UPSERT, (IDENTITY_PREFIX + identity, json.dumps(row["admission_id"])))
        conn.execute("DELETE FROM session_admissions WHERE target_session_id = %s", (sid,))


def _retire_spillover(conn: psycopg.Connection, session_ids: Iterable[str]) -> None:
    """Record the archives the doomed sessions' messages point at, inside the delete transaction (the pointers vanish
    with the rows), as durable candidates."""
    ids = list(session_ids)
    if not ids:
        return
    for content, api_content in conn.execute(
            "SELECT content, api_content FROM messages WHERE session_id = ANY(%s) AND (position('spillover' in content) > 0 "
            "OR position('spillover' in api_content) > 0 OR position('cache/pruned/' in content) > 0 "
            "OR position('cache/pruned/' in api_content) > 0)", (ids,)).fetchall():
        for name in retirement_candidates_in_text(content, api_content):
            conn.execute(_ADD_ONCE, (SPILLOVER_PREFIX + name, json.dumps(name)))


def retire_sessions(conn: psycopg.Connection, session_ids: Iterable[str], *, media_root: str,
                    expiring: Iterable[str] = ()) -> None:
    """The complete deletion fence for ids deleted in this transaction. The marker of an id in ``expiring`` (a
    housekeeping sweep's) ages out at the retry horizon."""
    ids = list(session_ids)
    _retire_spillover(conn, ids)  # before the caller's DELETEs take the pointers away
    _retire_terminal_receipts(conn, ids, media_root)
    _retire_mutation_receipts(conn, ids)
    _retire_routes(conn, ids, set(expiring))
    _retire_local_receipts(conn, ids)


# ── the sweep variant ──────────────────────────────────────────────────────


def _local_conversations(conn: psycopg.Connection) -> tuple[dict[str, tuple[str, ...]], set[str]]:
    """``(members, derived)``: member id to every id of its local conversation, and the ids of every derived
    (Bot Chat, A2A) conversation. Malformed receipts name nothing."""
    members: dict[str, tuple[str, ...]] = {}
    derived: set[str] = set()
    for _key, raw in _prefixed(conn, POLICY_PREFIX):
        receipt = _loads(raw)
        if not isinstance(receipt, dict):
            continue
        entry, lineage = receipt.get("entry"), receipt.get("lineage")
        ids = tuple(x for x in [receipt.get("session_id"), *(lineage if isinstance(lineage, list) else []),
                                entry.get("session_id") if isinstance(entry, dict) else None] if isinstance(x, str))
        members.update(dict.fromkeys(ids, ids))
        if str(receipt.get("request_id") or "").startswith(_DERIVED_LOCAL_PREFIXES):
            derived.update(ids)
    return members, derived


def retire_prunable(conn: psycopg.Connection, session_ids: list[str], *, media_root: str) -> list[str]:
    """Sweep variant of :func:`retire_sessions`: fence the idle sessions and return only those ids. A session with live or
    unknown work is skipped, so one busy row cannot abort a whole sweep, and a local reset or compression conversation is
    swept only whole. A sweep's markers age out at the retry horizon, except those of a derived conversation (Bot Chat,
    A2A, a header-less chat, a derived API id), whose next generation resumes from them."""
    swept = set(session_ids)
    conversations, derived = _local_conversations(conn)

    def removable(sid: str) -> bool:
        whole = conversations.get(sid, (sid,))
        return swept.issuperset(whole) and not any(conn.execute(_LIVE_LEDGER_SQL, (x,)).fetchone() for x in whole)
    quiet = [sid for sid in session_ids if removable(sid)]
    derived |= {row[0] for row in conn.execute(
        "SELECT id FROM sessions WHERE (source = 'bot_room' OR (source = 'api_server' AND id ~ '^api-[0-9a-f]{16}$')) "
        "AND id = ANY(%s)", (quiet,)).fetchall()}
    retire_sessions(conn, quiet, expiring=[sid for sid in quiet if sid not in derived], media_root=media_root)
    return quiet
