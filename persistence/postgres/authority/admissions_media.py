"""The admission ledger's media reads and writes: the held paths, the transcript mentions, the settled media lists and the durable
retirement candidates. File checks and unlinks stay with the owner, after these return.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping, Sequence

import psycopg

from persistence.authority.admissions import UnheldMedia
from persistence.core.errors import PermanentStoreError
from session_rules.media import hosted_document_references

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._retirement import MEDIA_PREFIX, SPILLOVER_PREFIX, retire_media

__all__ = ["Media"]

_MEDIA_PATHS = ("payload_json::jsonb #> '{attachments_v1,media}', payload_json::jsonb #> '{native_text_v1,media}', "
                "payload_json::jsonb #> '{api_turn_v1,media}'")


def _held_paths(conn: psycopg.Connection, media_root: str) -> set[str]:
    """The paths still held: each live admission's media and hosted documents, and every API turn's images."""
    # A live hosted row's prompt is read too, because its documents are held by text, not by a reference.
    found = conn.execute(
        f"SELECT status, request_id, {_MEDIA_PATHS}, CASE WHEN status <> 'terminal' AND request_id LIKE 'hosted:%%' "
        "THEN payload_json::jsonb ->> 'text' END FROM session_admissions "
        "WHERE status <> 'terminal' OR jsonb_typeof(payload_json::jsonb #> '{api_turn_v1,media}') IS NOT NULL", ()).fetchall()
    held: set[str] = set()
    for status, request_id, attachments, native, api, text in found:
        # API images remain canonical history context after the turn completes.
        references = list(api or ())
        if status != "terminal":
            references.extend(attachments or ())
            references.extend(native or ())
            references.extend(hosted_document_references(request_id, {"text": text}, media_root))
        held.update(reference["path"] for reference in references)
    return held


def _history_mentions(conn: psycopg.Connection, references: Sequence[Mapping[str, Any]], *, after_id: int, up_to: int) -> set[str]:
    """Candidate paths any transcript row in ``(after_id, up_to]`` mentions raw or JSON-escaped. Rows are prefiltered in SQL on the
    digest directory, so only rows that could name a candidate reach the exact substring test."""
    # Matched by the content-addressed tail ``<sha256>/<name>`` with either separator, so every spelling a note can carry counts.
    needles: dict[str, str] = {}
    for reference in references:
        raw = reference["path"]
        for tail in (reference["sha256"] + sep + Path(raw).name for sep in ("/", "\\")):
            needles[tail] = needles[json.dumps(tail)[1:-1]] = raw
    prefixes = sorted({reference["sha256"] for reference in references})
    mentioned: set[str] = set()
    if not prefixes:
        return mentioned
    found = conn.execute("SELECT content FROM messages WHERE id > %s AND id <= %s AND content IS NOT NULL "
                         "AND EXISTS (SELECT 1 FROM unnest(%s::text[]) AS d(value) WHERE strpos(content, d.value) > 0)",
                         (after_id, up_to, prefixes))
    for (content,) in found:
        mentioned.update(raw for needle, raw in needles.items() if needle in content)
    return mentioned


class Media:
    """The media verbs of the bound profile's ledger."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def unheld_media(self, references: Sequence[Mapping[str, Any]], *, after_id: int, retain_history: bool, media_root: str) -> UnheldMedia:
        """The held paths and the references not held, computed with new admissions held off: the table is locked against writers
        until the answer is read."""
        try:
            with translated(), self._store.connection() as conn:
                conn.execute("LOCK TABLE session_admissions IN SHARE ROW EXCLUSIVE MODE")
                held = _held_paths(conn, media_root)
                if retain_history:
                    last = conn.execute("SELECT COALESCE(MAX(id), 0) FROM messages").fetchone()[0]
                    held |= _history_mentions(conn, references, after_id=after_id, up_to=last)
        except (KeyError, TypeError) as exc:  # a stored media reference without a path
            raise PermanentStoreError(f"admission media reference is corrupt: {exc!r}") from exc
        return UnheldMedia(candidates=tuple(r for r in references if r["path"] not in held), held=frozenset(held))

    def history_mentions(self, references: Sequence[Mapping[str, Any]]) -> tuple[int, frozenset[str]]:
        """The highest ``messages.id`` and the reference paths a transcript row up to it mentions."""
        with translated(), self._store.connection() as conn:
            last = conn.execute("SELECT COALESCE(MAX(id), 0) FROM messages").fetchone()[0]
            return last, frozenset(_history_mentions(conn, list(references), after_id=0, up_to=last))

    def settled_media(self) -> list[Sequence[Mapping[str, Any]]]:
        sql = ("SELECT payload_json::jsonb #> '{attachments_v1,media}', payload_json::jsonb #> '{native_text_v1,media}' "
               "FROM session_admissions WHERE status = 'terminal' AND (jsonb_typeof(payload_json::jsonb #> '{attachments_v1,media}') IS NOT NULL "
               "OR jsonb_typeof(payload_json::jsonb #> '{native_text_v1,media}') IS NOT NULL) ORDER BY seq")
        with translated(), self._store.connection() as conn:
            return [(attachments or []) + (native or []) for attachments, native in conn.execute(sql)]

    def record_retired_media(self, references: Sequence[Mapping[str, Any]]) -> None:
        with translated(), self._store.connection() as conn:
            # No request id names a hosted prompt, so the media root is never read.
            retire_media(conn, {"attachments_v1": {"media": list(references)}}, "", None)

    def retired_candidates(self, kind: str) -> list[tuple[str, Any]]:
        prefix = MEDIA_PREFIX if kind == "media" else SPILLOVER_PREFIX
        with translated(), self._store.connection() as conn:
            found = conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s) ORDER BY key COLLATE \"C\"", (prefix,)).fetchall()
        return [(key, json.loads(raw)) for key, raw in found]

    def drop_retired_candidates(self, keys: Sequence[str]) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("DELETE FROM state_meta WHERE key = ANY(%s)", (list(keys),))
