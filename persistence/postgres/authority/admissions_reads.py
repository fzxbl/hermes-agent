"""The admission reads: the row lookups, the stored settlement result, the gateway's pending probes, the webhook ingress reads and
the API payload compaction pair.

``payload_json`` is stored as text, so a payload path is read as ``payload_json::jsonb``; every stored payload is canonical JSON.
"""

from __future__ import annotations

import json
from typing import Any, Mapping, Optional, Sequence

from session_rules.api_payloads import compacted_api_payload

from persistence.authority.admissions import AdmissionRecord, AdmissionResult
from persistence.core.canonical import canonical_json
from persistence.core.errors import AuthorityRefusal

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import one, rows as fetch_rows
from ..conversation._retirement import ADMISSION_PREFIX
from . import admissions_rows as rows
from .admissions_admit import api_tombstones
from .admissions_results import load_result

__all__ = ["Reads"]

_PENDING = ("queued", "started", "unknown")
# Settled API admissions still carrying inline image data, or a stored history outside the Responses API.
_CANDIDATES = ("FROM session_admissions WHERE status = 'terminal' AND principal_id = 'api' "
               "AND ((jsonb_typeof(payload_json::jsonb #> '{api_turn_v1,media}') IS NOT NULL AND payload_json ILIKE '%%data:image/%%') "
               "OR (jsonb_typeof(payload_json::jsonb #> '{api_turn_v1,history}') = 'array' AND request_id NOT LIKE 'responses:%%'))")
_WEBHOOK = ("payload_json::jsonb #>> '{native_text_v1,source,platform}' = 'webhook' "
            "AND (payload_json::jsonb #>> '{native_text_v1,automation}') IS NULL")


def _records(found: Sequence[Mapping[str, Any]]) -> list[AdmissionRecord]:
    return [rows.record(row) for row in found]


class Reads:
    """The read verbs of the bound profile's ledger."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def find(self, *, principal_id: str, session_id: str, request_id: str) -> Optional[AdmissionRecord]:
        with translated(), self._store.connection() as conn:
            return rows.record(one(conn, "SELECT * FROM session_admissions WHERE principal_id = %s AND target_session_id = %s AND request_id = %s",
                                   (principal_id, session_id, request_id)))

    def match(self, *, request_id: Optional[str] = None, admission_id: Optional[str] = None, principal_id: Optional[str] = None,
              session_id: Optional[str] = None, include_retired: bool = False) -> list[AdmissionRecord]:
        given = [(column, value) for column, value in (("principal_id", principal_id), ("target_session_id", session_id),
                                                       ("request_id", request_id), ("admission_id", admission_id)) if value is not None]
        where = " AND ".join(f"{column} = %s" for column, _ in given)
        with translated(), self._store.connection() as conn:
            found = fetch_rows(conn, "SELECT * FROM session_admissions" + (" WHERE " + where if where else "") + " ORDER BY seq",
                               [value for _, value in given])
            if include_retired and request_id is not None:
                found.extend(row for row in api_tombstones(conn, request_id) if all(row[column] == value for column, value in given))
        return _records(found)

    def list(self, *, session_id: str, pending_only: bool = True) -> list[AdmissionRecord]:
        sql = ("SELECT * FROM session_admissions WHERE target_session_id = %s "
               + ("AND status IN ('queued', 'started', 'unknown') " if pending_only else "") + "ORDER BY seq")
        with translated(), self._store.connection() as conn:
            return _records(fetch_rows(conn, sql, (session_id,)))

    def get(self, *, admission_id: str) -> Optional[AdmissionRecord]:
        with translated(), self._store.connection() as conn:
            return rows.record(one(conn, "SELECT * FROM session_admissions WHERE admission_id = %s", (admission_id,))
                               or rows.tombstone(conn, admission_id))

    def latest_admission(self, *, session_id: str, payload_marker: str) -> Optional[AdmissionRecord]:
        with translated(), self._store.connection() as conn:
            return rows.record(one(conn, "SELECT * FROM session_admissions WHERE target_session_id = %s "
                                         "AND jsonb_typeof(payload_json::jsonb) = 'object' AND jsonb_exists(payload_json::jsonb, %s) "
                                         "ORDER BY seq DESC LIMIT 1", (session_id, payload_marker)))

    def settled_result(self, *, admission_id: str, epoch: Optional[int] = None, generation: Optional[int] = None) -> Optional[AdmissionResult]:
        if (epoch is None) != (generation is None):
            raise ValueError("settled_result takes epoch and generation together or not at all")
        with translated(), self._store.connection() as conn:
            if epoch is not None:
                rows.epoch_fence(conn, epoch)
            row = rows.admission(conn, admission_id)
            if epoch is not None and (row["owner_epoch"] != epoch or row["generation"] != generation):
                raise AuthorityRefusal("stale_generation")
            if row["status"] != "terminal":
                return None if epoch is None else AdmissionResult(record=rows.record(row), result=None)
            result = load_result(conn, admission_id)
            if result is None:
                if epoch is not None:
                    raise AuthorityRefusal("storage_unavailable")
                return None
            return AdmissionResult(record=rows.record(row), result=result)

    def pending_targets(self, *, statuses: frozenset[str], principal_id: Optional[str] = None) -> frozenset[str]:
        sql = ("SELECT DISTINCT target_session_id FROM session_admissions WHERE " + ("principal_id = %s AND " if principal_id is not None else "")
               + "status = ANY(%s)")
        params = ((principal_id,) if principal_id is not None else ()) + (sorted(statuses),)
        with translated(), self._store.connection() as conn:
            return frozenset(row[0] for row in conn.execute(sql, params))

    def list_unknown(self) -> list[AdmissionRecord]:
        with translated(), self._store.connection() as conn:
            return _records(fetch_rows(conn, "SELECT * FROM session_admissions WHERE status = 'unknown' ORDER BY seq"))

    def has_pending(self, *, session_ids: Sequence[str] = (), statuses: Optional[frozenset[str]] = None) -> bool:
        clauses: list[str] = []
        params: list[Any] = []
        if session_ids:
            clauses.append("target_session_id = ANY(%s)")
            params.append(list(session_ids))
        if statuses is not None:
            clauses.append("status = ANY(%s)")
            params.append(sorted(statuses))
        sql = "SELECT 1 FROM session_admissions" + (" WHERE " + " AND ".join(clauses) if clauses else "") + " LIMIT 1"
        with translated(), self._store.connection() as conn:
            return conn.execute(sql, params).fetchone() is not None

    def ledger_busy(self, session_id: str, target: str) -> bool:
        """An unsettled admission on ``session_id``. The worker ledger is not part of this backend, so no worker keeps it busy."""
        with translated(), self._store.connection() as conn:
            return conn.execute("SELECT 1 FROM session_admissions WHERE target_session_id = %s AND status = ANY(%s) LIMIT 1",
                                (session_id, list(_PENDING))).fetchone() is not None

    def webhook_ingress_payloads(self, *, chat_id: str) -> list[Mapping[str, Any]]:
        # Only the signed ingress admission carries the destination; later automation rows on the same chat never compete.
        sql = ("SELECT payload_json FROM session_admissions WHERE payload_json::jsonb #>> '{native_text_v1,source,chat_id}' = %s AND "
               + _WEBHOOK + " ORDER BY seq")
        with translated(), self._store.connection() as conn:
            return [json.loads(row[0]) for row in conn.execute(sql, (chat_id,))]

    def unfinalized_webhook_admissions(self) -> list[str]:
        sql = ("SELECT a.admission_id FROM sessions s JOIN session_admissions a ON a.target_session_id = s.id "
               "WHERE s.source = 'webhook' AND s.ended_at IS NULL AND a.status = 'terminal' AND a.generation IS NOT NULL AND "
               + _WEBHOOK.replace("payload_json", "a.payload_json") + " ORDER BY a.seq")
        with translated(), self._store.connection() as conn:
            return [row[0] for row in conn.execute(sql)]

    def terminal_ids(self, admission_ids: Sequence[str]) -> frozenset[str]:
        ids = list(admission_ids)
        with translated(), self._store.connection() as conn:
            live = conn.execute("SELECT admission_id FROM session_admissions WHERE status = 'terminal' AND admission_id = ANY(%s)", (ids,))
            retired = conn.execute("SELECT key FROM state_meta WHERE key = ANY(%s)", ([ADMISSION_PREFIX + i for i in ids],))
            return frozenset([row[0] for row in live] + [row[0][len(ADMISSION_PREFIX):] for row in retired])

    def api_compaction_candidates(self) -> list[str]:
        with translated(), self._store.connection() as conn:
            return [row[0] for row in conn.execute("SELECT admission_id " + _CANDIDATES + " ORDER BY seq", ())]

    def compact_api_payloads(self, *, admission_ids: Sequence[str]) -> int:
        """Each given row, re-read under the candidate predicate and rewritten by ``compacted_api_payload`` in one write."""
        if not admission_ids:
            return 0
        compacted = 0
        with translated(), self._store.connection() as conn:
            for admission_id in admission_ids:
                row = conn.execute("SELECT payload_json, request_id " + _CANDIDATES + " AND admission_id = %s FOR UPDATE", (admission_id,)).fetchone()
                payload = None if row is None else compacted_api_payload(json.loads(row[0]), row[1])
                if payload is not None:
                    conn.execute("UPDATE session_admissions SET payload_json = %s WHERE admission_id = %s", (canonical_json(payload), admission_id))
                    compacted += 1
        return compacted

