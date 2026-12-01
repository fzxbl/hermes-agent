"""The cron runs of a job: the run sessions a job's scheduler admissions name, and the legacy ``cron_<job>_<stamp>`` ids."""

from __future__ import annotations

import json
import re
from typing import Any, Optional

import psycopg

from persistence.authority.vocabulary import CRON_PRINCIPAL_ID

from ._retirement import POLICY_PREFIX

__all__ = ["run_executions", "run_identity"]

_REQUEST_PREFIX = "cron:"
_LEGACY_RUN_ID = re.compile(r"^cron_(.+)_\d{8}_\d{6}$")
_LEGACY_STAMP = re.compile(r"[0-9]{8}_[0-9]{6}")


def _request_run(request_id: Any, job_id: Optional[str] = None) -> Optional[tuple[str, str]]:
    """``(job_id, execution_id)`` of a cron fire's request id. A fresh fire's execution id never holds ``:``, so a request id
    with exactly one after the prefix splits there; with more, only the ``job_id`` its policy names splits it."""
    if not isinstance(request_id, str) or not request_id.startswith(_REQUEST_PREFIX):
        return None
    if job_id is None:
        rest = request_id[len(_REQUEST_PREFIX):]
        if rest.count(":") != 1:
            return None
        job_id, _, execution_id = rest.partition(":")
    else:
        prefix = f"{_REQUEST_PREFIX}{job_id}:"
        execution_id = request_id[len(prefix):] if request_id.startswith(prefix) else ""
    return (job_id, execution_id) if job_id and execution_id else None


def _policy_job(conn: psycopg.Connection, session_id: str) -> Optional[str]:
    """The job a session's creation receipt names in its launch request, else ``None``."""
    saved = conn.execute("SELECT value FROM state_meta WHERE key = %s", (POLICY_PREFIX + session_id,)).fetchone()
    try:
        request = json.loads(json.loads(saved[0])["policy"]["request_json"]) if saved else None
        job = request["cron_job"]["id"]
    except (ValueError, KeyError, TypeError):
        return None
    return job if isinstance(job, str) else None


def run_executions(conn: psycopg.Connection, job_id: str) -> dict[str, Optional[str]]:
    """``{run session id: its execution id}`` of a job: its legacy runs (no execution) and the sessions its scheduler
    admissions target. Both scans stay inside this job's id and request ranges."""
    runs: dict[str, Optional[str]] = {}
    prefix = f"cron_{job_id}_"
    for (sid,) in conn.execute("SELECT id FROM sessions WHERE source = 'cron' AND starts_with(id, %s)", (prefix,)).fetchall():
        if _LEGACY_STAMP.fullmatch(sid[len(prefix):]):
            runs[sid] = None
    lo = f"{_REQUEST_PREFIX}{job_id}:"
    for target, request_id in conn.execute(
            "SELECT target_session_id, request_id FROM session_admissions WHERE principal_id = %s AND starts_with(request_id, %s) "
            "ORDER BY seq", (CRON_PRINCIPAL_ID, lo)).fetchall():
        rest = request_id[len(lo):]
        unambiguous = request_id[len(_REQUEST_PREFIX):].find(":") + 1 == len(lo) - len(_REQUEST_PREFIX) and ":" not in rest
        if (unambiguous or _policy_job(conn, target) == job_id) and rest:
            runs.setdefault(target, rest)
    return runs


def run_identity(conn: psycopg.Connection, session_id: str) -> Optional[tuple[str, Optional[str]]]:
    """``(job_id, execution_id)`` of a cron run session: a legacy id names its job (no execution), a unified run is one probe of
    its scheduler admission (and, when its request id is ambiguous, of the job its creation receipt names)."""
    legacy = _LEGACY_RUN_ID.match(str(session_id or ""))
    if legacy:
        return legacy.group(1), None
    row = conn.execute("SELECT request_id FROM session_admissions WHERE principal_id = %s AND target_session_id = %s "
                       "ORDER BY seq LIMIT 1", (CRON_PRINCIPAL_ID, session_id)).fetchone()
    if row is None:
        return None
    run = _request_run(row[0])
    if run is None and (job := _policy_job(conn, session_id)):
        run = _request_run(row[0], job)
    return run
