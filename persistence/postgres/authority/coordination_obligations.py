"""The delivery-obligation ledger of the coordination repository: the ``delivery_obligations`` rows of the bound profile's schema.

Each verb is one transaction. The sweeps take the owner probe as data, read the rows they consider ``FOR UPDATE`` and claim each
row guarded on its previous owner stamp, so two sweepers never claim one row twice.
"""

from __future__ import annotations

import time
from collections.abc import Sequence
from typing import Optional

import psycopg

from persistence.authority.coordination import (
    OBLIGATION_FLOOD_MARKER, OBLIGATION_MAX_ATTEMPTS, OBLIGATION_MAX_ROWS, OBLIGATION_RECONNECTED_MARKER, OBLIGATION_RETENTION_SECONDS,
    OBLIGATION_STALE_AFTER_SECONDS, ClaimedObligation, FailedObligationRow, OwnerStamp, RecordedOwner, RetryCandidate, RetryDue,
    flood_not_before, is_flood_error,
)

from .._backend import PostgresStore
from .._errors import translated

__all__ = ["Obligations"]

_SAME_OWNER = "owner_pid IS NOT DISTINCT FROM %s AND owner_started_at IS NOT DISTINCT FROM %s"
_RETRY_COLUMNS = ("obligation_id, session_key, platform, chat_id, thread_id, content, attempts, created_at, owner_pid, owner_started_at, "
                  "last_error, adapter_profile, updated_at")


def _prune(conn: psycopg.Connection, now: float) -> None:
    """Drops settled rows past retention, then the oldest rows over the row cap, settled ones first."""
    conn.execute("DELETE FROM delivery_obligations WHERE state IN ('delivered', 'abandoned') AND updated_at < %s", (now - OBLIGATION_RETENTION_SECONDS,))
    total = conn.execute("SELECT COUNT(*) FROM delivery_obligations").fetchone()[0]
    if total > OBLIGATION_MAX_ROWS:
        conn.execute("""DELETE FROM delivery_obligations WHERE obligation_id IN (
                 SELECT obligation_id FROM delivery_obligations
                 ORDER BY CASE state WHEN 'delivered' THEN 0 WHEN 'abandoned' THEN 1 ELSE 2 END, updated_at ASC LIMIT %s)""",
                     (total - OBLIGATION_MAX_ROWS,))


def _claimed_row(oid: str, session_key: str, platform: str, chat_id: str, thread_id: Optional[str], content: str, attempts: int, profile: str, *,
                 needs_marker: bool, runtime: bool = False, flood: bool = False, last_error: Optional[str] = None) -> ClaimedObligation:
    """A claimed row for redelivery. A marked row names its own cause: ``flood`` gets the flood marker at boot or at runtime, a ``runtime``
    reconnect replay the reconnect marker, and a boot-recovered crash the caller's restart marker default (``marker`` None). ``last_error``
    is the row's pre-claim error."""
    marker = OBLIGATION_FLOOD_MARKER if flood else (OBLIGATION_RECONNECTED_MARKER if runtime else None)
    return ClaimedObligation(obligation_id=oid, session_key=session_key, platform=platform, chat_id=chat_id, thread_id=thread_id, content=content,
                             needs_marker=needs_marker, marker=marker if needs_marker and marker else None, profile=profile,
                             runtime_recovery=runtime, last_error=last_error or None, attempts=attempts + 1)


def _expected_profile(profile: Optional[str]) -> str:
    return "default" if not profile or profile == "default" else str(profile)


def _profile_of(adapter_profile: Optional[str]) -> str:
    return str(adapter_profile).strip() if adapter_profile else "default"


class Obligations:
    """The delivery-obligation verbs of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    # Records a pending obligation owned by ``owner``, replacing a row with the same id, then prunes.
    def record_delivery_obligation(self, *, obligation_id: str, session_key: str, platform: str, chat_id: str, thread_id: Optional[str],
                                   content: str, adapter_profile: Optional[str] = None, owner: OwnerStamp) -> None:
        now = time.time()
        with translated(), self._store.connection() as conn:
            conn.execute(
                """INSERT INTO delivery_obligations (obligation_id, session_key, platform, chat_id, thread_id, content, state, attempts, created_at,
                       updated_at, owner_pid, owner_started_at, adapter_profile) VALUES (%s, %s, %s, %s, %s, %s, 'pending', 0, %s, %s, %s, %s, %s)
                   ON CONFLICT (obligation_id) DO UPDATE SET session_key = EXCLUDED.session_key, platform = EXCLUDED.platform,
                       chat_id = EXCLUDED.chat_id, thread_id = EXCLUDED.thread_id, content = EXCLUDED.content, state = 'pending', attempts = 0,
                       created_at = EXCLUDED.created_at, updated_at = EXCLUDED.updated_at, owner_pid = EXCLUDED.owner_pid,
                       owner_started_at = EXCLUDED.owner_started_at, last_error = NULL, adapter_profile = EXCLUDED.adapter_profile""",
                (obligation_id, session_key, platform, str(chat_id), str(thread_id) if thread_id else None, content, now, now, owner.pid,
                 owner.started_at, _profile_of(adapter_profile)))
            _prune(conn, now)

    def record_crash_left_reply(self, *, obligation_id: str, session_key: str, platform: str, chat_id: str, thread_id: Optional[str], content: str,
                                since: float, adapter_profile: Optional[str] = None) -> None:
        """Adopt a reply a killed process persisted but never ledgered: unowned and ``attempting``, a no-op when the same reply was ledgered
        since ``since``."""
        now = time.time()
        with translated(), self._store.connection() as conn:
            conn.execute(
                """INSERT INTO delivery_obligations (obligation_id, session_key, platform, chat_id, thread_id, content, state, attempts, created_at,
                       updated_at, owner_pid, owner_started_at, adapter_profile)
                   SELECT %s, %s, %s, %s, %s, %s, 'attempting', 0, %s, %s, NULL, NULL, %s
                   WHERE NOT EXISTS (SELECT 1 FROM delivery_obligations WHERE session_key = %s AND content = %s AND created_at >= %s)
                   ON CONFLICT (obligation_id) DO NOTHING""",
                (obligation_id, session_key, platform, str(chat_id), str(thread_id) if thread_id else None, content, now, now,
                 _profile_of(adapter_profile), session_key, content, since))

    # Sets one row's state and error whatever its owner; the error keeps its first 500 characters.
    def _update_state(self, obligation_id: str, state: str, error: str = "") -> None:
        with translated(), self._store.connection() as conn:
            conn.execute("UPDATE delivery_obligations SET state = %s, updated_at = %s, last_error = %s WHERE obligation_id = %s",
                         (state, time.time(), error[:500] if error else None, obligation_id))

    def mark_obligation_attempting(self, *, obligation_id: str) -> None:
        self._update_state(obligation_id, "attempting")

    def mark_obligation_delivered(self, *, obligation_id: str) -> None:
        self._update_state(obligation_id, "delivered")

    def mark_obligation_failed(self, *, obligation_id: str, error: str = "") -> None:
        self._update_state(obligation_id, "failed", error=error)

    def release_runtime_obligation_claim(self, *, obligation_id: str, error: str = "", owner: OwnerStamp) -> bool:
        """Return an unsent runtime claim to ``failed`` without spending an attempt, fail-closed to the exact process instance and
        ``attempting`` state."""
        if owner.started_at is None:
            return False
        with translated(), self._store.connection() as conn:
            return conn.execute(
                f"UPDATE delivery_obligations SET state = 'failed', attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END, "
                f"updated_at = %s, last_error = %s WHERE obligation_id = %s AND state = 'attempting' AND {_SAME_OWNER}",
                (time.time(), error[:500] if error else None, obligation_id, owner.pid, owner.started_at)).rowcount > 0

    # The caller probes owner liveness and passes the dead owners as ``dead_owners``.
    def sweep_recoverable_obligations(self, *, now: Optional[float] = None, deliverable_platforms: Optional[frozenset[str]] = None,
                                      deliverable_targets: Optional[frozenset[tuple[str, str]]] = None, owner: OwnerStamp,
                                      dead_owners: frozenset[RecordedOwner]) -> tuple[ClaimedObligation, ...]:
        """Claim undelivered rows of dead owners: each claim re-stamps the owner, moves the row to ``attempting`` and spends an attempt,
        guarded on the previous owner stamp. Exhausted or stale rows become ``abandoned``; a flood row inside its wait is adopted without
        spending an attempt; rows of a platform or target the caller cannot send on are left alone."""
        now = now if now is not None else time.time()
        claimed: list[ClaimedObligation] = []
        with translated(), self._store.connection() as conn:
            rows = conn.execute("SELECT obligation_id, session_key, platform, chat_id, thread_id, content, state, attempts, created_at, owner_pid, "
                                "owner_started_at, adapter_profile, last_error, updated_at FROM delivery_obligations "
                                "WHERE state IN ('pending', 'attempting', 'failed') ORDER BY created_at, obligation_id FOR UPDATE").fetchall()
            for (oid, session_key, platform, chat_id, thread_id, content, state, attempts, created_at, owner_pid, owner_started_at,
                 adapter_profile, last_error, updated_at) in rows:
                if RecordedOwner(pid=owner_pid, started_at=owner_started_at) not in dead_owners:
                    continue  # a live gateway still owns this row
                if attempts >= OBLIGATION_MAX_ATTEMPTS or (now - created_at) > OBLIGATION_STALE_AFTER_SECONDS:
                    conn.execute("UPDATE delivery_obligations SET state = 'abandoned', updated_at = %s WHERE obligation_id = %s", (now, oid))
                    continue
                if ((deliverable_platforms is not None and platform not in deliverable_platforms)
                        or (deliverable_targets is not None and (platform, adapter_profile) not in deliverable_targets)):
                    continue  # no adapter this boot: claiming would spend an attempt on a no-op
                flood_row = state == "failed" and is_flood_error(last_error)
                if flood_row and now < flood_not_before(updated_at, last_error):
                    # Still inside the platform's wait: adopt the dead owner's row without spending an attempt.
                    if conn.execute("UPDATE delivery_obligations SET owner_pid = %s, owner_started_at = %s, "
                                    "adapter_profile = COALESCE(adapter_profile, 'default') WHERE obligation_id = %s AND owner_pid IS NOT DISTINCT FROM %s",
                                    (owner.pid, owner.started_at, oid, owner_pid)).rowcount:
                        claimed.append(ClaimedObligation(obligation_id=oid, session_key=session_key, platform=platform, chat_id=chat_id,
                                                         thread_id=thread_id, content=content, profile=adapter_profile or "default", attempts=attempts,
                                                         adopted=True, not_before=flood_not_before(updated_at, last_error)))
                    continue
                # Every claim starts a send, so the row leaves 'pending'/'failed' for 'attempting' in the same CAS; a claimed flood row also
                # drops its stale refusal.
                if conn.execute("UPDATE delivery_obligations SET owner_pid = %s, owner_started_at = %s, attempts = attempts + 1, updated_at = %s, "
                                "adapter_profile = COALESCE(adapter_profile, 'default'), state = 'attempting', "
                                "last_error = CASE WHEN %s THEN NULL ELSE last_error END WHERE obligation_id = %s AND owner_pid IS NOT DISTINCT FROM %s",
                                (owner.pid, owner.started_at, now, flood_row, oid, owner_pid)).rowcount:
                    # A never-claimed pending row was never sent: redeliver plainly; anything else carries a marker.
                    claimed.append(_claimed_row(oid, session_key, platform, chat_id, thread_id, content, attempts, adapter_profile or "default",
                                                needs_marker=state != "pending" or attempts > 0, flood=flood_row))
        return tuple(claimed)

    # The caller computes each row's deadline and passes it in ``due``; a row is claimed only while it is as the candidate read saw it.
    def sweep_failed_obligations_for_runtime(self, platform: str, *, now: Optional[float] = None, profile: Optional[str] = None, owner: OwnerStamp,
                                             due: Sequence[RetryDue]) -> tuple[ClaimedObligation, ...]:
        """Claim this process's failed rows that are due for another send, for one adapter: only rows stamped to this exact process instance
        and profile, every update guarded by the prior owner stamp and ``failed`` state. Claimed rows always carry a marker: the reconnect
        one, or the flood one."""
        now = now if now is not None else time.time()
        if owner.started_at is None:  # PID alone cannot tell this process from a stale row left after PID reuse
            return ()
        expected_profile = _expected_profile(profile)
        claimed: list[ClaimedObligation] = []
        with translated(), self._store.connection() as conn:
            current = {row[0]: row for row in conn.execute(f"SELECT {_RETRY_COLUMNS} FROM delivery_obligations WHERE state = 'failed' "
                                                           "AND platform = %s FOR UPDATE", (platform,)).fetchall()}
            for item in due:
                row = current.get(item.obligation_id)
                if row is None:
                    continue
                (oid, session_key, row_platform, chat_id, thread_id, content, attempts, created_at, owner_pid, owner_started_at, last_error,
                 adapter_profile, updated_at) = row
                # Exact process-start matching prevents PID reuse from stealing work.
                if adapter_profile != expected_profile or owner_pid != owner.pid or owner_started_at != owner.started_at:
                    continue
                if (updated_at, last_error, attempts) != (item.updated_at, item.last_error, item.attempts):
                    continue  # changed since the candidate read
                guard = (now, oid, owner_pid, owner_started_at)
                if attempts >= OBLIGATION_MAX_ATTEMPTS or (now - created_at) > OBLIGATION_STALE_AFTER_SECONDS:
                    conn.execute(f"UPDATE delivery_obligations SET state = 'abandoned', updated_at = %s WHERE obligation_id = %s AND state = 'failed' "
                                 f"AND {_SAME_OWNER}", guard)
                    continue
                if now < item.not_before:
                    continue  # the platform's wait or the backoff has not passed
                # The claim clears the stale error: this is a fresh attempt.
                if conn.execute(f"UPDATE delivery_obligations SET state = 'attempting', attempts = attempts + 1, updated_at = %s, last_error = NULL "
                                f"WHERE obligation_id = %s AND state = 'failed' AND {_SAME_OWNER}", guard).rowcount:
                    claimed.append(_claimed_row(oid, session_key, row_platform, chat_id, thread_id, content, attempts, adapter_profile,
                                                needs_marker=True, runtime=True, flood=is_flood_error(last_error), last_error=last_error))
        return tuple(claimed)

    # The read behind the retry schedule; the caller aggregates it per adapter.
    def list_owned_failed_obligations(self, *, owner: OwnerStamp) -> tuple[FailedObligationRow, ...]:
        if owner.started_at is None:
            return ()
        with translated(), self._store.connection() as conn:
            rows = conn.execute(f"SELECT platform, adapter_profile, updated_at, last_error, attempts, created_at FROM delivery_obligations "
                                f"WHERE state = 'failed' AND {_SAME_OWNER}", (owner.pid, owner.started_at)).fetchall()
        return tuple(FailedObligationRow(platform=platform, adapter_profile=adapter_profile, updated_at=updated_at, last_error=last_error,
                                         attempts=attempts, created_at=created_at)
                     for platform, adapter_profile, updated_at, last_error, attempts, created_at in rows)

    # The owner stamps of rows still awaiting delivery: pending, attempting or failed.
    def list_obligation_owners(self) -> frozenset[RecordedOwner]:
        with translated(), self._store.connection() as conn:
            rows = conn.execute("SELECT DISTINCT owner_pid, owner_started_at FROM delivery_obligations "
                                "WHERE state IN ('pending', 'attempting', 'failed')").fetchall()
        return frozenset(RecordedOwner(pid=pid, started_at=started) for pid, started in rows)

    # The candidate read of ``sweep_failed_obligations_for_runtime``, kept to this process instance and profile.
    def list_runtime_retry_candidates(self, platform: str, *, profile: Optional[str] = None, owner: OwnerStamp) -> tuple[RetryCandidate, ...]:
        if owner.started_at is None:
            return ()
        expected_profile = _expected_profile(profile)
        with translated(), self._store.connection() as conn:
            rows = conn.execute(f"SELECT {_RETRY_COLUMNS} FROM delivery_obligations WHERE state = 'failed' AND platform = %s", (platform,)).fetchall()
        return tuple(RetryCandidate(obligation_id=oid, updated_at=updated_at, last_error=last_error, attempts=attempts)
                     for (oid, _sk, _p, _c, _t, _content, attempts, _created, owner_pid, owner_started_at, last_error, adapter_profile, updated_at) in rows
                     if adapter_profile == expected_profile and owner_pid == owner.pid and owner_started_at == owner.started_at)
