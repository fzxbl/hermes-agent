"""The reclaim of aged-out deletion tombstones that every prune pass runs inside its deleting transaction.

The deletion fence itself is the conversation store's (``conversation._retirement``): a user delete's retired-session
marker is the fence and is never reclaimed, so a deleted id cannot be recreated, re-admitted or reissued as a Bot Chat
generation.
"""

from __future__ import annotations

import json
import time
from typing import Any

import psycopg

from persistence.authority.vocabulary import RETRY_HORIZON_S

from ..conversation._retirement import ADMISSION_PREFIX, IDENTITY_PREFIX, RESULT_PREFIX, RETIRED_PREFIX, _admission_fingerprint
from ..gateway.routing_index import ROUTE_FENCE_PREFIX

__all__ = ["prune_retired_tombstones"]


def _loads(raw: Any) -> Any:
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def _aged(marker: Any, cutoff: float) -> bool:
    retired_at = marker.get("retired_at") if isinstance(marker, dict) else None
    return isinstance(retired_at, (int, float)) and not isinstance(retired_at, bool) and retired_at < cutoff


def prune_retired_tombstones(conn: psycopg.Connection, older_than: float = RETRY_HORIZON_S) -> None:
    """Reclaim what was retired more than ``older_than`` seconds ago: a terminal admission with its identity pointer and
    compacted result, and a sweep's (``expires``) retired-session marker or routing fence."""
    cutoff = time.time() - older_than
    for key, raw in conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s)", (ADMISSION_PREFIX,)).fetchall():
        row = _loads(raw)
        if not _aged(row, cutoff):
            continue
        identity = IDENTITY_PREFIX + _admission_fingerprint(row["target_session_id"], {"principal": row["principal_id"], "request": row["request_id"]})
        conn.execute("DELETE FROM state_meta WHERE key = ANY(%s)", ([key, RESULT_PREFIX + row["admission_id"], identity],))
    for prefix in (RETIRED_PREFIX, ROUTE_FENCE_PREFIX):
        for key, raw in conn.execute("SELECT key, value FROM state_meta WHERE starts_with(key, %s)", (prefix,)).fetchall():
            marker = _loads(raw)
            if isinstance(marker, dict) and marker.get("expires") and _aged(marker, cutoff):
                conn.execute("DELETE FROM state_meta WHERE key = %s", (key,))
