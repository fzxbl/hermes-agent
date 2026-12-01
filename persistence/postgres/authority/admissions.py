"""``AdmissionRepository`` on Postgres: the bound profile's durable, fail-closed turn-admission ledger in ``session_admissions``.

The repository class forwards each verb to the collaborator that owns it: ``admissions_admit`` (``admit``, ``retired_replay``),
``admissions_writes`` (the lifecycle), ``admissions_reads`` and ``admissions_media``. Writers of one session serialize on the
session's advisory lock, so the FIFO, the unknown barrier and the identity dedup (the UNIQUE ``(principal, target, request)`` key)
hold across processes; sessions do not wait for one another. Flag and generation columns are ``bigint``: values bind as ``int``.
"""

from __future__ import annotations

from typing import Any

from .._backend import PostgresStore, register_repository
from . import admissions_rows as rows
from .admissions_admit import Admit
from .admissions_media import Media
from .admissions_reads import Reads
from .admissions_writes import Writes

__all__ = ["PostgresAdmissionRepository"]

_OWNERS: dict[str, tuple[str, ...]] = {
    "_admit": ("admit", "retired_replay"),
    "_writes": ("claim", "return_claim", "settle", "cancel", "steer", "revert_steer", "mark_unknown", "rehome_queued",
                "retarget_local_automation", "recover", "resolve_unknown"),
    "_reads": ("find", "match", "list", "get", "latest_admission", "settled_result", "pending_targets", "list_unknown", "has_pending",
               "ledger_busy", "webhook_ingress_payloads", "unfinalized_webhook_admissions", "terminal_ids", "api_compaction_candidates",
               "compact_api_payloads"),
    "_media": ("unheld_media", "history_mentions", "settled_media", "record_retired_media", "retired_candidates",
               "drop_retired_candidates"),
}


def _forward(owner: str, name: str) -> Any:
    def verb(self: PostgresAdmissionRepository, *args: Any, **kwargs: Any) -> Any:
        with rows.refused():
            return getattr(getattr(self, owner), name)(*args, **kwargs)
    verb.__name__ = name
    return verb


class PostgresAdmissionRepository:
    """The admission ledger of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._admit = Admit(store)
        self._writes = Writes(store)
        self._reads = Reads(store)
        self._media = Media(store)


for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresAdmissionRepository, _name, _forward(_owner, _name))

register_repository("admissions", PostgresAdmissionRepository)
