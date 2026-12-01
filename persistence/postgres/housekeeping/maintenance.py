"""``SessionMaintenance`` on Postgres: the prune, sweep and idle-archive verbs, the logical export and import, the backend
heartbeats and the read-only probes, each one transaction or read through the bound store.

The verbs live with the collaborator that owns them (``prune``, ``portability``, ``probes``); this class forwards to it.
"""

from __future__ import annotations

from typing import Any

from .._backend import PostgresStore, register_repository
from .portability import Portability
from .probes import Probes
from .prune import PruneVerbs

__all__ = ["PostgresSessionMaintenance"]

_OWNERS = {
    "_prune": (
        "prune_sessions", "prune_empty_ghost_sessions", "sweep_orphaned_sessions", "list_prune_candidates", "count_prune_matches",
        "count_open_prune_matches", "prune_reclaim_estimate", "list_idle_archive_candidates", "auto_archive_lineage"),
    "_portability": (
        "export_session", "export_session_lineage", "export_all", "import_sessions", "find_foreign_import", "import_foreign_history"),
    "_probes": (
        "register_backend_heartbeat", "clear_backend_heartbeat", "assert_export_safe", "session_projection_digest",
        "retained_tree_is_live", "tree_served_sessions"),
}


def _forward(owner: str, name: str) -> Any:
    def verb(self: PostgresSessionMaintenance, *args: Any, **kwargs: Any) -> Any:
        return getattr(getattr(self, owner), name)(*args, **kwargs)
    verb.__name__ = name
    return verb


class PostgresSessionMaintenance:
    """Maintenance verbs on the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._prune = PruneVerbs(store)
        self._portability = Portability(store)
        self._probes = Probes(store)


for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresSessionMaintenance, _name, _forward(_owner, _name))

register_repository("maintenance", PostgresSessionMaintenance)
