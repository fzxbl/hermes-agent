"""``RoutingRepository`` on Postgres: the gateway routing index, the routing columns of the bound profile's ``sessions`` rows,
orphan repair, never-active pruning and the Telegram DM topic tables of the bound profile's schema.

The repository class forwards each verb to the collaborator that owns it: ``routing_index`` (the index, route retirement and
fences), ``routing_peers``, ``routing_orphans`` and ``routing_topics``. Every verb is one transaction on a pooled connection
(``prune_never_active`` is a read, the sessions delete, and a sweep of what the delete left). The index shares ``gateway_routing``
with the bindings repository, which writes its ``''`` scope rows through the same ``(scope, session_key)`` key.
"""

from __future__ import annotations

import inspect
from typing import Any

from persistence import SessionId
from persistence.core.artifacts import SessionArtifacts
from persistence.gateway.routing import NeverActivePrune

from .._backend import PostgresStore, register_repository
from .._errors import translated
from ..conversation._retirement import owned_lineage_ids
from .routing_index import Index, routes_for_sessions
from .routing_orphans import Orphans
from .routing_peers import Peers
from .routing_topics import Topics

__all__ = ["PostgresRoutingRepository"]

_CLASSES: dict[str, type] = {"_index": Index, "_peers": Peers, "_orphans": Orphans, "_topics": Topics}

# Each verb is a public method of its owner class; the names are read from the classes so a verb added to one is forwarded.
_OWNERS: dict[str, tuple[str, ...]] = {
    owner: tuple(name for name, member in vars(cls).items() if not name.startswith("_") and inspect.isfunction(member))
    for owner, cls in _CLASSES.items()
}


def _forward(owner: str, name: str) -> Any:
    def verb(self: PostgresRoutingRepository, *args: Any, **kwargs: Any) -> Any:
        return getattr(getattr(self, owner), name)(*args, **kwargs)
    verb.__name__ = name
    verb.__signature__ = inspect.signature(getattr(_CLASSES[owner], name))  # type: ignore[attr-defined]  # callers read the parameters
    return verb


class PostgresRoutingRepository:
    """Routing index, routing peers and topic state of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store
        self._index = Index(store)
        self._peers = Peers(store)
        self._orphans = Orphans(store)
        self._topics = Topics(store)

    def prune_never_active(
        self, *, older_than_days: float, artifacts: SessionArtifacts | None = None, media_root: str,
    ) -> NeverActivePrune:
        candidates = self.never_active_keyed_sessions(older_than_days=older_than_days)
        # A fresh local reset tip is its conversation's current target, not a never-active chat: the conversation holds the
        # earlier segments' history and the owner's queued work.
        with translated(), self._store.connection() as conn:
            ids = {str(row.session_id) for row in candidates if owned_lineage_ids(conn, str(row.session_id)) == [str(row.session_id)]}
            if not ids:
                return NeverActivePrune(0, 0, 0, (), ())
            # The delete retires the deleted rows' routing entries inside its own transaction, so count what pointed at the
            # candidates before it commits; the caller's sweep then only catches entries a concurrent writer re-added.
            routed_before = routes_for_sessions(conn, ids)
        outcome = self._store.sessions.delete_many([SessionId(sid) for sid in sorted(ids)], skip_guarded=True, media_root=media_root)
        if artifacts is not None:
            artifacts.remove_for(outcome.removed_ids)
        kept = {str(sid) for sid in outcome.skipped_guarded}
        routing_deleted = sum(1 for _, _, sid in routed_before if sid not in kept)
        return NeverActivePrune(outcome.deleted, routing_deleted, len(kept), tuple(sorted(ids - kept)), tuple(sorted(outcome.removed_ids)))


for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresRoutingRepository, _name, _forward(_owner, _name))

register_repository("routing", PostgresRoutingRepository)
