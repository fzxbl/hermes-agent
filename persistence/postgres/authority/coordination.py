"""``CoordinationRepository`` on Postgres: the compression lock, the turn lease, the hygiene streak, session handoffs, the
delegation ledger with its subagent records, and the delivery-obligation ledger of the bound profile's schema.

The repository class forwards each verb to the collaborator that owns it: ``coordination_leases`` (the lease verbs and the hygiene
streak), ``coordination_handoffs``, ``coordination_delegations``, ``coordination_subagents`` and ``coordination_obligations``. Every
verb is one transaction on a pooled connection. A claim is a conditional write whose row count (or empty ``RETURNING``) is its
answer, so racing claimants of one key partition into one winner in one process or many.
"""

from __future__ import annotations

import inspect
from typing import Any

from .._backend import PostgresStore, register_repository
from .coordination_delegations import Delegations
from .coordination_handoffs import Handoffs
from .coordination_leases import Leases
from .coordination_obligations import Obligations
from .coordination_subagents import Subagents

__all__ = ["PostgresCoordinationRepository"]

_CLASSES: dict[str, type] = {"_leases": Leases, "_handoffs": Handoffs, "_delegations": Delegations, "_subagents": Subagents, "_obligations": Obligations}

# Each verb is a public method of its owner class; the names are read from the classes so a verb added to one is forwarded.
_OWNERS: dict[str, tuple[str, ...]] = {
    owner: tuple(name for name, member in vars(cls).items() if not name.startswith("_") and inspect.isfunction(member))
    for owner, cls in _CLASSES.items()
}


def _forward(owner: str, name: str) -> Any:
    def verb(self: PostgresCoordinationRepository, *args: Any, **kwargs: Any) -> Any:
        return getattr(getattr(self, owner), name)(*args, **kwargs)
    verb.__name__ = name
    verb.__signature__ = inspect.signature(getattr(_CLASSES[owner], name))  # type: ignore[attr-defined]  # callers read the parameters
    return verb


class PostgresCoordinationRepository:
    """Leases, handoffs and the two ledgers of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._leases = Leases(store)
        self._handoffs = Handoffs(store)
        self._delegations = Delegations(store)
        self._subagents = Subagents(store)
        self._obligations = Obligations(store)


for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresCoordinationRepository, _name, _forward(_owner, _name))

register_repository("coordination", PostgresCoordinationRepository)
