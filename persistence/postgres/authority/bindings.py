"""``SessionBindingRepository`` on Postgres: local creation receipts, API bindings and the local lineage reads of the bound
profile's schema.

The repository class forwards each verb to the collaborator that owns it: ``bindings_reserve`` (``reserve``, ``end_idle``),
``bindings_api`` (the API binding), ``bindings_resets`` (compression adoption, the ``/new`` reset, the hand-off), ``bindings_history``
and ``bindings_reads``. Receipts are ``state_meta`` rows keyed by the session id: every composite write claims its receipt key with
``INSERT ... ON CONFLICT DO NOTHING RETURNING`` inside the transaction that writes the domain rows (receipted writes), so an exact
retry replays the stored result and a refusal leaves neither receipt nor rows. Flag columns are ``bigint``: values bind as ``int``.
"""

from __future__ import annotations

import inspect
from typing import Any

from .._backend import PostgresStore, register_repository
from . import admissions_rows as rows
from .bindings_api import ApiBindings
from .bindings_history import History
from .bindings_reads import Reads
from .bindings_reserve import Reserve
from .bindings_resets import Resets

__all__ = ["PostgresSessionBindingRepository"]

_OWNERS: dict[str, tuple[str, ...]] = {
    "_reserve": ("reserve", "end_idle"),
    "_api": ("bind_api", "api_binding", "declared_session"),
    "_resets": ("adopt_untracked_compression", "reset_target", "release_handed_off_receipts"),
    "_history": ("authorize_history", "history_binding"),
    "_reads": ("target_has_history", "receipt", "local_session_ids", "list_lineages", "binding_marks", "lineage_owner", "conversation_ids",
               "validate_lineage", "compression_adoptable", "restorable", "legacy_adoption_scan", "handoff_head", "boot_session_ids"),
}
_CLASSES: dict[str, type] = {"_reserve": Reserve, "_api": ApiBindings, "_resets": Resets, "_history": History, "_reads": Reads}


def _forward(owner: str, name: str) -> Any:
    def verb(self: PostgresSessionBindingRepository, *args: Any, **kwargs: Any) -> Any:
        with rows.refused():
            return getattr(getattr(self, owner), name)(*args, **kwargs)
    verb.__name__ = name
    verb.__signature__ = inspect.signature(getattr(_CLASSES[owner], name))  # type: ignore[attr-defined]  # callers read the parameters
    return verb


class PostgresSessionBindingRepository:
    """Local creation receipts, API bindings and the lineage reads of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._reserve = Reserve(store)
        self._api = ApiBindings(store)
        self._resets = Resets(store)
        self._history = History(store)
        self._reads = Reads(store)


for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresSessionBindingRepository, _name, _forward(_owner, _name))

register_repository("bindings", PostgresSessionBindingRepository)
