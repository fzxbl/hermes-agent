"""``SessionRuntimeRepository`` on Postgres: the store-wide authority epoch and the session-revision and execution-generation fences.

The repository class forwards each verb to the collaborator that owns it: ``runtime_mutation`` (``prepare_mutation``, ``mutate``),
``runtime_picks`` (the deferred slot, the chat picks, the policy refresh, ``policy_picks``) and ``runtime_meta`` (the epoch, the
viewer closes, the retirement reads, the ledger-gated ends, ``delete_footprint``). Each fence is a conditional write whose
empty ``RETURNING`` is the contract's ``FenceStale``; fences and flags are ``bigint`` columns, so values bind as ``int``, never ``bool``.
"""

from __future__ import annotations

import inspect
from typing import Any

from .._backend import PostgresStore, register_repository
from . import admissions_rows as rows
from .runtime_meta import RuntimeMeta
from .runtime_mutation import Mutation
from .runtime_picks import Picks

__all__ = ["PostgresSessionRuntimeRepository"]

_OWNERS: dict[str, tuple[str, ...]] = {
    "_mutation": ("prepare_mutation", "mutate"),
    "_picks": ("defer_model_pick", "deferred_pick", "forget_deferred_pick", "mark_deferred_pick_asked", "replace_deferred_pick",
               "prepare_chat_pick", "commit_chat_pick", "commit_refreshed_policy", "policy_picks"),
    "_meta": ("begin_epoch", "current_epoch", "has_mutation_receipt", "store_viewer_close", "forget_viewer_close", "viewer_close",
              "viewer_closes", "retired_session", "first_generation", "expiring_retirements", "pending_ledger_status",
              "end_unless_ledger_busy", "end_after_settlement", "delete_footprint"),
}


_CLASSES: dict[str, type] = {"_mutation": Mutation, "_picks": Picks, "_meta": RuntimeMeta}


def _forward(owner: str, name: str) -> Any:
    def verb(self: PostgresSessionRuntimeRepository, *args: Any, **kwargs: Any) -> Any:
        with rows.refused():
            return getattr(getattr(self, owner), name)(*args, **kwargs)
    verb.__name__ = name
    verb.__signature__ = inspect.signature(getattr(_CLASSES[owner], name))  # type: ignore[attr-defined]  # callers read the parameters (``owner`` has no default)
    return verb


class PostgresSessionRuntimeRepository:
    """The runtime authority of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._mutation = Mutation(store)
        self._picks = Picks(store)
        self._meta = RuntimeMeta(store)


for _owner, _names in _OWNERS.items():
    for _name in _names:
        setattr(PostgresSessionRuntimeRepository, _name, _forward(_owner, _name))

register_repository("runtime", PostgresSessionRuntimeRepository)
