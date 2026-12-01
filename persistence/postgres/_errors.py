"""Postgres failures cross the repository boundary only as the contract's error family, through ``translated``.

``classify`` decides by SQLSTATE: a pinned full code wins, then the two-character class, then (only for a driver error
that carries no SQLSTATE, such as a refused connection) the exception type. A SQLSTATE the tables do not name is
permanent, so a caller never retries a failure that will repeat.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg_pool import PoolClosed

from persistence import DiskFull, PermanentStoreError, PersistenceError, StoreContention, TransientStoreError

__all__ = ["classify", "translated"]

# Full SQLSTATEs whose meaning is finer than their class.
_BY_SQLSTATE: dict[str, type[PersistenceError]] = {
    "40001": StoreContention,  # serialization_failure: the transaction lost a race, retry it
    "40P01": StoreContention,  # deadlock_detected: the server aborted this side, retry it
    "55P03": StoreContention,  # lock_not_available: NOWAIT / lock_timeout expired
    "53100": DiskFull,  # disk_full
}

# SQLSTATE classes that are a condition of the server or the link, not of the statement.
_BY_CLASS: dict[str, type[PersistenceError]] = {
    "08": TransientStoreError,  # connection_exception
    "53": TransientStoreError,  # insufficient_resources (memory, connection slots)
    "57": TransientStoreError,  # operator_intervention (admin shutdown, crash recovery, cancel)
}

# Driver errors raised before the server answers carry no SQLSTATE.
_BY_TYPE: tuple[tuple[type[BaseException], type[PersistenceError]], ...] = (
    (psycopg.OperationalError, TransientStoreError),
    (psycopg.InterfaceError, TransientStoreError),
)


def classify(exc: BaseException) -> type[PersistenceError]:
    """The contract error type for one driver failure."""
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate:
        return _BY_SQLSTATE.get(sqlstate) or _BY_CLASS.get(sqlstate[:2], PermanentStoreError)
    return next((kind for exc_type, kind in _BY_TYPE if isinstance(exc, exc_type)), PermanentStoreError)


@contextmanager
def translated() -> Iterator[None]:
    """Raise the driver's failures as the contract's error family, chaining the original."""
    try:
        yield
    except PoolClosed as exc:  # a handle used after its pool was closed under it (a profile delete, a reopen)
        raise PermanentStoreError(str(exc)) from exc
    except psycopg.Error as exc:
        raise classify(exc)(str(exc)) from exc
