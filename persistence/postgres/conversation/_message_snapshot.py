"""One read generation for the message reads: inside ``read_snapshot`` every message read of the calling context runs on one
``REPEATABLE READ`` connection, so a write that commits meanwhile is not seen."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Iterator, Optional

import psycopg
from psycopg import IsolationLevel

from persistence.conversation.messages import ReadCheck

from .._backend import PostgresStore

__all__ = ["reader", "snapshot"]

_PINNED: ContextVar[Optional[tuple[PostgresStore, psycopg.Connection]]] = ContextVar("postgres_message_snapshot", default=None)


@contextmanager
def reader(store: PostgresStore) -> Iterator[psycopg.Connection]:
    """The connection a message read runs on: the pinned snapshot connection of this context when it serves ``store``, else a
    pooled connection for the one read."""
    pinned = _PINNED.get()
    if pinned is not None and pinned[0].serves_same_store(store):
        yield pinned[1]
        return
    with store.connection() as conn:
        yield conn


@contextmanager
def snapshot(store: PostgresStore) -> Iterator[ReadCheck]:
    """Pin the reads of this context to one generation. A nested block joins the outer one."""
    pinned = _PINNED.get()
    if pinned is not None and pinned[0].serves_same_store(store):
        yield ReadCheck(lambda: True, pinned=True)
        return
    with store.connection() as conn:
        conn.isolation_level = IsolationLevel.REPEATABLE_READ
        conn.execute("SELECT txid_current_snapshot()")  # the snapshot is taken by the first statement
        token = _PINNED.set((store, conn))
        try:
            yield ReadCheck(lambda: True, pinned=True)
        finally:
            _PINNED.reset(token)
            conn.rollback()
            conn.isolation_level = None
