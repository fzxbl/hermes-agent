"""Telegram DM topic mode and topic bindings of the Postgres ``RoutingRepository``.

Rows are keyed by the ROUTED profile (``profile_name``, normalized by ``normalize_topic_profile_name``), a label inside the
bound schema. The tables are part of the schema; ``prepare_topic_storage`` stamps the topic schema version, and every write
verb runs it first in its own transaction. A bind and a mode change hold the advisory lock of the chat they touch, and a
bind also the one of its session, so the "last binding gone disables the mode" step and the one-binding-per-session rule
cannot interleave with another writer.
"""

from __future__ import annotations

import time
from typing import Optional

import psycopg

from persistence import SessionRowMissing
from persistence.gateway.routing import TOPIC_SCHEMA_META_KEY, TopicAlreadyLinked, TopicBinding, normalize_topic_profile_name

from .._backend import PostgresStore
from .._errors import translated
from ..conversation._common import lock_ids, rows

__all__ = ["Topics"]

_BINDING_COLUMNS = "profile_name, chat_id, thread_id, user_id, session_key, session_id, managed_mode, linked_at, updated_at"
_BINDING_SQL = f"SELECT {_BINDING_COLUMNS} FROM telegram_dm_topic_bindings WHERE "
_UPSERT_META = "INSERT INTO state_meta (key, value) VALUES (%s, '3') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"


def _flag(value: Optional[bool]) -> Optional[int]:
    return None if value is None else (1 if value else 0)


def _chat_lock(profile_name: str, chat_id: str) -> str:
    return f"telegram-dm-topic:{profile_name}:{chat_id}"


def _binding(row: Optional[dict]) -> Optional[TopicBinding]:
    return TopicBinding(**row) if row else None


class Topics:
    """Topic mode and bindings of the bound profile's schema."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def _read(self, sql: str, params: tuple) -> list[dict]:
        with translated(), self._store.connection() as conn:
            return rows(conn, sql, params)

    def prepare_topic_storage(self) -> None:
        with translated(), self._store.connection() as conn:
            conn.execute(_UPSERT_META, (TOPIC_SCHEMA_META_KEY,))

    def enable_topic_mode(
        self, *, chat_id: str, user_id: str, profile_name: str = "default", has_topics_enabled: bool | None = None,
        allows_users_to_create_topics: bool | None = None,
    ) -> None:
        self.prepare_topic_storage()
        now = time.time()
        profile_name = normalize_topic_profile_name(profile_name)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [_chat_lock(profile_name, str(chat_id))])
            conn.execute(
                "INSERT INTO telegram_dm_topic_mode (profile_name, chat_id, user_id, enabled, activated_at, updated_at, "
                "has_topics_enabled, allows_users_to_create_topics, capability_checked_at) VALUES (%s, %s, %s, 1, %s, %s, %s, %s, %s) "
                "ON CONFLICT (profile_name, chat_id) DO UPDATE SET user_id = EXCLUDED.user_id, enabled = 1, "
                "updated_at = EXCLUDED.updated_at, has_topics_enabled = EXCLUDED.has_topics_enabled, "
                "allows_users_to_create_topics = EXCLUDED.allows_users_to_create_topics, "
                "capability_checked_at = EXCLUDED.capability_checked_at",
                (profile_name, str(chat_id), str(user_id), now, now, _flag(has_topics_enabled),
                 _flag(allows_users_to_create_topics), now))

    def disable_topic_mode(self, *, chat_id: str, profile_name: str = "default", clear_bindings: bool = True) -> None:
        profile_name = normalize_topic_profile_name(profile_name)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [_chat_lock(profile_name, str(chat_id))])
            conn.execute("UPDATE telegram_dm_topic_mode SET enabled = 0, updated_at = %s WHERE profile_name = %s AND chat_id = %s",
                         (time.time(), profile_name, str(chat_id)))
            if clear_bindings:
                conn.execute("DELETE FROM telegram_dm_topic_bindings WHERE profile_name = %s AND chat_id = %s",
                             (profile_name, str(chat_id)))

    def delete_topic_binding(self, *, chat_id: str, thread_id: str, profile_name: str = "default") -> int:
        chat_id, thread_id = str(chat_id), str(thread_id)
        profile_name = normalize_topic_profile_name(profile_name)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [_chat_lock(profile_name, chat_id)])
            deleted = conn.execute(
                "DELETE FROM telegram_dm_topic_bindings WHERE profile_name = %s AND chat_id = %s AND thread_id = %s",
                (profile_name, chat_id, thread_id)).rowcount or 0
            # Last binding gone: disable topic mode in the same transaction (no read-after-prune race).
            if deleted and conn.execute("SELECT 1 FROM telegram_dm_topic_bindings WHERE profile_name = %s AND chat_id = %s LIMIT 1",
                                        (profile_name, chat_id)).fetchone() is None:
                conn.execute("UPDATE telegram_dm_topic_mode SET enabled = 0, updated_at = %s WHERE profile_name = %s AND chat_id = %s",
                             (time.time(), profile_name, chat_id))
            return deleted

    def bind_topic(
        self, *, chat_id: str, thread_id: str, user_id: str, session_key: str, session_id: str,
        managed_mode: str = "auto", profile_name: str = "default", expected_session_id: str | None = None,
        move_session: bool = False,
    ) -> bool:
        self.prepare_topic_storage()
        now = time.time()
        chat_id, thread_id, user_id = str(chat_id), str(thread_id), str(user_id)
        session_key, session_id = str(session_key), str(session_id)
        profile_name = normalize_topic_profile_name(profile_name)
        with translated(), self._store.connection() as conn:
            lock_ids(conn, [session_id, _chat_lock(profile_name, chat_id)])
            if expected_session_id is not None:
                current = conn.execute(
                    "SELECT session_id FROM telegram_dm_topic_bindings WHERE profile_name = %s AND chat_id = %s AND thread_id = %s",
                    (profile_name, chat_id, thread_id)).fetchone()
                if current is None or str(current[0]) != str(expected_session_id):
                    return False
            self._release_session(conn, session_id, (profile_name, chat_id, thread_id), move_session)
            # The binding's session_id references sessions(id): a missing row is the caller's to recreate. FOR SHARE keeps a
            # concurrent delete from removing the row between this check and the insert.
            if conn.execute("SELECT 1 FROM sessions WHERE id = %s FOR SHARE", (session_id,)).fetchone() is None:
                raise SessionRowMissing(session_id)
            conn.execute(
                f"INSERT INTO telegram_dm_topic_bindings ({_BINDING_COLUMNS}) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (profile_name, chat_id, thread_id) DO UPDATE SET user_id = EXCLUDED.user_id, "
                "session_key = EXCLUDED.session_key, session_id = EXCLUDED.session_id, managed_mode = EXCLUDED.managed_mode, "
                "updated_at = EXCLUDED.updated_at",
                (profile_name, chat_id, thread_id, user_id, session_key, session_id, managed_mode, now, now))
            return True

    @staticmethod
    def _release_session(conn: psycopg.Connection, session_id: str, topic: tuple[str, str, str], move_session: bool) -> None:
        """A session binds to one topic: bound elsewhere it is refused, or (``move_session``, same profile) freed from there."""
        linked = conn.execute(
            "SELECT profile_name, chat_id, thread_id FROM telegram_dm_topic_bindings WHERE session_id = %s", (session_id,)).fetchone()
        if linked is None or tuple(str(part) for part in linked) == topic:
            return
        if not move_session or str(linked[0]) != topic[0]:  # never across profiles
            raise TopicAlreadyLinked(session_id)
        conn.execute("DELETE FROM telegram_dm_topic_bindings WHERE session_id = %s", (session_id,))

    def is_topic_mode_enabled(self, *, chat_id: str, user_id: str, profile_name: str = "default") -> bool:
        found = self._read("SELECT enabled FROM telegram_dm_topic_mode WHERE profile_name = %s AND chat_id = %s AND user_id = %s",
                           (normalize_topic_profile_name(profile_name), str(chat_id), str(user_id)))
        return bool(found[0]["enabled"]) if found else False

    def get_topic_binding(self, *, chat_id: str, thread_id: str, profile_name: str = "default") -> TopicBinding | None:
        found = self._read(_BINDING_SQL + "profile_name = %s AND chat_id = %s AND thread_id = %s",
                           (normalize_topic_profile_name(profile_name), str(chat_id), str(thread_id)))
        return _binding(found[0] if found else None)

    def list_topic_bindings_for_chat(self, *, chat_id: str, profile_name: str = "default") -> tuple[TopicBinding, ...]:
        found = self._read(_BINDING_SQL + "profile_name = %s AND chat_id = %s ORDER BY updated_at DESC, thread_id",
                           (normalize_topic_profile_name(profile_name), str(chat_id)))
        return tuple(TopicBinding(**row) for row in found)

    def get_topic_binding_for_session(self, *, session_id: str) -> TopicBinding | None:
        found = self._read(_BINDING_SQL + "session_id = %s", (str(session_id),))
        return _binding(found[0] if found else None)

    def is_session_linked_to_topic(self, *, session_id: str) -> bool:
        return bool(self._read("SELECT 1 AS linked FROM telegram_dm_topic_bindings WHERE session_id = %s LIMIT 1", (str(session_id),)))
