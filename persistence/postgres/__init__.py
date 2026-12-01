"""Postgres backend for the persistence contracts (one schema per profile).

Modules:
- ``_pool``: the per-profile connection pool, schema-name sanitising and the DSN lookup.
- ``_errors``: SQLSTATE → contract error family translation (``translated``, ``classify``).
- ``_schema``: the DDL for the session/authority core and ``init_schema`` (idempotent, per profile schema).
"""

from __future__ import annotations

__all__: list[str] = []
