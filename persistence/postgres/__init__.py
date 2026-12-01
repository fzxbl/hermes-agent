"""Postgres backend for the persistence contracts (one schema per profile).

Modules:
- ``_pool``: the per-profile connection pool, schema-name sanitising and the DSN lookup.
"""

from __future__ import annotations

__all__: list[str] = []
