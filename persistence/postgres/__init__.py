"""Postgres backend for the persistence contracts (one schema per profile).

The package's public names load every public module under it on first use, so each repository
module's ``register_repository`` call runs before the first store handle is opened. Importing a
private module (``_backend``, ``_pool``, ``_errors``, ``_schema``) loads only what that module imports.

Modules:
- ``_backend``: the assembly (``PostgresBackend``, ``PostgresStore``, ``register_repository``).
- ``_pool``: the per-profile connection pool, schema-name sanitising and the DSN lookup.
- ``_errors``: SQLSTATE → contract error family translation (``translated``, ``classify``).
- ``_schema``: the DDL for the session/authority core and ``init_schema`` (idempotent, per profile schema).
"""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ._backend import (
        CAPABILITY_ATTRIBUTES, PostgresBackend, PostgresStore, register_repository,
    )

__all__ = [
    "CAPABILITY_ATTRIBUTES",
    "PostgresBackend",
    "PostgresStore",
    "register_repository",
]

_PACKAGE_DIR = Path(__file__).parent


def __getattr__(name: str) -> Any:
    if name not in __all__:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    for module in sorted(_PACKAGE_DIR.rglob("*.py")):
        parts = module.relative_to(_PACKAGE_DIR).with_suffix("").parts
        if not any(part.startswith("_") for part in parts):
            importlib.import_module(".".join((__name__, *parts)))
    from . import _backend

    for public in __all__:
        globals()[public] = getattr(_backend, public)
    return globals()[name]
