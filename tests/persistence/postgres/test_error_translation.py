"""psycopg failures cross the repository boundary only as the contract's error family.

Exceptions are built in-process with a given SQLSTATE; no live Postgres is needed.
"""

from __future__ import annotations

import psycopg
import pytest
from psycopg import errors as pgerr

from persistence import (
    DiskFull, PermanentStoreError, PersistenceError, StoreContention, TransientStoreError,
)
from persistence.postgres._errors import classify, translated


def _with_sqlstate(sqlstate: str) -> psycopg.Error:
    return pgerr.lookup(sqlstate)("boom")


@pytest.mark.parametrize(
    ("sqlstate", "expected"),
    [
        ("40001", StoreContention),  # serialization_failure
        ("40P01", StoreContention),  # deadlock_detected
        ("55P03", StoreContention),  # lock_not_available
        ("53100", DiskFull),  # disk_full
        ("08006", TransientStoreError),  # connection_failure
        ("08001", TransientStoreError),  # sqlclient_unable_to_establish_sqlconnection
        ("57P01", TransientStoreError),  # admin_shutdown
        ("53300", TransientStoreError),  # too_many_connections
        ("23505", PermanentStoreError),  # unique_violation
        ("42P01", PermanentStoreError),  # undefined_table
        ("55000", PermanentStoreError),  # OperationalError subclass with a permanent state
    ],
)
def test_sqlstate_maps_to_contract_error(sqlstate, expected):
    assert classify(_with_sqlstate(sqlstate)) is expected


def test_connection_failure_without_sqlstate_is_transient():
    assert classify(psycopg.OperationalError("connection refused")) is TransientStoreError


def test_unknown_error_is_permanent():
    assert classify(psycopg.ProgrammingError("bad")) is PermanentStoreError
    assert classify(ValueError("not a driver error")) is PermanentStoreError


def test_contention_and_disk_full_stay_transient_subtypes():
    assert issubclass(StoreContention, TransientStoreError)
    assert issubclass(DiskFull, TransientStoreError)


def test_translated_reraises_as_contract_error_chaining_the_original():
    original = _with_sqlstate("40001")
    with pytest.raises(StoreContention) as info, translated():
        raise original
    assert info.value.__cause__ is original
    assert "boom" in str(info.value)


def test_translated_passes_through_non_driver_errors_and_success():
    with translated():
        pass
    with pytest.raises(ValueError), translated():
        raise ValueError("programmer error")


def test_translated_does_not_rewrap_contract_errors():
    original = StoreContention("already translated")
    with pytest.raises(PersistenceError) as info, translated():
        raise original
    assert info.value is original
