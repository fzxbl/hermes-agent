"""schema_for_profile turns a profile into a safe Postgres schema name."""

from __future__ import annotations

import pytest

from persistence import ProfileScope
from persistence.postgres._pool import schema_for_profile


def _scope(tmp_path, name: str) -> ProfileScope:
    return ProfileScope(profile_dir=tmp_path / name, name=name)


def test_derives_from_profile_name(tmp_path):
    assert schema_for_profile(_scope(tmp_path, "ops"), None) == "hermes_ops"


def test_configured_name_wins(tmp_path):
    assert schema_for_profile(_scope(tmp_path, "ops"), "Team_A") == "team_a"


@pytest.mark.parametrize("bad", ['a"; drop schema x --', "", "x" * 64, "has space", "1abc", "semi;colon"])
def test_rejects_unsafe_configured_name(tmp_path, bad):
    with pytest.raises(ValueError):
        schema_for_profile(_scope(tmp_path, "ops"), bad)


def test_rejects_unsafe_derived_name(tmp_path):
    with pytest.raises(ValueError):
        schema_for_profile(_scope(tmp_path, 'a"; drop schema x --'), None)


def test_rejects_overlong_derived_name(tmp_path):
    with pytest.raises(ValueError):
        schema_for_profile(_scope(tmp_path, "p" * 80), None)


@pytest.mark.parametrize("reserved", ["public", "PUBLIC", "information_schema", "pg_catalog", "pg_anything"])
def test_rejects_reserved_schema_names(tmp_path, reserved):
    with pytest.raises(ValueError):
        schema_for_profile(_scope(tmp_path, "ops"), reserved)
