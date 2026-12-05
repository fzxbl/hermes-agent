"""A profile whose persistence backend does not register the hosted-room repositories (Postgres
declares the names for forward compatibility but serves none) must be excluded from the hosted-room
lifecycle, not drive the shared gateway's startup into a crash loop.

Regression: a `persistence.provider: postgres` profile served next to a sqlite profile made the
shared gateway raise ``AttributeError('PostgresStore' object has no attribute 'hosted_rooms')`` on
every boot, so the TUI never attached (endless "retrying").
"""
from types import SimpleNamespace

from gateway.session_hosted_service import _serves_hosted_rooms, hosted_room_authorities


def _authority(*, serves_rooms: bool):
    """A minimal authority whose store either exposes the ``hosted_rooms`` repository or does not,
    exactly as a backend that registered that repository (sqlite) versus one that did not (postgres)."""
    store = SimpleNamespace(hosted_rooms=object()) if serves_rooms else SimpleNamespace()
    return SimpleNamespace(persistence=store)


class _Registry:
    def __init__(self, authorities):
        self._authorities = authorities

    def serving(self):
        return list(self._authorities)


def test_serves_hosted_rooms_follows_repository_presence():
    assert _serves_hosted_rooms(_authority(serves_rooms=True)) is True
    assert _serves_hosted_rooms(_authority(serves_rooms=False)) is False


def test_hosted_room_authorities_excludes_a_backend_without_the_repository():
    supported = _authority(serves_rooms=True)
    unsupported = _authority(serves_rooms=False)
    runner = SimpleNamespace(session_authorities=_Registry([supported, unsupported]))

    selected = hosted_room_authorities(runner)

    assert selected == [supported]
    assert unsupported not in selected
