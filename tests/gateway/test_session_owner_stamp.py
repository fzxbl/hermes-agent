"""Every session row the gateway creates records its sender: ``sessions.user_id`` is never
back-filled, so the two side paths that create a row when the store's own create was lost
(route reservation, reset rotation) must stamp it at creation."""
from types import SimpleNamespace

import pytest


def plugin_source(*, user_id, chat_id, chat_type):
    # A bundled plugin platform stands in for Feishu, which core does not bundle.
    from gateway.config import Platform
    from gateway.session import SessionSource
    return SessionSource(platform=Platform("irc"), chat_id=chat_id, chat_type=chat_type,
                         user_id=user_id, user_id_alt="on_union_x")


async def authority_without_store_rows(tmp_path, monkeypatch):
    """A real authority over a real store whose own row INSERT is lost (as a failed SQLite write
    is: warned and left to the authority's fallback)."""
    from gateway import run
    from gateway.config import GatewayConfig
    from gateway.session import SessionStore
    from gateway.session_authority import initialize_session_authority

    monkeypatch.setattr(run, '_load_gateway_config', dict)
    monkeypatch.setattr(SessionStore, '_create_session_row', lambda *a, **k: None)
    store = SessionStore(tmp_path / 'sessions', GatewayConfig())
    runner = SimpleNamespace(session_store=store, _session_db=store.persistence,
                             adapters={}, _draining=False)
    return runner, await initialize_session_authority(runner, profile_id='fixture', instance_id='first')


@pytest.mark.asyncio
async def test_reserve_route_fallback_row_carries_sender(tmp_path, monkeypatch):
    _, authority = await authority_without_store_rows(tmp_path, monkeypatch)
    source = plugin_source(user_id="emp_1001", chat_id="oc_dm_1", chat_type="dm")
    sid, _route = authority._reserve_route(source)
    assert authority.persistence.sessions.get(sid).user_id == "emp_1001"


@pytest.mark.asyncio
async def test_reset_rotation_row_carries_sender(tmp_path, monkeypatch):
    from gateway.session_automation import reset_and_rehome_messages

    runner, authority = await authority_without_store_rows(tmp_path, monkeypatch)
    source = plugin_source(user_id="emp_1001", chat_id="oc_group_1", chat_type="group")
    old = authority.register(source)
    route = authority.sessions[old.session_id].route
    entry, release = await reset_and_rehome_messages(runner, route, old.session_id)
    release()
    assert entry.session_id != old.session_id
    assert authority.persistence.sessions.get(entry.session_id).user_id == "emp_1001"
