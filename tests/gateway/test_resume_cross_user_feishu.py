"""Cross-user /resume and /sessions denial for alt-keyed (Feishu-style) senders.

Feishu is a plugin, not a core ``Platform`` member, so the bundled plugin platform ``irc`` stands in
and ``user_id_alt`` is set to emulate Feishu's alt-keyed senders.  The service profile runs with
``group_sessions_per_user`` and ``thread_sessions_per_user`` on and no slash-command admins.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from gateway.config import Platform
from gateway.platforms.event import MessageEvent
from gateway.session import SessionSource, build_session_key
from tests.fixtures.storage_seed import seed_session
from tests.gateway.test_resume_command import _make_runner, _storage_handle

PLATFORM = Platform("irc")
GROUP = "oc_group_1"
DM_A, DM_B = "oc_dm_a", "oc_dm_b"
SID_A_GROUP, SID_A_DM = "sess_a_group", "sess_a_dm"
SID_B_GROUP, SID_B_DM = "sess_b_group", "sess_b_dm"
TITLE_B_GROUP, TITLE_B_DM = "Bravo group plan", "Bravo private plan"
CURRENT = "current_session_001"


def _source(user, chat_id, chat_type):
    return SessionSource(platform=PLATFORM, user_id=f"ou_{user}", user_id_alt=f"on_{user}",
                         chat_id=chat_id, chat_type=chat_type, user_name=user)


def _event(text, user="a", chat_id=DM_A, chat_type="dm"):
    return MessageEvent(text=text, source=_source(user, chat_id, chat_type))


def _runner_with_rows(tmp_path, event):
    db = _storage_handle(tmp_path)
    for sid, user, chat, ctype, title in (
        (SID_A_GROUP, "a", GROUP, "group", "Alpha group plan"),
        (SID_A_DM, "a", DM_A, "dm", "Alpha private plan"),
        (SID_B_GROUP, "b", GROUP, "group", TITLE_B_GROUP),
        (SID_B_DM, "b", DM_B, "dm", TITLE_B_DM),
    ):
        src = _source(user, chat, ctype)
        seed_session(db, sid, PLATFORM.value, session_key=build_session_key(
            src, group_sessions_per_user=True, thread_sessions_per_user=True),
            user_id=src.user_id, chat_id=chat, chat_type=ctype, title=title, end_reason="user_exit")
    runner = _make_runner(session_db=db, current_session_id=CURRENT, event=event)
    runner.config = SimpleNamespace(platforms={}, group_sessions_per_user=True,
                                    thread_sessions_per_user=True)
    runner._gateway_session_origin_for_id = lambda sid: None  # persisted-only rows
    return runner


def _assert_not_switched(runner):
    runner.session_store.switch_session.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("text", ["/sessions", "/sessions --all", "/sessions search Bravo", "/resume"])
async def test_sessions_lists_none_of_other_users_rows(tmp_path, text):
    event = _event(text)
    runner = _runner_with_rows(tmp_path, event)
    reply = await runner._handle_resume_command(event) if text.startswith("/resume") \
        else await runner._handle_sessions_command(event)
    for leaked in (SID_B_GROUP, SID_B_DM, TITLE_B_GROUP, TITLE_B_DM, "Bravo"):
        assert leaked not in reply


@pytest.mark.asyncio
@pytest.mark.parametrize("target", [SID_B_DM, SID_B_GROUP, TITLE_B_DM, TITLE_B_GROUP])
@pytest.mark.parametrize("where", [(DM_A, "dm"), (GROUP, "group")])
async def test_resume_other_users_session_denied(tmp_path, target, where):
    event = _event(f"/resume {target}", chat_id=where[0], chat_type=where[1])
    runner = _runner_with_rows(tmp_path, event)
    reply = await runner._handle_resume_command(event)
    assert "Resumed" not in reply and "Bravo" not in reply.replace(target, "")
    _assert_not_switched(runner)


@pytest.mark.asyncio
async def test_resume_own_dm_session_allowed(tmp_path):
    event = _event(f"/resume {SID_A_DM}")
    runner = _runner_with_rows(tmp_path, event)
    reply = await runner._handle_resume_command(event)
    assert "Alpha private plan" in reply
    runner.session_store.switch_session.assert_called_once()
    assert runner.session_store.switch_session.call_args.args[1] == SID_A_DM
