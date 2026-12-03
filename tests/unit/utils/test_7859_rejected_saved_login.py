"""#7859: a saved MCP login whose cached token the server refused (401) is rechecked past the cache.

The run-time 401 used to become a generic "needs a sign-in". Now `recheck_rejected_login` finds the toolkit's saved
login, refreshes it with `fresh=True` and returns the state with its run reason: expired switches the triggers off.
Also covers the token-cache follow-ups: an expired login drops its cached token, and a fresh check never accepts
the stale token while another caller holds the refresh lock.
"""
from types import SimpleNamespace

import pytest

from unit.utils.test_7401_connections import FakeRedis, OWNER, env  # noqa: F401 -- `env` is a fixture
from unit.utils.test_7401_connections import remote_mcp, save_mcp_login


class Refused(ValueError):
    def __init__(self, error):
        super().__init__(error)
        self.error, self.status = error, 200


SIGN_IN = {"type": "mcp_authorization_required", "toolkit_name": "Remote",
           "server_url": "https://mcp.example.com/mcp"}


def _schedule(schedule_id=9):
    return SimpleNamespace(id=schedule_id, application_id=5, created_by=OWNER, version_id=7)


@pytest.fixture
def mcp_env(env, monkeypatch):
    env.cleared = []
    rpc = SimpleNamespace(configurations_get_stored_login=lambda **k: env.stored.get(k["configuration_uuid"]),
                          configurations_save_stored_login=lambda **k: env.cleared.append(k) or True)
    env.rpc = rpc
    monkeypatch.setattr(env.prerun, "rpc_tools",
                        SimpleNamespace(RpcMixin=lambda: SimpleNamespace(rpc=SimpleNamespace(timeout=lambda s: rpc))))
    env.expanded = {"tools": [remote_mcp()]}
    save_mcp_login(env)
    # A run cached a token before the revoke; a plain run would keep reading it for hours
    env.prerun.check_stored_login(34, OWNER, "mcp_login_configuration", "uuid-m")
    env.refreshes.clear()
    return env


def test_a_revoked_login_switches_the_triggers_off_and_names_the_credential(mcp_env):
    mcp_env.refresh_error = Refused("bad_refresh_token")

    state, reason = mcp_env.prerun.recheck_rejected_login(34, _schedule(), 7, SIGN_IN)

    assert state == "expired"
    assert isinstance(reason, mcp_env.prerun.LoginLost) and "bot" in reason
    assert mcp_env.refreshes == ["rt-uuid-m"]  # the cached token was looked past
    assert [args[2] for args in mcp_env.switched] == ["uuid-m"]
    assert not [key for key in mcp_env.redis.data if key.startswith("oauth:stored:at:")]  # dead token dropped
    # The dead refresh token is cleared, pinned to itself, so the MCP bar shows "Login"
    assert mcp_env.cleared == [{"project_id": 34, "configuration_uuid": "uuid-m", "expected_type": "mcp_login",
                                "fields": {"refresh_token": None}, "expected_refresh_token": "rt-uuid-m"}]


def test_a_login_that_still_refreshes_renews_the_token(mcp_env):
    state, reason = mcp_env.prerun.recheck_rejected_login(34, _schedule(), 7, SIGN_IN)

    assert (state, reason) == ("ok", mcp_env.prerun.SAVED_LOGIN_RENEWED)
    assert mcp_env.refreshes == ["rt-uuid-m"] and mcp_env.switched == [] and mcp_env.cleared == []


def test_a_transient_refresh_error_keeps_the_triggers_on(mcp_env):
    mcp_env.refresh_error = RuntimeError("timeout")

    state, reason = mcp_env.prerun.recheck_rejected_login(34, _schedule(), 7, SIGN_IN)

    assert (state, reason) == ("transient", mcp_env.prerun.LOGIN_TRANSIENT_TEXT)
    assert mcp_env.switched == [] and mcp_env.cleared == []  # a blip never removes a login


def test_a_test_run_reports_the_expired_login_without_a_switch_off(mcp_env):
    mcp_env.refresh_error = Refused("bad_refresh_token")

    state, reason = mcp_env.prerun.recheck_rejected_login(34, _schedule(None), 7, SIGN_IN)

    assert (state, reason) == ("expired", mcp_env.prerun.LOGIN_EXPIRED_TEXT)
    assert mcp_env.switched == []


def test_a_browser_only_toolkit_is_left_as_today(env):
    env.expanded = {"tools": [remote_mcp(with_login=False)]}

    assert env.prerun.recheck_rejected_login(34, _schedule(), 7, SIGN_IN) == (None, "")
    assert env.refreshes == []


def test_another_toolkit_that_asked_to_sign_in_does_not_match(mcp_env):
    other = {"toolkit_name": "Jira", "server_url": "https://jira.example.com/mcp"}

    assert mcp_env.prerun.recheck_rejected_login(34, _schedule(), 7, other) == (None, "")
    assert mcp_env.refreshes == []


def test_the_toolkit_matches_by_name_when_the_interrupt_has_no_url(mcp_env):
    state, _ = mcp_env.prerun.recheck_rejected_login(34, _schedule(), 7, {"toolkit_name": "Remote"})

    assert state == "ok"


# --- get_access_token: a fresh check waiting on the lock never takes the stale token -------------------------------

def test_a_fresh_check_waiting_on_a_lock_does_not_return_the_stale_token(mcp_env):
    tokens = __import__("sys").modules["plugins.elitea_core.utils.stored_oauth_tokens"]
    [cache_key] = [key for key in mcp_env.redis.data if key.startswith("oauth:stored:at:")]
    mcp_env.redis.data[cache_key.replace("oauth:stored:at:", tokens.LOCK_PREFIX)] = "1"  # another caller refreshes
    config = {**mcp_env.stored["uuid-m"]}
    login = tokens.LOGIN_RESOLVERS["mcp_login_configuration"](config)

    token = tokens.get_access_token(mcp_env.redis, config, login, lambda **k: pytest.fail("lock is held"),
                                    sleep=lambda s: None, fresh=True)

    assert token is None  # transient, not the cached token the server just refused


def test_a_failed_clear_still_reports_the_login_expired(mcp_env):
    mcp_env.refresh_error = Refused("bad_refresh_token")

    def broken(**kwargs):
        raise RuntimeError("rpc down")

    mcp_env.rpc.configurations_save_stored_login = broken

    state, _ = mcp_env.prerun.recheck_rejected_login(34, _schedule(), 7, SIGN_IN)

    assert state == "expired" and len(mcp_env.switched) == 1
