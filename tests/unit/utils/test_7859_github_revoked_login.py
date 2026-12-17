"""#7859: a GitHub saved MCP login revoked at GitHub is classified as expired.

GitHub answers a refused refresh with HTTP 200 and an `error` body (`bad_refresh_token`,
`incorrect_client_credentials`). `mcp_oauth.refresh_token` now raises on it, both codes count as expired, and the
Connections check refreshes past the cached access token so the revoke shows at once.
"""
import logging
import sys
import types
from types import SimpleNamespace

import pytest
from fixtures.helpers import load_module_with_stubs
from unit._tool_spend_loader import load

from unit.utils.test_7401_connections import (  # noqa: F401 -- `env` is a fixture
    FakeRedis, OWNER, env, outlook,
)

import pathlib

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[3]
UTILS = "plugins.elitea_core.utils"


# --- refresh_token: a 2xx body with an `error` is a refused refresh --------------------------------------------------

class Response:
    def __init__(self, status, body):
        self.status_code, self._body, self.text = status, body, str(body)
        self.ok = 200 <= status < 300

    def json(self):
        return self._body


@pytest.fixture
def oauth(monkeypatch):
    for name in ("plugins", "plugins.elitea_core", UTILS):
        module = sys.modules.get(name) or types.ModuleType(name)
        module.__path__ = []
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setitem(sys.modules, "pylon.core.tools", SimpleNamespace(log=logging.getLogger("t7859")))
    monkeypatch.setitem(sys.modules, f"{UTILS}.entra_host", SimpleNamespace(is_entra_authority_url=lambda url: False))
    module = load_module_with_stubs(PLUGIN_ROOT / "utils/mcp_oauth.py", f"{UTILS}.mcp_oauth")
    state = SimpleNamespace(response=None)
    monkeypatch.setattr(module.requests, "post", lambda *a, **k: state.response)
    state.refresh = lambda: module.refresh_token(token_endpoint="https://github.com/login/oauth/access_token",
                                                 refresh_token_value="ghr_x", client_id="c", client_secret="s")
    state.module = module
    return state


@pytest.mark.parametrize("error", ["bad_refresh_token", "incorrect_client_credentials"])
def test_github_200_with_an_error_body_raises_with_its_code(oauth, error):
    oauth.response = Response(200, {"error": error, "error_description": "The refresh token passed is incorrect"})
    with pytest.raises(oauth.module.TokenRefreshError) as raised:
        oauth.refresh()
    assert (raised.value.error, raised.value.status) == (error, 200)


def test_a_200_token_response_is_returned_as_before(oauth):
    oauth.response = Response(200, {"access_token": "ghu_new", "refresh_token": "ghr_new", "expires_in": 28800})
    assert oauth.refresh()["access_token"] == "ghu_new"


def test_a_4xx_error_still_raises_as_before(oauth):
    oauth.response = Response(400, {"error": "invalid_grant"})
    with pytest.raises(oauth.module.TokenRefreshError) as raised:
        oauth.refresh()
    assert (raised.value.error, raised.value.status) == ("invalid_grant", 400)


# --- get_access_token: the GitHub codes are expired, `fresh` skips the cache ----------------------------------------

class GithubRefused(ValueError):
    def __init__(self, error):
        super().__init__(f"Token refresh failed: {error}")
        self.error, self.status = error, 200


@pytest.fixture
def tokens(monkeypatch):
    monkeypatch.setitem(sys.modules, "pylon.core.tools", SimpleNamespace(log=logging.getLogger("t7859")))
    return load_module_with_stubs(PLUGIN_ROOT / "utils/stored_oauth_tokens.py", "stored_oauth_tokens_7859")


def _outlook_config():
    return {"configuration_uuid": "uuid-o", "oauth_discovery_endpoint": "https://login.microsoftonline.com/tenant-1",
            "client_id": "c", "client_secret": "s", "refresh_token": "rt", "scopes": ["Mail.Read"]}


@pytest.mark.parametrize("error", ["bad_refresh_token", "incorrect_client_credentials"])
def test_github_refusal_codes_raise_stored_login_expired(tokens, error):
    config = _outlook_config()

    def refused(**kwargs):
        raise GithubRefused(error)

    with pytest.raises(tokens.StoredLoginExpired) as raised:
        tokens.get_access_token(FakeRedis(), config, tokens._graph_login(config), refused)
    assert raised.value.error == error


def test_fresh_skips_the_cached_token_and_refreshes(tokens):
    config, redis, calls = _outlook_config(), FakeRedis(), []

    def refresh(**kwargs):
        calls.append(kwargs["refresh_token_value"])
        return {"access_token": f"at-{len(calls)}", "expires_in": 3600}

    login = tokens._graph_login(config)
    assert tokens.get_access_token(redis, config, login, refresh) == "at-1"
    assert tokens.get_access_token(redis, config, login, refresh) == "at-1"  # cached, as before
    assert tokens.get_access_token(redis, config, login, refresh, fresh=True) == "at-2"
    assert calls == ["rt", "rt"]
    assert tokens.get_access_token(redis, config, login, refresh) == "at-2"  # the fresh token is the cached one now


def test_fresh_on_a_revoked_login_raises_although_a_token_is_cached(tokens):
    config, redis = _outlook_config(), FakeRedis()
    login = tokens._graph_login(config)
    tokens.get_access_token(redis, config, login, lambda **k: {"access_token": "at-1", "expires_in": 3600})

    def refused(**kwargs):
        raise GithubRefused("bad_refresh_token")

    assert tokens.get_access_token(redis, config, login, refused) == "at-1"  # a run still reads the cache
    with pytest.raises(tokens.StoredLoginExpired):
        tokens.get_access_token(redis, config, login, refused, fresh=True)


# --- the Connections check refreshes past the cache; the pre-run check of a run does not ---------------------------

def test_the_connections_check_sees_a_revoke_while_a_token_is_cached(env):
    env.expanded = {"tools": [outlook()]}
    env.save_login("uuid-o")
    assert env.check()["rows"][0]["status"] == "ok"
    env.refresh_error = GithubRefused("bad_refresh_token")  # revoked at the provider; the token is still cached

    [row] = env.check()["rows"]

    assert (row["status"], row["login"]) == ("sign_in_required", "expired")
    assert env.refreshes == ["rt-uuid-o", "rt-uuid-o"]


def test_a_version_save_still_makes_no_token_call(env):
    env.expanded = {"tools": [outlook()]}
    env.save_login("uuid-o")
    env.check(refresh=False)
    assert env.refreshes == []


def test_the_pre_run_check_of_a_run_reuses_the_cached_token(env):
    env.expanded = {"tools": [outlook()]}
    env.save_login("uuid-o")
    env.check()
    state = env.prerun.check_stored_login(34, OWNER, "outlook_configuration", "uuid-o")
    assert state == "ok" and env.refreshes == ["rt-uuid-o"]


def test_7920_jira_dc_500_message_becomes_the_error_code(oauth):
    # Jira DC answers a refresh token it never issued with 500 and only a `message`; the provider's
    # expired_errors list (configurations) names that message, so the login is treated as expired
    oauth.response = Response(500, {"message": "Access token id not recognized", "status-code": 500})
    with pytest.raises(oauth.module.TokenRefreshError) as raised:
        oauth.refresh()
    assert (raised.value.error, raised.value.status) == ("Access token id not recognized", 500)


def test_7920_an_oauth_error_code_still_wins_over_a_message(oauth):
    oauth.response = Response(400, {"error": "invalid_grant", "message": "something else"})
    with pytest.raises(oauth.module.TokenRefreshError) as raised:
        oauth.refresh()
    assert raised.value.error == "invalid_grant"
