"""#7915: one provider-driven stored-login resolver, and tokens injected only for credentials the decision allowed.

A credential signed in through a registered OAuth app (Jira, Confluence, ...) is refreshed by the generic resolver
from the provider facts that arrive with the stored login. Microsoft, Dataverse and MCP keep their own resolvers.
"""

import pytest

from .test_stored_oauth_tokens import Db, FakeRedis, Refresh, outlook_tool, svc  # noqa: F401  (fixture reuse)

pytestmark = pytest.mark.integration

TOKEN_URL = "https://auth.atlassian.com/oauth/token"


class Refused(ValueError):
    def __init__(self, error):
        super().__init__(error)
        self.error = error


def jira_tool(uuid="uuid-j", refresh="rt-j", oauth=None):
    config = {"configuration_uuid": uuid, "oauth_app_id": "app-1", "refresh_token": refresh, "client_id": "cid",
              "client_secret": "sec", "project_id": 3, "type": "jira",
              "oauth": oauth if oauth is not None else {
                  "provider": "atlassian_cloud", "token_endpoint": TOKEN_URL, "rotates_refresh_token": True,
                  "expired_errors": ["invalid_grant", "provider_gone"]}}
    return {"type": "jira", "settings": {"jira_configuration": config}}


@pytest.fixture
def providers(svc, monkeypatch):
    """The registry types as the configurations plugin answers them."""
    store = type("Store", (), {})()
    store.oauth_login_types = lambda rpc=None: frozenset({"jira", "confluence"})
    monkeypatch.setitem(__import__("sys").modules, svc.__name__.rsplit(".", 1)[0] + ".stored_login_store", store)
    svc._provider_types.update(at=0.0, types=frozenset())
    return store


def run(svc, tool, redis=None, refresh=None, save_fn=None, allowed=None, db=None):
    payload = {"tools": [tool], "mcp_tokens": {}}
    redis, refresh = redis or FakeRedis(), refresh or Refresh()
    added = svc.inject_stored_oauth_tokens(payload, redis, refresh, db or Db.of(tool), save_fn=save_fn,
                                           allowed_uuids=allowed)
    return payload, added, redis, refresh


# --- the generic resolver -------------------------------------------------------------------------------------------

def test_a_provider_login_is_refreshed_at_the_providers_endpoint_and_injected(svc, providers):
    payload, added, _, refresh = run(svc, jira_tool())

    assert added == 1
    assert payload["mcp_tokens"] == {"uuid-j:atlassian_cloud": {"access_token": "at-1"}}
    assert refresh.calls[0]["token_endpoint"] == TOKEN_URL
    assert refresh.calls[0]["refresh_token_value"] == "rt-j"


def test_a_provider_login_is_cached_and_refreshed_once(svc, providers):
    redis, refresh = FakeRedis(), Refresh()
    run(svc, jira_tool(), redis, refresh)
    run(svc, jira_tool(), redis, refresh)

    assert len(refresh.calls) == 1


def test_a_refresh_another_run_holds_the_lock_for_is_waited_for_not_repeated(svc, providers):
    redis, refresh = FakeRedis(), Refresh()
    tool = jira_tool()
    login = svc.LOGIN_RESOLVERS["jira_configuration"](tool["settings"]["jira_configuration"])
    suffix = f"uuid-j:{svc._login_fingerprint(tool['settings']['jira_configuration'], login)}"
    redis.data[svc.LOCK_PREFIX + suffix] = "1"
    waits = []

    def sleep(seconds):
        waits.append(seconds)
        redis.data[svc.CACHE_PREFIX + suffix] = "at-from-other-run"

    token = svc.get_access_token(redis, tool["settings"]["jira_configuration"], login, refresh, sleep=sleep)

    assert token == "at-from-other-run" and refresh.calls == [] and waits


def test_a_rotated_refresh_token_is_saved_and_the_next_run_reuses_the_token(svc, providers):
    redis = FakeRedis()
    saved = []
    refresh = Refresh({"access_token": "at-1", "expires_in": 3600, "refresh_token": "rt-j-2"})

    run(svc, jira_tool(), redis, refresh, save_fn=lambda config, rotated: saved.append((config["refresh_token"], rotated)) or True)
    run(svc, jira_tool(refresh="rt-j-2"), redis, refresh)  # the credential now holds the rotated token

    assert saved == [("rt-j", "rt-j-2")]
    assert len(refresh.calls) == 1


def test_an_expired_login_raises_stored_login_expired_and_drops_the_cached_token(svc, providers):
    tool = jira_tool()
    config = tool["settings"]["jira_configuration"]
    login = svc.LOGIN_RESOLVERS["jira_configuration"](config)
    redis = FakeRedis()

    with pytest.raises(svc.StoredLoginExpired) as raised:
        svc.get_access_token(redis, config, login, Refresh(error=Refused("invalid_grant")))

    assert raised.value.configuration_uuid == "uuid-j" and raised.value.error == "invalid_grant"
    assert not [k for k in redis.data if k.startswith(svc.CACHE_PREFIX)]


def test_the_provider_adds_its_own_expired_errors_to_the_global_list(svc, providers):
    tool = jira_tool()
    config = tool["settings"]["jira_configuration"]
    login = svc.LOGIN_RESOLVERS["jira_configuration"](config)

    with pytest.raises(svc.StoredLoginExpired):
        svc.get_access_token(FakeRedis(), config, login, Refresh(error=Refused("provider_gone")))
    # the same code on a Microsoft login is not a refusal for good: it is a transient error
    ms = outlook_tool()["settings"]["outlook_configuration"]
    ms_login = svc.LOGIN_RESOLVERS["outlook_configuration"](ms)
    assert svc.get_access_token(FakeRedis(), ms, ms_login, Refresh(error=Refused("provider_gone"))) is None


def test_a_transient_error_is_not_a_logout(svc, providers):
    tool = jira_tool()
    config = tool["settings"]["jira_configuration"]
    login = svc.LOGIN_RESOLVERS["jira_configuration"](config)

    assert svc.get_access_token(FakeRedis(), config, login, Refresh(error=Refused("temporarily_unavailable"))) is None


@pytest.mark.parametrize("oauth", [None, {}, {"token_endpoint": ""}, {"token_endpoint": "ftp://x/token"}])
def test_a_credential_without_provider_facts_has_no_login(svc, providers, oauth):
    tool = jira_tool(oauth=oauth)
    if oauth is None:
        del tool["settings"]["jira_configuration"]["oauth"]

    payload, added, _, refresh = run(svc, tool)

    assert added == 0 and refresh.calls == [] and payload["mcp_tokens"] == {}


# --- types come from the registry -----------------------------------------------------------------------------------

def test_a_registry_type_is_unattended_with_no_code_change(svc, providers):
    assert "jira_configuration" in svc.UNATTENDED_LOGIN_TYPES
    assert "jira_configuration" in svc.LOGIN_RESOLVERS
    assert "github_configuration" not in svc.UNATTENDED_LOGIN_TYPES
    with pytest.raises(KeyError):
        svc.LOGIN_RESOLVERS["github_configuration"]  # pylint: disable=W0104


def test_static_resolvers_win_over_the_generic_one(svc, providers):
    providers.oauth_login_types = lambda rpc=None: frozenset({"jira", "outlook", "mcp_login"})
    svc._provider_types.update(at=0.0, types=frozenset())

    assert svc.LOGIN_RESOLVERS["outlook_configuration"] is svc.STATIC_LOGIN_RESOLVERS["outlook_configuration"]
    assert svc.LOGIN_RESOLVERS[svc.MCP_LOGIN_KEY] is svc.STATIC_LOGIN_RESOLVERS[svc.MCP_LOGIN_KEY]


def test_a_failed_first_read_is_retried_on_the_next_call(svc, providers):
    # A cold start whose first read fails must not leave the types empty for a whole cache period
    calls = []

    def flaky(rpc=None):
        calls.append(1)
        if len(calls) == 1:
            raise TimeoutError
        return frozenset({"jira"})

    providers.oauth_login_types = flaky
    svc._provider_types.update(at=0.0, types=frozenset())

    assert "jira_configuration" not in svc.UNATTENDED_LOGIN_TYPES
    assert "jira_configuration" in svc.UNATTENDED_LOGIN_TYPES
    assert len(calls) == 2


def test_a_registry_outage_keeps_the_last_answer(svc, providers):
    assert "jira_configuration" in svc.UNATTENDED_LOGIN_TYPES

    def down(rpc=None):
        raise TimeoutError

    providers.oauth_login_types = down
    svc._provider_types["at"] = 0.0

    assert "jira_configuration" in svc.UNATTENDED_LOGIN_TYPES


def test_the_registry_answer_is_cached_for_a_minute(svc, providers):
    calls = []
    providers.oauth_login_types = lambda rpc=None: calls.append(1) or frozenset({"jira"})
    svc._provider_types.update(at=0.0, types=frozenset())

    for _ in range(5):
        "jira_configuration" in svc.UNATTENDED_LOGIN_TYPES  # pylint: disable=W0104

    assert len(calls) == 1


# --- governance: a token only for what the decision allowed ----------------------------------------------------------

def test_a_denied_credential_gets_no_token_and_is_never_refreshed(svc, providers):
    payload, added, _, refresh = run(svc, jira_tool(), allowed=set())

    assert added == 0 and payload["mcp_tokens"] == {} and refresh.calls == []


def test_an_allowed_credential_gets_its_token(svc, providers):
    payload, added, *_ = run(svc, jira_tool(), allowed={"uuid-j"})

    assert added == 1 and "uuid-j:atlassian_cloud" in payload["mcp_tokens"]


def test_only_the_allowed_credentials_of_a_run_get_tokens(svc, providers):
    allowed_tool, denied_tool = jira_tool("uuid-ok"), jira_tool("uuid-no")
    payload = {"tools": [allowed_tool, denied_tool], "mcp_tokens": {}}

    svc.inject_stored_oauth_tokens(payload, FakeRedis(), Refresh(), Db.of(allowed_tool, denied_tool),
                                   allowed_uuids={"uuid-ok"})

    assert list(payload["mcp_tokens"]) == ["uuid-ok:atlassian_cloud"]


def test_a_denied_microsoft_credential_gets_no_token_either(svc, providers):
    payload, added, _, refresh = run(svc, outlook_tool(), allowed=set())

    assert added == 0 and refresh.calls == []


def test_without_a_decision_every_credential_is_injected_as_before(svc, providers):
    assert run(svc, jira_tool(), allowed=None)[1] == 1
    assert run(svc, outlook_tool(), allowed=None)[1] == 1


def test_login_secrets_are_stripped_from_an_mcp_toolkit_whatever_the_decision(svc, providers):
    tool = {"type": "mcp", "settings": {svc.MCP_LOGIN_KEY: {
        "configuration_uuid": "uuid-m", "refresh_token": "rt", "client_secret": "sec", "url": "https://m.example.com"}}}
    payload = {"tools": [tool], "mcp_tokens": {}}

    svc.inject_stored_oauth_tokens(payload, FakeRedis(), Refresh(), Db(), allowed_uuids=set())

    assert "refresh_token" not in tool["settings"][svc.MCP_LOGIN_KEY]
    assert "client_secret" not in tool["settings"][svc.MCP_LOGIN_KEY]


# --- storage seam ---------------------------------------------------------------------------------------------------

def test_the_rotation_saver_goes_through_the_storage_adapter(svc, providers, monkeypatch):
    calls = []
    store = type("Store", (), {})()
    store.rotation_saver = lambda rpc=None: (lambda config, rotated: calls.append((config["configuration_uuid"], rotated)) or True)
    monkeypatch.setitem(__import__("sys").modules, svc.__name__.rsplit(".", 1)[0] + ".stored_login_store", store)

    assert svc.make_rotation_saver(object())({"configuration_uuid": "uuid-j"}, "rt-new") is True
    assert calls == [("uuid-j", "rt-new")]
