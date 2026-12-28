"""#7918: Test connection of a saved Microsoft/Dataverse credential.

The check used to put the stored refresh token into the checked settings and let the SDK redeem it, which never
saved a rotated token. Now configurations asks elitea_core, which redeems the login like a run does (cache, lock,
rotation saved) and returns only the access token.
"""

import sys

import pytest

from .test_stored_oauth_tokens import _PATH, svc  # noqa: F401  (fixture reuse)
from .test_7915_generic_stored_login import providers  # noqa: F401
from .test_7916_stored_login_refresh import Redis, _load
from .test_7918_sharepoint_host_token import Entra, Store, graph_tool

pytestmark = pytest.mark.integration


@pytest.fixture
def check(svc, providers):  # noqa: F811
    return _load("stored_login_check")


def _module(redis):
    return type("Module", (), {"get_redis_client": staticmethod(lambda: redis)})()


def test_a_check_gets_an_access_token_and_the_rotation_is_saved(check):
    store, entra, redis = Store(graph_tool("outlook", "uuid-o"), "outlook"), Entra(), Redis()
    token = check.access_token_for_check(_module(redis), 3, 7, "uuid-o", "outlook",
                                         load_fn=store.load, refresh_fn=entra, save_fn=store.save)
    assert token == "at-1" and store.saves == ["rt-1"]


@pytest.mark.parametrize("uuid_, type_", [("uuid-o", "confluence"), ("uuid-o", "mcp_login"), (None, "outlook"),
                                          ("uuid-x", "outlook")])
def test_other_types_or_unknown_credentials_get_nothing(check, uuid_, type_):
    store, entra = Store(graph_tool("outlook", "uuid-o"), "outlook"), Entra()
    assert check.access_token_for_check(_module(Redis()), 3, 7, uuid_, type_,
                                        load_fn=store.load, refresh_fn=entra, save_fn=store.save) is None
    assert entra.n == 0


def test_an_expired_login_gives_none(check):
    class Refused(ValueError):
        error = "invalid_grant"

    def refuse(**kwargs):
        raise Refused("invalid_grant")

    store = Store(graph_tool("outlook", "uuid-o"), "outlook")
    assert check.access_token_for_check(_module(Redis()), 3, 7, "uuid-o", "outlook",
                                        load_fn=store.load, refresh_fn=refuse, save_fn=store.save) is None


def _request_model():
    import importlib.util
    from .test_stored_oauth_tokens import _PATH as path
    spec = importlib.util.spec_from_file_location("scr", path.parents[1] / "models" / "pd" / "stored_login_refresh.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.StoredLoginCheckRequest


GOOD = {"project_id": 3, "user_id": 7, "configuration_uuid": "12690d9d-3553-48a6-8b49-7d3f2a9e0f06",
        "credential_type": "outlook"}


def test_the_check_request_accepts_the_values_configurations_sends():
    assert _request_model().model_validate(GOOD).model_dump() == GOOD


@pytest.mark.parametrize("bad", [
    {"project_id": "3; drop"}, {"project_id": 0}, {"project_id": 2**40}, {"user_id": None}, {"user_id": -1},
    {"configuration_uuid": "../../etc"}, {"configuration_uuid": "x" * 500}, {"credential_type": "Out look"},
    {"credential_type": "a" * 100}, {"credential_type": None},
])
def test_the_check_request_refuses_malformed_values(bad):
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        _request_model().model_validate({**GOOD, **bad})


def test_7920_a_jira_check_redeems_the_atlassian_login_in_main(check):
    # Jira joined the checked types: Main refreshes, saves the rotation, and the SDK check gets only the access token
    from .test_7915_generic_stored_login import Refresh, jira_tool
    tool = jira_tool()
    store, refresh, redis = Store(tool, "jira"), Refresh(), Redis()
    token = check.access_token_for_check(_module(redis), 3, 7, "uuid-j", "jira",
                                         load_fn=store.load, refresh_fn=refresh, save_fn=store.save)
    assert token == "at-1" and refresh.calls[0]["refresh_token_value"] == "rt-j"


def test_7921_a_confluence_check_redeems_the_atlassian_login_in_main(check):
    # Confluence joined the checked types with #7921, same path as Jira
    from .test_7915_generic_stored_login import Refresh, jira_tool
    tool = jira_tool()
    tool["type"], tool["settings"] = "confluence", {"confluence_configuration": {
        **tool["settings"]["jira_configuration"], "type": "confluence"}}
    store, refresh, redis = Store(tool, "confluence"), Refresh(), Redis()
    token = check.access_token_for_check(_module(redis), 3, 7, "uuid-j", "confluence",
                                         load_fn=store.load, refresh_fn=refresh, save_fn=store.save)
    assert token == "at-1" and refresh.calls[0]["refresh_token_value"] == "rt-j"


@pytest.mark.parametrize("status, token, refreshes", [(200, "at-1", 1), (401, "at-2", 2), (None, "at-1", 1)])
def test_7926_a_figma_check_renews_only_a_token_figma_rejects(check, monkeypatch, status, token, refreshes):
    # A refresh through another credential of the same Figma user kills this cached token (one live token per app);
    # a check must not renew a live one either, that would kill the token of a running agent
    from .test_7915_generic_stored_login import jira_tool
    stored = sys.modules[check.__name__.rsplit(".", 1)[0] + ".stored_oauth_tokens"]
    monkeypatch.setattr(stored, "provider_login_keys", lambda: frozenset({"figma_configuration"}))
    tool = jira_tool()
    tool["type"], tool["settings"] = "figma", {"figma_configuration": {
        **tool["settings"]["jira_configuration"], "type": "figma"}}
    store, calls, redis = Store(tool, "figma"), [], Redis()

    def refresh(**kwargs):
        calls.append(kwargs)
        return {"access_token": f"at-{len(calls)}", "expires_in": 7776000}

    def figma(url, **kwargs):
        if status is None:
            raise TimeoutError()
        return type("Reply", (), {"status_code": status})()

    assert check.access_token_for_check(_module(redis), 3, 7, "uuid-j", "figma", load_fn=store.load,
                                        refresh_fn=refresh, save_fn=store.save, get=figma) == token
    assert len(calls) == refreshes
