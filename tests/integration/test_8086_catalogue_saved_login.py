"""#8086: a saved MCP login on a pre-configured server (type mcp_<name>, URL and optional OAuth client in the admin config).

The login goes only to the server it was made for, whatever URL the toolkit's own settings carry. A server with an
admin OAuth client uses that client for the sign-in and every renewal, and its secret is never saved, sent or logged.
"""
import copy
import logging
import types

import pytest

from .test_5694_toolkit_reference_expansion import application_tools_module  # noqa: F401  (fixture reuse)
from .test_6688_oauth_proxy_resource_indicator import PKG, PLUGIN_ROOT, _load, _module, proxy  # noqa: F401
from .test_7643_mcp_saved_login import CANONICAL, SERVER, TOKEN_ENDPOINT, Load, Saver, mcp_tool, stored
from .test_stored_oauth_tokens import FakeRedis, Refresh, svc  # noqa: F401  (fixture reuse)

pytestmark = pytest.mark.integration

TYPE = "mcp_Epam LevelUP"
ADMIN = {"client_id": "admin-client", "client_secret": "admin-secret"}


def catalogue_tool(uuid="uuid-m", **settings):
    login = mcp_tool(uuid)["settings"]["mcp_login_configuration"]
    return {"type": TYPE, "settings": {"server_name": "Epam LevelUP", "mcp_login_configuration": login, **settings}}


def admin_login(**extra):
    row = stored(catalogue_tool(), **extra)
    return {key: value for key, value in row.items() if key not in ("client_id", "client_secret")}


@pytest.fixture
def catalogue(svc, monkeypatch):  # noqa: F811
    servers = {"epam_levelup": {"url": SERVER}}
    monkeypatch.setattr(svc, "_catalogue_servers", lambda: servers)
    return servers


def inject(svc, *tools, row=None, tokens=None, refresh=None, redis=None, **kwargs):  # noqa: F811
    payload = {"tools": list(tools), "mcp_tokens": tokens or {}}
    svc.inject_stored_oauth_tokens(payload, redis or FakeRedis(), refresh or Refresh(),
                                   Load(row or stored(catalogue_tool())), **kwargs)
    return payload["mcp_tokens"]


def refused(error):
    exc = type("TokenRefreshError", (Exception,), {})(error)
    exc.error = error
    return exc


def test_the_login_is_injected_under_the_url_of_the_admin_config(svc, catalogue):
    assert inject(svc, catalogue_tool()) == {CANONICAL: {"access_token": "at-1"}}


def test_the_server_is_found_by_type_when_the_settings_name_none(svc, catalogue):
    tool = catalogue_tool()
    del tool["settings"]["server_name"]

    assert inject(svc, tool) == {CANONICAL: {"access_token": "at-1"}}


@pytest.mark.parametrize("planted", [{"url": SERVER}, {"server_config": {"url": SERVER}}])
def test_a_url_in_the_toolkit_settings_never_decides(svc, catalogue, planted):
    catalogue["epam_levelup"]["url"] = "https://moved.example.com/mcp"

    assert inject(svc, catalogue_tool(**planted)) == {}


def test_a_server_missing_from_the_admin_config_gets_no_login(svc, catalogue):
    catalogue.clear()

    assert inject(svc, catalogue_tool(url=SERVER)) == {}


def test_a_misplaced_login_does_not_block_the_toolkit_it_was_made_for(svc, catalogue):
    catalogue["other"] = {"url": "https://other.example.com/mcp"}

    tokens = inject(svc, catalogue_tool(server_name="other"), catalogue_tool())

    assert tokens == {CANONICAL: {"access_token": "at-1"}}


@pytest.mark.parametrize("allowed, expected", [({"uuid-m"}, {CANONICAL: {"access_token": "at-1"}}), (set(), {})])
def test_under_enforce_only_an_allowed_credential_gets_its_token(svc, catalogue, allowed, expected):
    assert inject(svc, catalogue_tool(), allowed_uuids=allowed) == expected


def test_a_renewal_uses_the_admin_client_and_saves_only_the_rotated_token(svc, catalogue, caplog):
    caplog.set_level(logging.DEBUG)
    catalogue["epam_levelup"].update(ADMIN)
    refresh = Refresh({"access_token": "at-2", "refresh_token": "rt-new", "expires_in": 3600})
    saver, tool = Saver(), catalogue_tool()
    payload = {"tools": [tool], "mcp_tokens": {}}

    svc.inject_stored_oauth_tokens(payload, FakeRedis(), refresh, Load(admin_login()), save_fn=saver)

    assert (refresh.calls[0]["client_id"], refresh.calls[0]["client_secret"]) == ("admin-client", "admin-secret")
    assert saver.calls == [("uuid-m", "rt-old", "rt-new")]
    assert "admin-secret" not in repr(payload) and "admin-secret" not in caplog.text


def test_a_users_own_client_wins_over_the_admin_one(svc, catalogue):
    catalogue["epam_levelup"].update(ADMIN)
    refresh = Refresh()

    inject(svc, catalogue_tool(), refresh=refresh)

    assert (refresh.calls[0]["client_id"], refresh.calls[0]["client_secret"]) == ("dcr-client", "s3cret-client")


def test_without_the_admin_client_the_provider_is_not_asked(svc, catalogue):
    refresh = Refresh()

    assert inject(svc, catalogue_tool(), row=admin_login(), refresh=refresh) == {}
    assert refresh.calls == []


@pytest.mark.parametrize("error", ["invalid_client", "unauthorized_client", "incorrect_client_credentials"])
def test_a_wrong_admin_secret_does_not_end_the_users_login(svc, catalogue, error):
    catalogue["epam_levelup"].update(ADMIN)
    config = admin_login()

    assert svc.get_access_token(FakeRedis(), config, svc._mcp_login(config), Refresh(error=refused(error))) is None


def test_a_revoked_login_still_ends_with_the_admin_client(svc, catalogue):
    catalogue["epam_levelup"].update(ADMIN)
    config = admin_login()

    with pytest.raises(svc.StoredLoginExpired):
        svc.get_access_token(FakeRedis(), config, svc._mcp_login(config), Refresh(error=refused("invalid_grant")))


@pytest.fixture
def sign_in(proxy, monkeypatch):  # noqa: F811
    state = types.SimpleNamespace(data={"url": SERVER}, saved=[], proxy=proxy)
    tokens = __import__("sys").modules[f"{PKG}.utils.stored_oauth_tokens"]
    monkeypatch.setattr(tokens, "_catalogue_servers",
                        lambda: {"github": {"url": SERVER, **ADMIN, "scope": "repo"}})
    _module(monkeypatch, f"{PKG}.utils.mcp_saved_login", SavedLoginRefused=type("Refused", (Exception,), {}),
            check_login_target=lambda *a: None, load_login_credential=lambda *a: {"uuid": "u", "data": state.data},
            save_exchanged_login=lambda *a, **kw: state.saved.append(kw) or {"account": None, "saved": True})
    proxy.handler.auth = types.SimpleNamespace(current_user=lambda: {"id": 3})

    def run(**body):
        proxy.request.json = {"token_endpoint": TOKEN_ENDPOINT, "code": "c", "redirect_uri": "http://localhost/cb",
                              "save_login": True, "configuration_uuid": "u", "resource": SERVER, **body}
        return proxy.api.post(2), proxy.posted[0][1]
    state.run = run
    return state


@pytest.mark.parametrize("body", [{}, {"client_id": "admin-client", "client_secret": "****cret"}])
def test_the_sign_in_uses_the_admin_client_and_never_saves_it(sign_in, body):
    (reply, status), sent = sign_in.run(**body)

    assert status == 200 and "admin-secret" not in repr(reply)
    assert (sent["client_id"], sent["client_secret"], sent["scope"]) == ("admin-client", "admin-secret", "repo")
    assert (sign_in.saved[0]["client_id"], sign_in.saved[0]["client_secret"]) == (None, None)


@pytest.mark.parametrize("body, data", [
    ({"client_id": "other"}, {}),
    ({"client_id": "dcr", "used_dcr": True}, {}),
    ({}, {"client_id": "own", "client_secret": "own-secret"}),
    ({"client_id": "admin-client"}, {"url": "https://elsewhere.example.com/mcp"}),
], ids=["another client", "registered client", "typed-in client", "another server"])
def test_the_admin_secret_goes_with_no_other_client_or_server(sign_in, body, data):
    sign_in.data.update(data)

    _, sent = sign_in.run(**body)

    assert sent.get("client_secret") != "admin-secret"


def test_a_generic_toolkit_on_a_catalogue_server_shows_the_admin_client_without_its_secret(
        application_tools_module, monkeypatch):  # noqa: F811
    package = application_tools_module.__name__.rsplit(".", 1)[0]
    tokens = _load(monkeypatch, f"{package}.stored_oauth_tokens", PLUGIN_ROOT / "utils" / "stored_oauth_tokens.py")
    monkeypatch.setattr(tokens, "_catalogue_servers", lambda: {"github": {"url": SERVER, **ADMIN, "scope": "repo user"}})
    settings = {"url": SERVER, "mcp_login_configuration": {"url": SERVER}}

    shown = application_tools_module._with_catalogue_client(copy.deepcopy(settings))

    assert (shown["client_id"], shown["client_secret"], shown["scopes"]) == ("admin-client", "****", ["repo", "user"])


def test_a_server_without_refresh_tokens_gets_no_saved_login(svc, catalogue):
    catalogue["epam_levelup"]["refresh_supported"] = False

    assert inject(svc, catalogue_tool()) == {}
    # The same login still serves a Remote MCP toolkit, which has no admin flag
    assert inject(svc, mcp_tool()) == {CANONICAL: {"access_token": "at-1"}}


@pytest.fixture
def browser_sign_in(proxy, monkeypatch):  # noqa: F811
    """A sign-in from the create page: no toolkit is saved yet, so only its type names the server."""
    class Refused(Exception):
        code = "access_denied"

    def check(url, token_endpoint, resource):
        if token_endpoint != TOKEN_ENDPOINT:
            raise Refused()

    _module(monkeypatch, f"{PKG}.utils.mcp_saved_login", SavedLoginRefused=Refused, check_login_target=check)
    proxy.api.module = types.SimpleNamespace(
        get_mcp_prebuilt_config=lambda type_: {"url": SERVER, **ADMIN} if type_ == "mcp_github" else None)

    def run(**body):
        proxy.request.json = {"token_endpoint": TOKEN_ENDPOINT, "code": "c", "redirect_uri": "http://localhost/cb",
                              "toolkit_type": "mcp_github", **body}
        proxy.api.post(2)
        return proxy.posted[0][1]
    return run


def test_a_sign_in_before_the_toolkit_is_saved_uses_the_admin_client(browser_sign_in):
    sent = browser_sign_in()

    assert (sent["client_id"], sent["client_secret"]) == ("admin-client", "admin-secret")


@pytest.mark.parametrize("body", [
    {"token_endpoint": "https://evil.example.com/token"}, {"client_id": "own"}, {"toolkit_type": "mcp_other"},
    {"client_id": "dcr", "used_dcr": True},
], ids=["another token endpoint", "own client", "another server", "registered client"])
def test_the_admin_client_goes_nowhere_else(browser_sign_in, body):
    assert browser_sign_in(**body).get("client_secret") != "admin-secret"
