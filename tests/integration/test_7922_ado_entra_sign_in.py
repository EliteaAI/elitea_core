"""#7922: Azure DevOps signs in through an admin Entra app; Main keeps the login and refreshes it for runs.

Scenario context: an ADO credential in Sign in mode references a Microsoft Entra app. The browser passes the code,
Main exchanges it with the app's secret, saves the refresh token, and answers `{account, saved}`. Runs and Test
connection get an access token that Main refreshes with the app's Azure DevOps scope (C6): Entra issues a token for
the resource named in the refresh request, so a refresh without a scope cannot be trusted to stay on Azure DevOps.
"""
import sys

import pytest

from .test_6688_oauth_proxy_resource_indicator import proxy  # noqa: F401  (fixture reuse)
from .test_7915_generic_stored_login import Refresh, providers, run  # noqa: F401
from .test_7917_server_sign_in import ENTRA, PKG, Rpc as _Rpc, _no_tokens, _post, sign_in  # noqa: F401
from .test_7918_check_access_token import _module as _check_module, check  # noqa: F401
from .test_7916_stored_login_refresh import Redis
from .test_7918_sharepoint_host_token import Store
from .test_stored_oauth_tokens import svc  # noqa: F401

pytestmark = pytest.mark.integration

ADO_SCOPE = "499b84ac-1321-427f-aa17-267ca6975798/.default"


class Rpc(_Rpc):
    """The configurations registry once the SDK's ADO schema declared microsoft_entra."""

    def configurations_oauth_login_types(self):
        return [*super().configurations_oauth_login_types(), "ado"]


def ado_target():
    return {"id": 11, "uuid": "u-ado", "type": "ado", "project_id": 2,
            "data": {"organization_url": "https://dev.azure.com/acme", "oauth_app_id": "app-1"},
            "app": {"provider": "microsoft_entra", "client_id": "app-client", "client_secret": "app-secret",
                    "token_endpoint": ENTRA, "scopes": [ADO_SCOPE], "auto_refresh_token": True,
                    "post_login": None, "account_lookup": None}}


def ado_tool(uuid="uuid-a", refresh="rt-a", oauth=None):
    config = {"configuration_uuid": uuid, "oauth_app_id": "app-1", "refresh_token": refresh, "client_id": "cid",
              "client_secret": "sec", "project_id": 3, "type": "ado", "organization_url": "https://dev.azure.com/acme",
              "oauth": oauth if oauth is not None else {
                  "provider": "microsoft_entra", "token_endpoint": ENTRA, "rotates_refresh_token": False,
                  "expired_errors": ["invalid_grant"], "scopes": [ADO_SCOPE]}}
    return {"type": "ado_boards", "settings": {"ado_configuration": config}}


@pytest.fixture
def ado_providers(svc, monkeypatch):  # noqa: F811
    """The registry types as the configurations plugin answers them, with ADO declared by its schema."""
    store = type("Store", (), {})()
    store.oauth_login_types = lambda rpc=None: frozenset({"jira", "confluence", "github", "ado"})
    monkeypatch.setitem(sys.modules, svc.__name__.rsplit(".", 1)[0] + ".stored_login_store", store)
    svc._provider_types.update(at=0.0, types=frozenset())
    return store


# --- sign-in exchange (AC-2) ----------------------------------------------------------------------------------------

def test_an_ado_sign_in_is_saved_in_main_and_returns_no_token(sign_in):
    sign_in.rpc = Rpc(ado_target())
    result = _post(sign_in, token_endpoint=ENTRA, credential_type="ado", configuration_uuid="u-ado",
                   client_id="browser-sent", client_secret="browser-secret")

    assert result == ({"account": "bot@x", "saved": True}, 200)
    assert _no_tokens(result)
    url, form = sign_in.proxy.posted[0]
    assert (url, form["client_id"], form["client_secret"]) == (ENTRA, "app-client", "app-secret")
    assert form["scope"].split() == ["offline_access", ADO_SCOPE]
    assert sign_in.rpc.saved[0]["fields"] == {"refresh_token": "rt-secret"}


def test_an_ado_sign_in_asks_for_a_refresh_token_even_without_auto_refresh(sign_in):
    target = ado_target()
    target["app"]["auto_refresh_token"] = False
    sign_in.rpc = Rpc(target)
    _post(sign_in, token_endpoint=ENTRA, credential_type="ado", configuration_uuid="u-ado")
    assert sign_in.proxy.posted[0][1]["scope"].split() == ["offline_access", ADO_SCOPE]


def test_a_viewer_cannot_sign_in_on_a_team_ado_credential(sign_in):
    sign_in.rpc = Rpc(ado_target(), can_manage=False)
    result = _post(sign_in, token_endpoint=ENTRA, credential_type="ado", configuration_uuid="u-ado")
    assert result[1] == 403 and sign_in.proxy.posted == [] and sign_in.rpc.saved == []


def test_ado_is_server_saved_even_when_the_registry_cannot_be_read(sign_in):
    exchange = sys.modules[f"{PKG}.utils.stored_login_exchange"]

    def boom():
        raise TimeoutError("rpc")
    assert exchange.is_server_saved("ado", login_types=boom) is True


# --- run injection with the Azure DevOps scope (AC-5, AC-7; C6) -----------------------------------------------------

def test_an_ado_login_is_refreshed_for_the_azure_devops_resource(svc, ado_providers):
    payload, added, _, refresh = run(svc, ado_tool())

    assert added == 1
    assert payload["mcp_tokens"] == {"uuid-a:microsoft_entra": {"access_token": "at-1"}}
    call = refresh.calls[0]
    assert call["token_endpoint"] == ENTRA and call["refresh_token_value"] == "rt-a"
    assert call["scope"].split() == ["offline_access", ADO_SCOPE]


def test_a_provider_login_without_scopes_still_refreshes_without_one(svc, ado_providers):
    from .test_7915_generic_stored_login import jira_tool
    _, added, _, refresh = run(svc, jira_tool())
    assert added == 1 and refresh.calls[0]["scope"] is None


# --- Test connection (AC-3) -----------------------------------------------------------------------------------------

def test_an_ado_check_redeems_the_saved_login_in_main(check, ado_providers):
    tool = ado_tool()
    store, refresh, redis = Store(tool, "ado"), Refresh(), Redis()
    token = check.access_token_for_check(_check_module(redis), 3, 7, "uuid-a", "ado",
                                         load_fn=store.load, refresh_fn=refresh, save_fn=store.save)
    assert token == "at-1" and refresh.calls[0]["refresh_token_value"] == "rt-a"
