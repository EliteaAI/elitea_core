"""#7918: SharePoint site navigation needs a SharePoint REST token of the site's host, not the Graph one.

The SDK no longer holds the refresh token, so the run asks Main through the #7916 refresh RPC with
`sharepoint_host`. Main redeems the stored login for `https://<host>/AllSites.Read`, caches it apart from the
Graph token, saves the rotated refresh token, and refuses the option for any credential that is not SharePoint.
"""

import pytest

from .test_stored_oauth_tokens import _PATH, svc  # noqa: F401  (fixture reuse)
from .test_7915_generic_stored_login import providers  # noqa: F401
from .test_7916_stored_login_refresh import Redis, mods  # noqa: F401

pytestmark = pytest.mark.integration

AUTHORITY = "https://login.microsoftonline.com/tenant-1"


def graph_tool(kind="sharepoint", uuid="uuid-s"):
    config = {"configuration_uuid": uuid, "refresh_token": "rt-0", "client_id": "cid", "client_secret": "sec",
              "oauth_discovery_endpoint": AUTHORITY, "scopes": ["Sites.Read.All"], "project_id": 3, "type": kind}
    return {"type": kind, "settings": {f"{kind}_configuration": config}}


class Store:
    def __init__(self, tool, kind):
        self.kind = kind
        self.config = dict(tool["settings"][f"{kind}_configuration"])
        self.saves = []

    def load(self, project_id, user_id, uuid_, type_):
        return dict(self.config) if uuid_ == self.config["configuration_uuid"] and type_ == self.kind else None

    def save(self, config, rotated):
        if config["refresh_token"] != self.config["refresh_token"]:
            return False
        self.config["refresh_token"] = rotated
        self.saves.append(rotated)
        return True


class Entra:
    def __init__(self):
        self.scopes, self.n = [], 0

    def __call__(self, **kwargs):
        self.scopes.append(kwargs["scope"])
        self.n += 1
        return {"access_token": f"at-{self.n}", "refresh_token": f"rt-{self.n}", "expires_in": 3600}


def _setup(mods, kind="sharepoint"):
    tool = graph_tool(kind)
    store, redis, entra = Store(tool, kind), Redis(), Entra()
    payload = {"tools": [tool], "mcp_tokens": {}}
    mods.svc.inject_stored_oauth_tokens(payload, redis, entra, lambda u, t: store.load(3, 7, u, t),
                                        save_fn=store.save, grant_scope=(3, 7))
    mods.grant.issue_grant(redis, payload, "run-1")
    return store, redis, entra, payload


def _ask(mods, redis, store, entra, payload, host, rejected=None):
    return mods.refresh.access_token(
        redis, "run-1", payload["stored_login_grant"], store.config["configuration_uuid"],
        mods.grant.token_fp(rejected) if rejected else None,
        {"kind": "indexer_worker", "task_name": "indexer_agent", "run_id": "run-1"},
        load_fn=store.load, refresh_fn=entra, save_fn=store.save, sharepoint_host=host)


def test_a_sharepoint_host_token_is_redeemed_for_that_host_and_the_rotation_is_saved(mods):
    store, redis, entra, payload = _setup(mods)
    assert entra.scopes == ["offline_access Sites.Read.All"]   # the Graph token injected at dispatch

    reply = _ask(mods, redis, store, entra, payload, "contoso.sharepoint.com")

    assert reply == {"ok": True, "access_token": "at-2"}
    assert entra.scopes[-1] == "https://contoso.sharepoint.com/AllSites.Read offline_access"
    assert store.saves == ["rt-1", "rt-2"]


def test_the_host_token_is_cached_apart_from_the_graph_token(mods):
    store, redis, entra, payload = _setup(mods)
    first = _ask(mods, redis, store, entra, payload, "contoso.sharepoint.com")
    again = _ask(mods, redis, store, entra, payload, "contoso.sharepoint.com")
    assert first == again and entra.n == 2   # a second ask is served from the cache


def test_a_host_token_for_a_non_sharepoint_credential_is_refused(mods):
    store, redis, entra, payload = _setup(mods, kind="outlook")
    reply = _ask(mods, redis, store, entra, payload, "contoso.sharepoint.com")
    assert reply == {"ok": False, "reason_code": "NOT_ADMITTED"} and entra.n == 1


@pytest.mark.parametrize("host", ["evil.com", "contoso.sharepoint.com.evil.com", "a/b.sharepoint.com", ""])
def test_the_request_model_accepts_only_a_sharepoint_host(host):
    from pydantic import ValidationError
    import importlib.util
    spec = importlib.util.spec_from_file_location("srm", _PATH.parents[1] / "models" / "pd" / "stored_login_refresh.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    base = {"run_id": "run-1", "grant": "g" * 20, "configuration_uuid": "0" * 32,
            "caller": {"kind": "indexer_worker", "task_name": "t", "run_id": "run-1"}}
    with pytest.raises(ValidationError):
        module.StoredLoginRefreshRequest.model_validate({**base, "sharepoint_host": host})
    assert module.StoredLoginRefreshRequest.model_validate(
        {**base, "sharepoint_host": "contoso.sharepoint.com"}).sharepoint_host == "contoso.sharepoint.com"
