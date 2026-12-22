"""#7753: SharePoint list item attachments need a SharePoint REST token of the site's host.

D4: an app without the AllSites.Read consent makes Entra refuse that scope with `invalid_grant`. The login itself still
stands, so the refusal must not wipe the credential's other cached tokens. It is remembered for 10 minutes, without
asking Entra or spending the run's refresh budget again.

D5: a browser token can't serve SharePoint REST, so a SharePoint credential with a saved login is granted for the run
even when the browser sent its own token: the saved login is the fallback, as for #7643's MCP logins.
"""

import fnmatch

import pytest

from .test_stored_oauth_tokens import RefusedRefresh, _PATH, svc  # noqa: F401  (fixture reuse)
from .test_7915_generic_stored_login import providers  # noqa: F401
from .test_7916_stored_login_refresh import Redis, mods  # noqa: F401
from .test_7918_sharepoint_host_token import AUTHORITY, Entra, Store, graph_tool

pytestmark = pytest.mark.integration

HOST = "contoso.sharepoint.com"
GRAPH_KEY = f"s-{AUTHORITY}"


class ScanningRedis(Redis):
    def scan_iter(self, match, count=None):
        return [key for key in list(self.data) if fnmatch.fnmatch(key, match)]


class NoHostConsent(Entra):
    def __call__(self, **kwargs):
        if "AllSites.Read" in kwargs["scope"]:
            self.scopes.append(kwargs["scope"])
            raise RefusedRefresh("invalid_grant")
        return super().__call__(**kwargs)


def _dispatch(mods, store, redis, entra, payload):
    mods.svc.inject_stored_oauth_tokens(payload, redis, entra, lambda u, t: store.load(3, 7, u, t),
                                        save_fn=store.save, grant_scope=(3, 7))
    mods.grant.issue_grant(redis, payload, "run-1")


def _ask(mods, redis, store, entra, payload, host=HOST, rejected=None):
    return mods.refresh.access_token(
        redis, "run-1", payload.get("stored_login_grant"), store.config["configuration_uuid"],
        mods.grant.token_fp(rejected) if rejected else None,
        {"kind": "indexer_worker", "task_name": "indexer_agent", "run_id": "run-1"},
        load_fn=store.load, refresh_fn=entra, save_fn=store.save, sharepoint_host=host)


def _cached_tokens(redis):
    return {key: value for key, value in redis.data.items() if key.startswith("oauth:stored:at:")}


def _setup(mods, entra, kind="sharepoint", browser_token=None):
    tool = graph_tool(kind)
    store, redis = Store(tool, kind), ScanningRedis()
    tokens = {f"uuid-s:{AUTHORITY}": {"access_token": browser_token}} if browser_token else {}
    payload = {"tools": [tool], "mcp_tokens": tokens}
    _dispatch(mods, store, redis, entra, payload)
    return store, redis, payload


def test_a_refused_host_scope_keeps_the_graph_token_and_the_login(mods):
    entra = NoHostConsent()
    store, redis, payload = _setup(mods, entra)
    graph_tokens = _cached_tokens(redis)

    reply = _ask(mods, redis, store, entra, payload)

    assert reply == {"ok": False, "reason_code": "HOST_SCOPE_REFUSED"}
    assert _cached_tokens(redis) == graph_tokens
    assert _ask(mods, redis, store, entra, payload, host=None, rejected="stale") == \
        {"ok": True, "access_token": "at-1"}


def test_a_refused_host_scope_is_not_asked_again_for_ten_minutes(mods):
    entra = NoHostConsent()
    store, redis, payload = _setup(mods, entra)
    _ask(mods, redis, store, entra, payload)
    asked, budget = len(entra.scopes), redis.data.get("oauth:stored:rate:run-1:uuid-s")

    again = _ask(mods, redis, store, entra, payload)

    assert again == {"ok": False, "reason_code": "HOST_SCOPE_REFUSED"}
    assert len(entra.scopes) == asked
    assert redis.data.get("oauth:stored:rate:run-1:uuid-s") == budget
    assert [ttl for key, ttl in redis.ttl.items() if key.startswith("oauth:stored:scoperefused:")] == [600]


def test_a_new_login_is_asked_again_despite_an_earlier_refusal(mods):
    entra = NoHostConsent()
    store, redis, payload = _setup(mods, entra)
    _ask(mods, redis, store, entra, payload)
    asked = len(entra.scopes)
    store.config["refresh_token"] = "rt-after-relogin"

    _ask(mods, redis, store, entra, payload)

    assert len(entra.scopes) == asked + 1


def test_a_dead_app_on_the_host_scope_still_expires_the_login(mods):
    class DeadApp(Entra):
        def __call__(self, **kwargs):
            if "AllSites.Read" in kwargs["scope"]:
                raise RefusedRefresh("invalid_client")
            return super().__call__(**kwargs)

    entra = DeadApp()
    store, redis, payload = _setup(mods, entra)

    reply = _ask(mods, redis, store, entra, payload)

    assert reply == {"ok": False, "reason_code": "LOGIN_EXPIRED"}
    assert _cached_tokens(redis) == {}


def test_a_refused_graph_login_still_expires_and_forgets_every_token(mods):
    entra = Entra()
    store, redis, payload = _setup(mods, entra)
    _ask(mods, redis, store, entra, payload)
    assert set(_cached_tokens(redis).values()) == {"at-1", "at-2"}

    class Revoked(Entra):
        def __call__(self, **kwargs):
            raise RefusedRefresh("invalid_grant")

    reply = _ask(mods, redis, store, Revoked(), payload, host=None, rejected="at-1")

    assert reply == {"ok": False, "reason_code": "LOGIN_EXPIRED"}
    assert _cached_tokens(redis) == {}


def test_a_sharepoint_credential_with_a_browser_token_is_granted_without_a_refresh(mods):
    entra = Entra()
    store, redis, payload = _setup(mods, entra, browser_token="browser-at")

    assert entra.n == 0
    assert payload["mcp_tokens"] == {f"uuid-s:{AUTHORITY}": {"access_token": "browser-at"}}
    assert _ask(mods, redis, store, entra, payload) == {"ok": True, "access_token": "at-1"}
    assert entra.scopes == [f"https://{HOST}/AllSites.Read offline_access"]


def test_the_browser_tokens_graph_renewal_falls_back_to_the_saved_login(mods):
    entra = Entra()
    store, redis, payload = _setup(mods, entra, browser_token="browser-at")

    reply = _ask(mods, redis, store, entra, payload, host=None, rejected="browser-at")

    assert reply == {"ok": True, "access_token": "at-1"}
    assert entra.scopes == ["offline_access Sites.Read.All"]


@pytest.mark.parametrize("kind", ["outlook", "teams", "ms_graph"])
def test_other_graph_credentials_with_a_browser_token_are_not_granted(mods, kind):
    entra = Entra()
    tool = graph_tool(kind)
    store, redis = Store(tool, kind), ScanningRedis()
    payload = {"tools": [tool], "mcp_tokens": {f"uuid-s:{AUTHORITY}": {"access_token": "browser-at"}}}
    _dispatch(mods, store, redis, entra, payload)

    assert "stored_login_grant" not in payload
    assert _ask(mods, redis, store, entra, payload, host=None, rejected="browser-at")["ok"] is False
    assert entra.n == 0


def test_a_run_without_a_grant_scope_grants_nothing_for_a_browser_token(mods):
    entra = Entra()
    tool = graph_tool()
    store, redis = Store(tool, "sharepoint"), ScanningRedis()
    payload = {"tools": [tool], "mcp_tokens": {f"uuid-s:{AUTHORITY}": {"access_token": "browser-at"}}}

    mods.svc.inject_stored_oauth_tokens(payload, redis, entra, lambda u, t: store.load(3, 7, u, t))
    mods.grant.issue_grant(redis, payload, "run-1")

    assert "stored_login_grant" not in payload


def test_a_governed_run_that_did_not_allow_the_credential_grants_nothing(mods):
    entra = Entra()
    tool = graph_tool()
    store, redis = Store(tool, "sharepoint"), ScanningRedis()
    payload = {"tools": [tool], "mcp_tokens": {f"uuid-s:{AUTHORITY}": {"access_token": "browser-at"}}}

    mods.svc.inject_stored_oauth_tokens(payload, redis, entra, lambda u, t: store.load(3, 7, u, t),
                                        allowed_uuids=set(), grant_scope=(3, 7))
    mods.grant.issue_grant(redis, payload, "run-1")

    assert "stored_login_grant" not in payload


def test_a_child_dispatch_inherits_the_browser_token_grant(mods):
    entra = Entra()
    store, redis, payload = _setup(mods, entra, browser_token="browser-at")
    child = {"tools": payload["tools"], "mcp_tokens": dict(payload["mcp_tokens"])}

    with mods.grant.inheriting():
        mods.grant.issue_grant(redis, child, "run-1")

    assert _ask(mods, redis, store, entra, child) == {"ok": True, "access_token": "at-1"}
