"""#7916: a run asks Main for a fresh access token of a stored login mid-run (after a 401).

Scenario: the token injected at dispatch expires (Atlassian: 1 h) or is revoked (Jira DC revokes the old access token
whenever anyone refreshes). The run sends the fingerprint of the rejected token plus the grant secret it got at
dispatch. Main checks the grant (and, for a governed run, the admission), then returns the cached token if it is a
newer one, or refreshes under the lock and saves the rotated refresh token. The refresh token and the app secret never
leave Main.
"""

import importlib.util
import json
import logging
import sys
import threading
import time
import types

import pytest

from .test_stored_oauth_tokens import FakeRedis, Refresh, _PATH, svc  # noqa: F401  (fixture reuse)
from .test_7915_generic_stored_login import TOKEN_URL, jira_tool, providers  # noqa: F401

pytestmark = pytest.mark.integration


class Redis(FakeRedis):
    """FakeRedis plus the counter calls the rate limit uses; thread-safe for the parallel-run test."""

    def __init__(self):
        super().__init__()
        self._lock = threading.Lock()

    def set(self, key, value, *, nx=False, ex=None):
        with self._lock:
            done = super().set(key, value, nx=nx, ex=ex)
            if done:
                self.ttl[key] = ex
            return done

    def incr(self, key):
        with self._lock:
            self.data[key] = int(self.data.get(key) or 0) + 1
            return self.data[key]

    def expire(self, key, ttl):
        self.ttl[key] = ttl

    def hset(self, key, mapping):
        with self._lock:
            self.data.setdefault(key, {}).update(mapping)

    def hgetall(self, key):
        return dict(self.data.get(key) or {})


def _load(name):
    spec = importlib.util.spec_from_file_location(f"stored_tokens_pkg.{name}", _PATH.parent / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def mods(svc, providers):  # noqa: F811
    return types.SimpleNamespace(svc=svc, grant=_load("stored_login_grant"), refresh=_load("stored_login_refresh"))


class Store:
    """The stored login in the DB, with the pinned rotation write of configurations_save_stored_login."""

    def __init__(self, tool):
        self.config = dict(tool["settings"]["jira_configuration"])
        self.loads, self.saves = [], []

    def load(self, project_id, user_id, uuid_, type_):
        self.loads.append((project_id, user_id, uuid_, type_))
        return dict(self.config) if uuid_ == self.config["configuration_uuid"] and type_ == "jira" else None

    def save(self, config, rotated):
        if config["refresh_token"] != self.config["refresh_token"]:
            return False
        self.config["refresh_token"] = rotated
        self.saves.append(rotated)
        return True


class Rotating:
    """A provider that rotates the refresh token and refuses a used one (Jira DC)."""

    def __init__(self, store, expires_in=3600, delay=0.0):
        self.store, self.expires_in, self.delay, self.calls, self.n = store, expires_in, delay, [], 0

    def __call__(self, **kwargs):
        self.calls.append({k: v for k, v in kwargs.items() if k != "client_secret"})
        time.sleep(self.delay)
        self.n += 1
        return {"access_token": f"at-{self.n}", "refresh_token": f"rt-{self.n}", "expires_in": self.expires_in}


def dispatch(mods, tool, redis, store, refresh, context_ref=None, run_id="run-1"):
    """What Main does at dispatch: inject the token, then issue the grant on the payload."""
    payload = {"tools": [tool], "mcp_tokens": {}}
    mods.svc.inject_stored_oauth_tokens(payload, redis, refresh, lambda u, t: store.load(3, 7, u, t),
                                        save_fn=store.save, grant_scope=(3, 7))
    mods.grant.issue_grant(redis, payload, run_id, context_ref=context_ref)
    return payload


def ask(mods, redis, store, refresh, payload, rejected, run_id="run-1", uuid="uuid-j", validate=None, grant=None):
    return mods.refresh.access_token(
        redis, run_id, grant if grant is not None else payload.get("stored_login_grant"), uuid,
        mods.grant.token_fp(rejected) if rejected is not None else None,
        {"kind": "indexer_worker", "task_name": "indexer_agent", "run_id": run_id},
        load_fn=store.load, refresh_fn=refresh, save_fn=store.save, validate_fn=validate)


def token_of(payload):
    return next(iter(payload["mcp_tokens"].values()))["access_token"]


# --- the grant ------------------------------------------------------------------------------------------------------

def test_dispatch_grants_refresh_of_the_injected_login_only(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    secret = payload["stored_login_grant"]
    assert "_stored_login_grantable" not in payload   # the mark's nonce is used once and dropped
    assert not [k for k in redis.data if k.startswith("oauth:stored:mark:")]
    [key] = [k for k in redis.data if k.startswith("oauth:stored:grant:run-1:")]
    stored = json.loads(redis.data[key])
    assert stored["uuids"] == {"uuid-j": "jira"} and stored["project_id"] == 3 and stored["user_id"] == 7
    assert secret not in key and secret not in redis.data[key]   # only its hash is kept


def test_a_caller_supplied_grant_is_dropped(mods):
    redis = Redis()
    payload = {"tools": [], "mcp_tokens": {}, "stored_login_grant": "forged"}
    assert mods.grant.issue_grant(redis, payload, "run-1") is None
    assert "stored_login_grant" not in payload


def test_each_dispatch_gets_its_own_grant(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    parent = dispatch(mods, tool, redis, store, Rotating(store))
    child = dispatch(mods, tool, redis, store, Rotating(store))
    assert parent["stored_login_grant"] != child["stored_login_grant"]
    assert ask(mods, redis, store, Rotating(store), parent, token_of(parent))["ok"]


# --- refusals -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("over, code", [
    ({"grant": "wrong"}, "NO_GRANT"),
    ({"grant": ""}, "NO_GRANT"),
    ({"run_id": "run-2"}, "NO_GRANT"),
    ({"uuid": "uuid-other"}, "NOT_ADMITTED"),
])
def test_a_call_without_a_valid_grant_is_refused(mods, over, code):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    refresh = Rotating(store)
    reply = ask(mods, redis, store, refresh, payload, "x", **over)
    assert reply == {"ok": False, "reason_code": code}
    assert not refresh.calls


def test_a_credential_without_a_token_at_dispatch_is_not_granted(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = {"tools": [tool], "mcp_tokens": {}}
    mods.svc.inject_stored_oauth_tokens(payload, redis, Rotating(store), lambda u, t: store.load(3, 7, u, t),
                                        save_fn=store.save, grant_scope=(3, 7), allowed_uuids=set())
    assert mods.grant.issue_grant(redis, payload, "run-1") is None


def test_a_governed_run_whose_admission_ended_is_refused(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store), context_ref="ctx-1")
    seen = []

    def revoked(project_id, context_ref, caller):
        seen.append((project_id, context_ref, caller["run_id"]))
        return {"ok": False, "reason_code": "EPOCH_MISMATCH"}

    refresh = Rotating(store)
    assert ask(mods, redis, store, refresh, payload, "x", validate=revoked) == {
        "ok": False, "reason_code": "EPOCH_MISMATCH"}
    assert seen == [(3, "ctx-1", "run-1")] and not refresh.calls
    # a governed grant without a validator (misconfigured Main) refuses too
    assert ask(mods, redis, store, refresh, payload, "x")["reason_code"] == "STALE_CONTEXT"


def test_a_live_governed_run_is_served(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store), context_ref="ctx-1")
    provider = Rotating(store)
    provider.n = 5
    reply = ask(mods, redis, store, provider, payload, token_of(payload), validate=lambda *a: {"ok": True})
    assert reply == {"ok": True, "access_token": "at-6"}


def test_the_rate_limit_stops_a_refresh_loop(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    provider, replies = Rotating(store), []
    for _ in range(mods.grant.RATE_LIMIT + 1):
        replies.append(ask(mods, redis, store, provider, payload, token_of(payload) if not replies
                           else replies[-1].get("access_token")))
    assert replies[-1] == {"ok": False, "reason_code": "RATE_LIMITED"}


def test_a_dead_login_reports_login_expired(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))

    class Dead(ValueError):
        error = "invalid_grant"

    reply = ask(mods, redis, store, Refresh(error=Dead()), payload, token_of(payload))
    assert reply == {"ok": False, "reason_code": "LOGIN_EXPIRED"}


# --- refresh behaviour ----------------------------------------------------------------------------------------------

def test_a_newer_cached_token_is_served_without_a_refresh(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    refresh = Rotating(store)
    reply = ask(mods, redis, store, refresh, payload, "an-older-token")
    assert reply == {"ok": True, "access_token": token_of(payload)}
    assert not refresh.calls


def test_the_rejected_token_is_refreshed_once_and_the_rotation_saved(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    rotated_at_dispatch = store.config["refresh_token"]
    refresh = Rotating(store)
    refresh.n = 10
    reply = ask(mods, redis, store, refresh, payload, token_of(payload))
    assert reply == {"ok": True, "access_token": "at-11"}
    assert len(refresh.calls) == 1 and refresh.calls[0]["refresh_token_value"] == rotated_at_dispatch
    assert refresh.calls[0]["token_endpoint"] == TOKEN_URL
    assert store.config["refresh_token"] == "rt-11"
    assert set(reply) == {"ok", "access_token"}   # never the refresh token or the secret


def test_a_run_longer_than_the_token_lifetime_keeps_working(mods):
    """Short expires_in stub: the cache entry lapses, the run's 401 gets a new token every time."""
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    provider = Rotating(store, expires_in=1)
    payload = dispatch(mods, tool, redis, store, provider)
    current = token_of(payload)
    for _ in range(3):
        redis.data = {k: v for k, v in redis.data.items() if not k.startswith("oauth:stored:at:")}  # lapsed
        reply = ask(mods, redis, store, provider, payload, current)
        assert reply["ok"] and reply["access_token"] != current
        current = reply["access_token"]
    assert len(store.saves) == 4   # dispatch + three mid-run rotations, each saved


def test_two_parallel_runs_on_one_rotating_login_refresh_once(mods):
    """Jira DC: both runs get a 401 for the same token; one refresh, both get the new token."""
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload_a = dispatch(mods, tool, redis, store, Rotating(store), run_id="run-a")
    payload_b = dispatch(mods, tool, redis, store, Rotating(store), run_id="run-b")
    rejected = token_of(payload_a)
    provider = Rotating(store, delay=0.3)
    provider.n = 20
    replies = {}

    def run(run_id, payload):
        replies[run_id] = ask(mods, redis, store, provider, payload, rejected, run_id=run_id)

    threads = [threading.Thread(target=run, args=a) for a in (("run-a", payload_a), ("run-b", payload_b))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(provider.calls) == 1
    assert replies["run-a"] == replies["run-b"] == {"ok": True, "access_token": "at-21"}


def test_no_token_or_secret_reaches_the_logs(mods, caplog):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    caplog.set_level(logging.DEBUG)
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    secret = payload["stored_login_grant"]
    ask(mods, redis, store, Rotating(store), payload, token_of(payload))
    ask(mods, redis, store, Rotating(store), payload, "x", grant="wrong")

    class Boom(RuntimeError):
        pass

    ask(mods, redis, store, Refresh(error=Boom("rt-1 sec at-1")), payload, "y")
    text = caplog.text
    for value in (secret, "at-1", "at-2", "rt-1", "rt-2", "sec"):
        assert value not in text


# --- children dispatched by Main (parallel fan-out) -----------------------------------------------------------------

def test_a_child_dispatch_inherits_a_grant_of_its_own_for_the_run_s_logins(mods):
    """The worker builds the child's payload from the parent's (its tokens included); Main marks nothing for it."""
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    parent = dispatch(mods, tool, redis, store, Rotating(store))
    child = {"tools": [tool], "mcp_tokens": dict(parent["mcp_tokens"])}
    with mods.grant.inheriting():   # only Main's own fan-out dispatch inherits
        mods.grant.issue_grant(redis, child, "run-1")
    assert child["stored_login_grant"] != parent["stored_login_grant"]
    assert ask(mods, redis, store, Rotating(store), child, "older")["ok"]


def test_a_child_gets_nothing_the_run_was_not_granted(mods):
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    dispatch(mods, tool, redis, store, Rotating(store))
    forged = {"tools": [], "mcp_tokens": {"uuid-other:atlassian_cloud": {"access_token": "x"}}}
    with mods.grant.inheriting():
        assert mods.grant.issue_grant(redis, forged, "run-1") is None
        unknown_run = {"tools": [], "mcp_tokens": {"uuid-j:atlassian_cloud": {"access_token": "x"}}}
        assert mods.grant.issue_grant(redis, unknown_run, "run-2") is None


def test_a_caller_naming_a_live_run_and_its_token_key_gets_no_grant(mods):
    """Review finding: a payload-supplied run id + mcp_tokens key must not inherit outside Main's fan-out."""
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    dispatch(mods, tool, redis, store, Rotating(store))
    replayed = {"tools": [], "mcp_tokens": {"uuid-j:atlassian_cloud": {"access_token": "x"}}}
    assert mods.grant.issue_grant(redis, replayed, "run-1") is None and "stored_login_grant" not in replayed


def test_a_forged_mark_grants_nothing(mods):
    """Review finding: the mark is a nonce Main stored; a caller-built mark (any shape) finds nothing."""
    redis = Redis()
    for forged in ({"project_id": 3, "user_id": 99, "uuids": {"uuid-victim": "jira"}}, "guessed-nonce"):
        payload = {"tools": [], "mcp_tokens": {}, "_stored_login_grantable": forged}
        assert mods.grant.issue_grant(redis, payload, "run-1") is None
        assert "stored_login_grant" not in payload and "_stored_login_grantable" not in payload


def test_parallel_dispatches_of_one_run_keep_every_login(mods):
    """Review finding: the run record is a hash, so two dispatches never overwrite each other's logins."""
    redis = Redis()
    for uuid_, type_ in (("uuid-a", "jira"), ("uuid-b", "confluence")):
        payload = {"tools": [], "mcp_tokens": {}}
        mods.grant.mark_grantable(redis, payload, 3, 7, uuid_, type_)
        mods.grant.issue_grant(redis, payload, "run-1")
    run = redis.hgetall("oauth:stored:grantrun:run-1")
    assert run["uuid-a"] == "jira" and run["uuid-b"] == "confluence"


def test_cache_hits_do_not_use_the_rate_limit(mods):
    """Review finding: only calls that reach the provider count."""
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    for _ in range(mods.grant.RATE_LIMIT * 2):
        assert ask(mods, redis, store, Rotating(store), payload, "an-older-token")["ok"]


def test_the_fingerprint_matches_the_worker(mods):
    """Review finding: the worker sends this value (indexer_worker stored_login_refresher.token_fp, same pin)."""
    assert mods.grant.token_fp("known-token") == "49e2e40e591e6135"


def test_the_rate_window_is_set_before_the_first_count(mods):
    """Review finding: incr-then-expire could leave a counter without TTL and block the credential for the run."""
    redis = Redis()
    mods.grant.within_rate(redis, "run-1", "uuid-j")
    key = "oauth:stored:rate:run-1:uuid-j"
    assert redis.ttl[key] == mods.grant.RATE_WINDOW_SECONDS and int(redis.data[key]) == 1


def test_inheriting_restores_the_outer_value(mods):
    """Review finding: nested or concurrent use must not leave the flag on (or switch an outer one off)."""
    with mods.grant.inheriting():
        with mods.grant.inheriting():
            pass
        assert mods.grant._INHERITS.get() is True   # pylint: disable=W0212
    assert mods.grant._INHERITS.get() is False   # pylint: disable=W0212


# --- review round 2 -------------------------------------------------------------------------------------------------

def test_a_refresh_finished_while_waiting_for_the_lock_is_served_not_repeated(mods):
    """Review finding: run B checks the cache (still the rejected A1), then A refreshes to A2 and releases the lock.
    B takes the lock: it must serve A2, not call Jira again with the refresh token A already rotated."""
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    rejected = token_of(payload)
    original_set = redis.set

    def set_after_a_published(key, value, *, nx=False, ex=None):
        if key.startswith("oauth:stored:lock:"):   # A finished between B's first check and B's lock
            for cache_key in [k for k in redis.data if k.startswith("oauth:stored:at:")]:
                redis.data[cache_key] = "A2"
        return original_set(key, value, nx=nx, ex=ex)

    redis.set = set_after_a_published
    provider = Rotating(store)
    provider.n = 50   # any refresh would answer at-51: the test sees it
    reply = ask(mods, redis, store, provider, payload, rejected)
    assert reply == {"ok": True, "access_token": "A2"} and provider.calls == []


def test_the_provider_call_fits_the_worker_deadline(mods):
    """Review finding: the worker waits 20 s; provider + rotation save must finish before that."""
    tool = jira_tool()
    store, redis = Store(tool), Redis()
    payload = dispatch(mods, tool, redis, store, Rotating(store))
    provider = Rotating(store)
    ask(mods, redis, store, provider, payload, token_of(payload))
    assert provider.calls[0]["timeout"] == mods.refresh.PROVIDER_TIMEOUT_S <= 10


@pytest.mark.parametrize("bad", [
    {"run_id": "x" * 500},
    {"run_id": "run-1\nforged log line"},
    {"grant": "short"},
    {"configuration_uuid": "../../etc"},
    {"rejected_token_fp": "not-hex-at-all!"},
    {"caller": {"kind": "browser", "task_name": "indexer_agent", "run_id": "run-1"}},
    {"caller": "nope"},
    {"caller": {"kind": "indexer_worker", "task_name": "indexer_agent", "run_id": "another-run"}},
])
def test_a_malformed_request_is_refused_before_any_lookup(mods, bad):
    """Review finding: the bus payload is validated (bounded ids, fingerprint format, caller) before Redis or logs."""
    model = _load_model()
    good = {"run_id": "run-1", "grant": "g" * 43, "configuration_uuid": "6beb5c6a-7641-4fa6-bb81-a08233976294",
            "rejected_token_fp": "0123456789abcdef",
            "caller": {"kind": "indexer_worker", "task_name": "indexer_agent", "run_id": "run-1"}}
    assert mods.refresh.parse_request(model, good) is not None   # the well-formed request passes
    assert mods.refresh.parse_request(model, {**good, **bad}) is None



def _load_model():
    spec = importlib.util.spec_from_file_location(
        "t7916_refresh_model", _PATH.parents[1] / "models" / "pd" / "stored_login_refresh.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.StoredLoginRefreshRequest


def test_main_finishes_inside_the_worker_wait(mods, svc):  # noqa: F811
    """Review finding: lock wait + provider call + rotation save must stay under the worker's 30 s
    (indexer_worker stored_login_refresher.TIMEOUT_S); the store RPC timeout is 5 s."""
    worst = svc.LOCK_WAIT_SECONDS + mods.refresh.PROVIDER_TIMEOUT_S + 5
    assert worst + 5 <= 30
