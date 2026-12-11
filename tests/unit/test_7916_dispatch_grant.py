"""#7916: the run's mid-run refresh grant is issued by the real dispatch wrapper of module.py.

Scenario: a stored login's token went on the payload (the injector marks it grantable). The real
``_maintenance_gated_start_task`` admits the dispatch and then issues the grant: the worker gets only a random secret,
Redis keeps its hash with the credential uuid, and the Main-internal mark never reaches the worker. A grant a caller
put on the payload is never passed on.
"""
import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(PLUGIN_ROOT / "tests"))

from fixtures import admission_env  # noqa: E402  pylint: disable=C0413
from fixtures.dispatch_wrapper import Original, build_wrapper  # noqa: E402  pylint: disable=C0413

MARK = "_stored_login_grantable"


@pytest.fixture(scope="module")
def ns(tmp_path_factory):
    saved = dict(sys.modules)
    installed = admission_env.install(PLUGIN_ROOT, tmp_path_factory.mktemp("t7916_dispatch"))
    for name in ("stored_login_grant", "stored_login_refresh"):   # what the wrapper imports for the grant
        spec = importlib.util.spec_from_file_location(f"{admission_env.PKG}.utils.{name}",
                                                      PLUGIN_ROOT / "utils" / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
    yield installed
    sys.modules.clear()
    sys.modules.update(saved)


@pytest.fixture
def env(ns):
    ns.env.reset()
    redis = ns.env.redis
    redis.setex = lambda key, ttl, value: redis.set(key, value, ex=ttl)   # the harness fake has set(ex=) only
    redis.hset = lambda key, mapping: redis.values.setdefault(key, {}).update(mapping)
    return ns.env


def dispatch(ns, env, payload, governed=False):
    original = Original()
    wrapper = build_wrapper(ns, env.module(governed=governed), original)
    call = {"args": ["s", "m"], "kwargs": copy.deepcopy(payload), "pool": "agents", "meta": {"project_id": 1}}
    assert wrapper("indexer_agent", **call) == "task-1"
    [(_args, sent)] = original.calls
    return sent["kwargs"]


def grants(env):
    return {k: json.loads(v) for k, v in env.redis.values.items() if k.startswith("oauth:stored:grant:")}


def test_a_forged_mark_from_the_caller_grants_nothing(ns, env):
    forged = {"project_id": 1, "user_id": 42, "uuids": {"uuid-victim": "jira"}}
    sent = dispatch(ns, env, {"project_id": 1, "message_id": 8, "tools": [], MARK: forged})
    assert MARK not in sent and "stored_login_grant" not in sent and grants(env) == {}


def test_a_grantable_login_gets_a_grant_and_the_mark_stays_in_main(ns, env):
    payload = {"project_id": 1, "message_id": 5, "tools": []}
    sys.modules[f"{admission_env.PKG}.utils.stored_login_grant"].mark_grantable(env.redis, payload, 1, 42, "uuid-j", "jira")
    sent = dispatch(ns, env, payload)
    assert MARK not in sent
    secret = sent["stored_login_grant"]
    [(key, grant)] = grants(env).items()
    assert key.startswith(f"oauth:stored:grant:{sent['_elitea_predict_run_id']}:") and secret not in key
    assert grant == {"uuids": {"uuid-j": "jira"}, "project_id": 1, "user_id": 42, "context_ref": None}


def test_a_caller_supplied_grant_never_reaches_the_worker(ns, env):
    sent = dispatch(ns, env, {"project_id": 1, "message_id": 6, "tools": [], "stored_login_grant": "forged"})
    assert "stored_login_grant" not in sent and grants(env) == {}


def test_a_run_without_stored_logins_gets_nothing(ns, env):
    sent = dispatch(ns, env, {"project_id": 1, "message_id": 7, "tools": []})
    assert "stored_login_grant" not in sent and grants(env) == {}
