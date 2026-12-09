"""#7915: under enforce the stored-login tokens are injected at dispatch, by the real ``admit_dispatch``.

The admission, the credential decision and the seal run for real against the SQLite harness
(``fixtures/admission_env.py``). Only the injector is a recorder: it shows which credentials Main would give a token
to, and when. The point is behaviour: an allowed credential is passed on, a run that is refused gets nothing, the
injection sees the sealed payload (so it runs after the seal), and the mark never reaches a worker.
"""
import sys
import types
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(PLUGIN_ROOT / "tests"))

from fixtures import admission_env  # noqa: E402  pylint: disable=C0413
from fixtures.governed_credentials import (  # noqa: E402  pylint: disable=C0413
    call_kwargs, payload_of, seeded,
)

MARK = "_governed_stored_login_user"


@pytest.fixture(scope="module")
def ns(tmp_path_factory):
    saved = dict(sys.modules)
    yield admission_env.install(PLUGIN_ROOT, tmp_path_factory.mktemp("t7915_dispatch"))
    sys.modules.clear()
    sys.modules.update(saved)


@pytest.fixture
def env(ns):
    ns.env.reset()
    return ns.env


@pytest.fixture
def injector(monkeypatch):
    """Stands in for ``predict_utils.inject_stored_logins``: records each call and what the payload looked like."""
    calls = []

    def inject(payload, project_id, user_id, allowed_uuids=None, defer=True):
        tools = ((payload.get("application") or {}).get("version_details") or {}).get("tools") or []
        sealed = [bool(((tool.get("settings") or {}).get("credentials") or {}).get("credential_slot")) for tool in tools]
        calls.append({"project_id": project_id, "user_id": user_id, "allowed": allowed_uuids, "defer": defer,
                      "sealed": sealed})
    monkeypatch.setitem(sys.modules, f"{admission_env.PKG}.utils.predict_utils",
                        types.SimpleNamespace(inject_stored_logins=inject))
    return calls


def _marked_call(*credentials):
    call = call_kwargs(payload_of(*credentials))
    call["kwargs"][MARK] = 42
    return call


def test_an_allowed_credential_is_handed_to_the_injector_after_the_seal(ns, env, injector):
    cred = seeded(env)
    call = _marked_call(cred)

    ns.adm.admit_dispatch(env.module(), "indexer_agent", call, env.request())

    [made] = injector
    assert made["allowed"] == {cred.uuid}       # exactly the decided credential
    assert made["defer"] is False and made["user_id"] == 42
    assert made["sealed"] == [True]             # it saw the sealed payload: the injection follows the seal
    assert MARK not in call["kwargs"]


def test_a_refused_run_gives_no_token_to_anyone(ns, env, injector):
    cred = seeded(env, grants=False)            # registered, but no grant for this user
    call = _marked_call(cred)

    with pytest.raises(ns.exceptions.AdmissionDenied) as refused:
        ns.adm.admit_dispatch(env.module(), "indexer_agent", call, env.request())

    assert refused.value.reason_code == "DENIED_GRANT"
    assert injector == []


def test_a_task_that_is_not_admitted_drops_the_mark(ns, env, injector):
    # the MCP connection test is not admitted: the mark must never reach the worker, and nothing is injected here
    call = {"kwargs": {MARK: 42, "toolkit_config": {}}, "meta": {}}

    assert ns.adm.admit_dispatch(env.module(), "indexer_test_mcp_connection", call, None) is None

    assert MARK not in call["kwargs"]
    assert injector == []
