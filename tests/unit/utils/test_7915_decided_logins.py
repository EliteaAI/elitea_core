"""#7915: the helpers ``admit_dispatch`` uses to inject stored-login tokens after the credential-use decision.

The order (after the seal) and the filtering through the real ``admit_dispatch`` are covered by
``tests/unit/test_7915_dispatch_injection.py``. Here only the two helpers, compiled on their own because
admission.py needs the whole platform to import; the injector they call is a stand-in module.
"""
import ast
import pathlib
import sys
import types
from types import SimpleNamespace

import pytest

UTILS = pathlib.Path(__file__).resolve().parents[3] / "utils"
PKG = "t7915_decided_logins"


@pytest.fixture
def adm(monkeypatch):
    """``_allowed_login_uuids`` and ``_inject_decided_logins`` as a module of a stand-in package, so the helper's
    ``from .predict_utils import inject_stored_logins`` resolves to the recorder below."""
    package = types.ModuleType(PKG)
    package.__path__ = []
    monkeypatch.setitem(sys.modules, PKG, package)
    calls = []
    monkeypatch.setitem(sys.modules, f"{PKG}.predict_utils", SimpleNamespace(
        inject_stored_logins=lambda payload, project_id, user_id, allowed_uuids=None, defer=True: calls.append(
            {"payload": payload, "project_id": project_id, "user_id": user_id, "allowed": allowed_uuids,
             "defer": defer})))
    source = (UTILS / "admission.py").read_text()
    nodes = [n for n in ast.parse(source).body
             if isinstance(n, ast.FunctionDef) and n.name in ("_allowed_login_uuids", "_inject_decided_logins")]
    module = types.ModuleType(f"{PKG}.admission")
    module.__package__ = PKG
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "admission.py", "exec"), module.__dict__)  # noqa: S102
    module.calls = calls
    return module


def _view(bindings=(), children=None):
    return SimpleNamespace(allowed_bindings=list(bindings), children=children or {})


def test_the_allowed_set_holds_the_runs_and_its_sub_agents_decisions(adm):
    view = _view([{"configuration_uuid": "u-1"}, {"configuration_uuid": None}],
                 {"1:2": [{"configuration_uuid": "u-2"}]})

    assert adm._allowed_login_uuids(view) == {"u-1", "u-2"}


def test_a_run_with_no_decisions_allows_nothing(adm):
    assert adm._allowed_login_uuids(_view()) == set()


def test_no_user_no_injection(adm):
    adm._inject_decided_logins({}, {}, 3, None, {"u"})

    assert adm.calls == []


def test_the_injection_receives_the_allowed_set_and_does_not_defer_again(adm):
    adm._inject_decided_logins({}, {}, 3, 12, {"u-1"})

    [call] = adm.calls
    assert (call["project_id"], call["user_id"], call["allowed"], call["defer"]) == (3, 12, {"u-1"}, False)


def test_a_toolkit_run_gets_the_tokens_found_on_its_view(adm):
    # a toolkit run is decided on a view of its one toolkit: the tokens found there go back onto the real payload
    payload, view = {}, {"tools": []}
    adm.calls.clear()
    sys.modules[f"{PKG}.predict_utils"].inject_stored_logins = \
        lambda payload, project_id, user_id, allowed_uuids=None, defer=True: payload.setdefault(
            "mcp_tokens", {}).update({"u-1:atlassian_dc": {"access_token": "at"}})

    adm._inject_decided_logins(payload, view, 3, 12, {"u-1"})

    assert payload["mcp_tokens"] == {"u-1:atlassian_dc": {"access_token": "at"}}
