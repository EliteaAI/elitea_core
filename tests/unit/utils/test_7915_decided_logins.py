"""#7915: under enforce the stored-login tokens are injected at dispatch, after the credential-use decision."""
import ast
import pathlib
from types import SimpleNamespace

import pytest

UTILS = pathlib.Path(__file__).resolve().parents[3] / "utils"


def _functions(path, *names):
    """The named top-level functions of a module, compiled alone (admission.py needs the whole platform to import)."""
    source = (UTILS / path).read_text()
    nodes = [n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name in names]
    namespace = {}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), path, "exec"), namespace)  # noqa: S102
    return namespace


@pytest.fixture
def adm():
    return _functions("admission.py", "_allowed_login_uuids", "_inject_decided_logins")


def _view(bindings=(), children=None):
    return SimpleNamespace(allowed_bindings=list(bindings), children=children or {})


def test_the_allowed_set_holds_the_runs_and_its_sub_agents_decisions(adm):
    view = _view([{"configuration_uuid": "u-1"}, {"configuration_uuid": None}],
                 {"1:2": [{"configuration_uuid": "u-2"}]})

    assert adm["_allowed_login_uuids"](view) == {"u-1", "u-2"}


def test_a_run_with_no_decisions_allows_nothing(adm):
    assert adm["_allowed_login_uuids"](_view()) == set()


def test_no_user_no_injection(adm, monkeypatch):
    calls = []
    monkeypatch.setattr("builtins.__import__", _import_with(SimpleNamespace(
        inject_stored_logins=lambda *a, **k: calls.append(1))))

    adm["_inject_decided_logins"]({}, {}, 3, None, {"u"})

    assert calls == []


def test_the_injection_receives_the_allowed_set(adm, monkeypatch):
    seen = {}
    fake = SimpleNamespace(inject_stored_logins=lambda payload, project_id, user_id, allowed_uuids=None, defer=True:
                           seen.update(project=project_id, user=user_id, allowed=allowed_uuids, defer=defer))
    monkeypatch.setattr("builtins.__import__", _import_with(fake))

    adm["_inject_decided_logins"]({}, {}, 3, 12, {"u-1"})

    assert seen == {"project": 3, "user": 12, "allowed": {"u-1"}, "defer": False}


def _import_with(fake):
    real = __import__

    def fake_import(name, globals=None, locals=None, fromlist=(), level=0):  # noqa: A002
        if level == 1 and name == "predict_utils":
            return fake
        return real(name, globals, locals, fromlist, level)
    return fake_import


# --- wiring guards: the order and the hooks are what the guarantee rests on ------------------------------------------

def _source(name):
    return (UTILS / name).read_text()


def test_the_injection_follows_the_seal_and_precedes_the_run_token():
    source = _source("admission.py")
    seal = source.index("_seal_dispatch(view_payload, lambda: view.allowed_bindings")
    inject = source.index("_inject_decided_logins(payload, view_payload, admission.project_id, login_user")
    token = source.index("if not _deliver_run_token(payload, lambda internal: internal_obo.mint_for_admission(")

    assert seal < inject < token


def test_an_inherited_dispatch_uses_only_its_parents_decisions():
    source = _source("admission.py")
    start = source.index("own_ref = _seal_inherited(")
    inherited = source[start:source.index("if unavailable:", start)]

    assert "_inject_decided_logins(" in inherited and "parent_entries" in inherited


def test_the_mark_never_reaches_the_worker():
    source = _source("admission.py")
    assert "STORED_LOGIN_USER_MARK" in source[source.index("PLATFORM_KWARGS = ("):source.index("def strip_platform_fields")]
    assert "payload.pop(STORED_LOGIN_USER_MARK, None)" in source


def test_a_governed_payload_carries_the_mark_instead_of_tokens():
    source = _source("predict_utils.py")
    helper = source[source.index("def inject_stored_logins("):source.index("def generate_predict_payload(")]

    assert "is_governed(this.module)" in helper
    assert "strip_mcp_login_secrets(collect_payload_tools(payload))" in helper
    assert helper.index("payload[STORED_LOGIN_USER_MARK]") < helper.index("inject_stored_oauth_tokens(")
