"""#8104: the saved login of a toolkit whose tools are loaded is decided by the real admission, as a test run's is."""
import sys
import types
import uuid
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(PLUGIN_ROOT / "tests"))

from fixtures import admission_env  # noqa: E402  pylint: disable=C0413
from fixtures.governed_credentials import Credential  # noqa: E402  pylint: disable=C0413
from fixtures.helpers import load_module_with_stubs  # noqa: E402  pylint: disable=C0413

PKG = admission_env.PKG
COOKIE = types.SimpleNamespace(type="user", id=42, reference="cookie")


@pytest.fixture(scope="module")
def ns(tmp_path_factory):
    saved = dict(sys.modules)
    ns = admission_env.install(PLUGIN_ROOT, tmp_path_factory.mktemp("load_tools"))
    ns.logins = []

    def inject(payload, _project_id, _user_id, allowed_uuids=None, defer=True):   # pylint: disable=W0613
        ns.logins.append(allowed_uuids)
        payload.setdefault("mcp_tokens", {})["server"] = {"access_token": "at"}
    stubs = {"application_tools": ["expand_toolkit_settings"], "mcp_config": ["get_mcp_internal_hosts"],
             "mcp_sign_in": ["find_sign_in_needed", "public_origin"], "mcp_tool_list_store": ["store_discovered_tools"],
             "web_search": ["shared_toolkit_error"], "predict_utils": ["inject_stored_logins"],
             "stored_oauth_tokens": ["MCP_LOGIN_KEY", "mcp_server_url"]}
    for name, functions in stubs.items():
        # the admission fixture has some of these already, with what admission itself needs from them
        stub = sys.modules.get(f"{PKG}.utils.{name}") or types.ModuleType(f"{PKG}.utils.{name}")
        for function in functions:
            setattr(stub, function, None)
        sys.modules[stub.__name__] = stub
    sys.modules[f"{PKG}.utils.predict_utils"].inject_stored_logins = inject
    sys.modules[f"{PKG}.utils.predict_utils"].STORED_LOGIN_USER_MARK = ns.adm.STORED_LOGIN_USER_MARK
    sys.modules["tools"].VaultClient = None
    ns.load = load_module_with_stubs(PLUGIN_ROOT / "utils" / "mcp_load_tools.py", f"{PKG}.utils.mcp_load_tools")
    yield ns
    sys.modules.clear()
    sys.modules.update(saved)


@pytest.fixture
def env(ns):
    ns.env.reset()
    ns.env.facts_version = 5
    ns.logins.clear()
    return ns.env


def decide(ns, env, cred, holder=COOKIE, module=None, free_form_secret=False):
    env.in_request, env.g.auth = True, holder
    try:
        return ns.load._decide_login(   # pylint: disable=W0212
            module or env.module(allow_development_runs=True), 1, 42, cred.tool(), free_form_secret)
    finally:
        env.in_request = False


def test_governance_off_uses_the_login_with_no_context(ns, env):
    tokens, context = decide(ns, env, Credential(env, uuid.uuid4()), module=env.module(governed=False))
    assert (tokens, context, ns.logins) == ({"server": {"access_token": "at"}}, None, [None])


def test_under_enforce_only_the_decided_credential_gives_a_token(ns, env):
    cred = Credential(env, uuid.uuid4())
    tokens, context = decide(ns, env, cred)
    [row] = env.query(1, ns.models.ExecutionSecurityContext)
    assert ns.logins == [{cred.uuid}] and tokens == {"server": {"access_token": "at"}}
    assert context == str(row.id) and row.caller["user_id"] == 42


@pytest.mark.parametrize("credential, holder, free_form_secret, code", [
    ({"reference": False}, COOKIE, False, "CREDENTIAL_REFERENCE_REQUIRED"),
    ({}, COOKIE, True, "CREDENTIAL_REFERENCE_REQUIRED"),
    ({}, types.SimpleNamespace(type="token", id=42), False, "TOOLKIT_RUN_TOKEN_NOT_ADMITTED"),
])
def test_under_enforce_a_refusal_gives_no_token(ns, env, credential, holder, free_form_secret, code):
    with pytest.raises(ns.adm.AdmissionDenied) as denied:
        decide(ns, env, Credential(env, uuid.uuid4(), **credential), holder, free_form_secret=free_form_secret)
    assert denied.value.reason_code == code and ns.logins == []
