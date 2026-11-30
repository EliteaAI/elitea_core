"""Debug logging in ``routes/ui_host.py`` must redact provider header values."""

import ast
import copy
import pathlib
import textwrap

import pytest

pytestmark = pytest.mark.unit

UI_HOST_PY = pathlib.Path(__file__).resolve().parents[2] / "routes" / "ui_host.py"
SOURCE = UI_HOST_PY.read_text()
TREE = ast.parse(SOURCE)

HELPER_NAMES = (
    "_redact_ui_headers",
    "_redact_provider_ui",
    "_redact_provider_configuration",
)


def _load_helpers():
    namespace = {}
    for node in TREE.body:
        if isinstance(node, ast.Assign):
            targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if targets == ["_REDACTED"]:
                exec(textwrap.dedent(ast.get_source_segment(SOURCE, node)), namespace)  # noqa: S102
        elif isinstance(node, ast.FunctionDef) and node.name in HELPER_NAMES:
            exec(textwrap.dedent(ast.get_source_segment(SOURCE, node)), namespace)  # noqa: S102
    for name in HELPER_NAMES:
        assert name in namespace, f"{name} not found in routes/ui_host.py"
    return namespace


HELPERS = _load_helpers()
redact_ui_headers = HELPERS["_redact_ui_headers"]
redact_provider_ui = HELPERS["_redact_provider_ui"]
redact_provider_configuration = HELPERS["_redact_provider_configuration"]


def test_redact_provider_configuration_preserves_dynamic_types_and_hides_secrets():
    raw = {
        "provided_ui": [
            {
                "name": "ui",
                "path": "/ui",
                "headers": {
                    "X-User-Id": {"type": "user_id"},
                    "X-Project-Id": {"type": "project_id", "secret_hint": "leak-me"},
                    "X-Questionnaire-Proxy-Secret": "super-secret-proxy-value",
                    "Authorization": "Bearer top-secret-token",
                    "X-Numeric-Header": 12345,
                },
                "options": {"ssl_verify": False},
            }
        ],
        "headers": {"X-Api-Key": "root-api-key"},
    }
    snapshot = copy.deepcopy(raw)

    result = redact_provider_configuration(raw)

    assert raw == snapshot
    ui = result["provided_ui"][0]
    assert ui["name"] == "ui"
    assert ui["path"] == "/ui"
    assert ui["options"] == {"ssl_verify": False}
    assert ui["headers"] == {
        "X-User-Id": {"type": "user_id"},
        "X-Project-Id": {"type": "project_id", "secret_hint": "<redacted>"},
        "X-Questionnaire-Proxy-Secret": "<redacted>",
        "Authorization": "<redacted>",
        "X-Numeric-Header": "<redacted>",
    }
    assert result["headers"] == {"X-Api-Key": "<redacted>"}
    rendered = repr(result)
    for secret in ("super-secret-proxy-value", "top-secret-token", "root-api-key", "leak-me", "12345"):
        assert secret not in rendered


def test_redact_provider_configuration_supports_mapping_provided_ui():
    raw = {
        "provided_ui": {
            "api": {
                "name": "api",
                "path": "/backend",
                "headers": {"X-Proxy-Secret": "mapped-secret"},
            }
        }
    }
    result = redact_provider_configuration(raw)
    assert result["provided_ui"]["api"]["headers"] == {"X-Proxy-Secret": "<redacted>"}
    assert "mapped-secret" not in repr(result)


@pytest.mark.parametrize(
    "value",
    [None, {}, "not-a-dict", {"provided_ui": None}, {"provided_ui": ["bad"]}, {"headers": "bad"}],
)
def test_redact_helpers_handle_malformed_inputs(value):
    assert redact_provider_configuration(value) == value
    assert redact_provider_ui(value) == value


@pytest.mark.parametrize("value", [None, {}, "not-a-dict", ["bad"]])
def test_redact_ui_headers_handles_non_mapping_inputs(value):
    assert redact_ui_headers(value) == value


def _ui_host_log_calls():
    calls = []
    for node in ast.walk(TREE):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name) and node.func.value.id == "log"):
            calls.append(node)
    return calls


def test_ui_host_logs_do_not_expose_raw_provider_headers():
    calls = _ui_host_log_calls()
    forbidden_names = {"provider_uis", "provider_ui", "provider_ui_headers", "headers", "request_headers"}

    by_message = {}
    for call in calls:
        if call.args and isinstance(call.args[0], ast.Constant) and isinstance(call.args[0].value, str):
            by_message.setdefault(call.args[0].value, []).append(call)
        for arg in call.args[1:]:
            if isinstance(arg, ast.Name):
                assert arg.id not in forbidden_names, f"line {call.lineno} logs raw {arg.id}"
            assert "provider.configuration" not in ast.unparse(arg) or "_redact_provider_configuration" in ast.unparse(arg), (
                f"line {call.lineno} logs raw provider.configuration"
            )

    cfg_calls = by_message.get("Provider configuration: %s", [])
    assert len(cfg_calls) == 1
    assert isinstance(cfg_calls[0].args[1], ast.Call)
    assert getattr(cfg_calls[0].args[1].func, "id", None) == "_redact_provider_configuration"

    ui_calls = by_message.get("Provider UIs: %s", [])
    assert len(ui_calls) == 1
    comp = ui_calls[0].args[1]
    assert isinstance(comp, ast.DictComp)
    assert isinstance(comp.value, ast.Call)
    assert getattr(comp.value.func, "id", None) == "_redact_provider_ui"
