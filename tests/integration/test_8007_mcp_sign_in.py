"""#8007: a toolkit call that fails for a missing or dead saved login tells the MCP client where to sign in.

Clients of MCP revision 2026-07-28 that can open URLs get a sign-in prompt and the call goes on after it; every other
client gets the link as text. The real `mcp_service`, `mcp_protocol`, `mcp_modern`, `mcp_sign_in` and `mcp_config` run
here; the platform behind them (toolkit run, credential checks, RPC) is stubbed.
"""
import importlib.util
import json
import sys
import types

import pytest

from .test_1597_mcp_tagged_versions import (  # noqa: F401  pylint: disable=W0611
    PKG, PLUGIN_ROOT, Server, agent, mcp_service_module, version,
)

pytest.importorskip("mcp.types")

TOOLKIT = {"id": 5, "name": "gh", "type": "github", "settings": {"selected_tools": ["branches"]},
           "meta": {"mcp_options": {"available_by_mcp": True}}}
EXPANDED = {"name": "gh", "settings": {"github_configuration": {
    "configuration_uuid": "u-1", "configuration_project_id": 9, "elitea_title": "my github"}}}
LINK = "https://elitea.example/app/9/credentials/all/42?connect=1"
NOT_SIGNED_IN = {"success": False, "error": "GitHub: not signed in."}
OK = {"result": "main"}


def _load(monkeypatch, name):
    spec = importlib.util.spec_from_file_location(f"{PKG}.utils.{name}", PLUGIN_ROOT / "utils" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


def _stub(monkeypatch, name, **attrs):
    module = types.ModuleType(f"{PKG}.utils.{name}")
    module.__dict__.update(attrs)
    monkeypatch.setitem(sys.modules, module.__name__, module)


class Platform:
    """One toolkit and one agent whose credential login is `state` ('ok', 'gone' or 'expired')."""

    def __init__(self, monkeypatch, service_module):
        self.state, self.can_sign_in, self.app_error, self.token = "gone", True, None, None
        self.checks, self.fresh, self.sleeps, self.runs, self.on_sleep = 0, [], [], [], None
        self.tool_result = lambda: OK if self.state == "ok" else dict(NOT_SIGNED_IN)
        self.agent_result = {"chat_history": [], "error": "Traceback (most recent call last): ..."}
        applications = [agent(1, "helper", [version(11, "base", "mcp")])]
        self.server = Server(service_module, monkeypatch, applications, toolkits=[TOOLKIT])
        self.server.service.session.__dict__.update(sign_in_wait=None, sign_in_needed=None, jrpc_response=None)
        self.session = self.server.service.session

        def do_runtool(**kwargs):
            self.runs.append(kwargs["tool_name"])
            return self.tool_result()

        def do_predict(**kwargs):
            self.runs.append("agent")
            return self.agent_result

        monkeypatch.setattr(service_module.this, "module",
                            types.SimpleNamespace(do_runtool=do_runtool, do_predict=do_predict), raising=False)

        def rows_with_lost_login(project_id, user_id, tools, fresh=False):
            self.checks += 1
            self.fresh.append(fresh)
            assert tools in ([EXPANDED], [])
            if tools and self.state != "ok":
                yield {"toolkit": "gh", "credential_uuid": "u-1", "credential_type": "github",
                       "credential_title": "my github", "login": self.state}

        rpc = types.SimpleNamespace(
            configurations_can_manage_stored_login=lambda project_id, user_id: project_id == 9 and self.can_sign_in,
            configurations_sign_in_target=lambda **kwargs: {"id": 42, "error": self.app_error})
        tools_pkg = sys.modules["tools"]
        tools_pkg.rpc_tools = types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(
            rpc=types.SimpleNamespace(timeout=lambda seconds: rpc)))
        _stub(monkeypatch, "schedule_prerun", LOGIN_EXPIRED="expired", rows_with_lost_login=rows_with_lost_login,
              version_tools=lambda *args: [EXPANDED])
        _stub(monkeypatch, "predict_utils", get_toolkit_config=lambda *args: EXPANDED,
              get_public_base_url=lambda: "https://elitea.example")
        _stub(monkeypatch, "stored_oauth_tokens", mcp_login_fits_tool=lambda tool, url: url == "https://mcp.example")
        _stub(monkeypatch, "stored_login_store",
              load_login=lambda *args: {"refresh_token": self.token} if self.token else None)
        self.sign_in = _load(monkeypatch, "mcp_sign_in")

        def sleep(seconds):
            self.sleeps.append(seconds)
            if self.on_sleep:
                self.on_sleep(len(self.sleeps))

        monkeypatch.setattr(self.sign_in.wait_for_sign_in, "__defaults__", (sleep,))
        flask = types.ModuleType("flask")   # not installed in the test environment
        flask.Request, flask.has_request_context = type("Request", (), {}), lambda: False
        flask.request = types.SimpleNamespace(host_url="http://asked.example/")
        monkeypatch.setitem(sys.modules, "flask", flask)
        _stub(monkeypatch, "mcp_session", SseSession=object)
        _load(monkeypatch, "mcp_protocol")
        self.modern = _load(monkeypatch, "mcp_modern")
        self.session.dispatch_message = lambda data: setattr(self.session, "jrpc_response", json.loads(data))

    def sign_in_done(self, *_args):
        self.state, self.token = "ok", "new"

    def request(self, method, params=None, urls=True, headers=None, version_="2026-07-28", id_=1):
        self.session.__dict__.update(sign_in_wait=None, sign_in_needed=None, jrpc_response=None)
        capabilities = {"elicitation": {"form": {}, "url": {}}} if urls else {}
        message = {"jsonrpc": "2.0", "id": id_, "method": method, "params": {**(params or {}), "_meta": {
            "io.modelcontextprotocol/protocolVersion": version_,
            "io.modelcontextprotocol/clientCapabilities": capabilities}}}
        sent = {"MCP-Protocol-Version": version_, "Mcp-Method": method, **({"Mcp-Name": params["name"]} if params else {})}
        parsed = self.modern.parse_modern(json.dumps(message).encode())
        return self.modern.handle_modern(parsed, {**sent, **(headers or {})}, self.session)

    def tool(self, name="gh_branches", **params):
        urls = params.pop("urls", True)
        body, status = self.request("tools/call", {"name": name, "arguments": {"task": "x"}, **params}, urls=urls)
        assert status == 200
        return body["result"]

    def answered(self, result, action="accept", **more):
        return self.tool(inputResponses={"sign_in": {"action": action}}, requestState=result["requestState"], **more)


@pytest.fixture()
def platform(monkeypatch, mcp_service_module):  # noqa: F811
    return Platform(monkeypatch, mcp_service_module)


def _text(result):
    assert result["isError"] is True
    return result["content"][0]["text"]


# --- the link as text (older clients) ---------------------------------------------------------------------------------

def test_an_older_client_gets_the_link_in_the_error(platform):
    platform.server.service.session.dispatch_message = platform.server.sent.append
    is_error, text = platform.server.call("gh_branches")
    assert is_error and LINK in text and "'gh'" in text and "'my github'" in text
    assert platform.runs == ["branches"]


def test_a_call_that_works_checks_no_login(platform):
    platform.state = "ok"
    assert platform.tool()["isError"] is False
    assert platform.checks == 0


def test_another_failure_of_a_signed_in_toolkit_keeps_its_own_error(platform):
    platform.state, platform.tool_result = "ok", lambda: {"error": "no such branch"}
    assert _text(platform.tool()) == "no such branch"


def test_a_governance_refusal_is_not_replaced(platform):
    platform.tool_result = lambda: {"error": "not allowed", "code": "DENIED"}
    assert _text(platform.tool()) == "not allowed"
    assert platform.checks == 0


def test_a_failed_check_keeps_the_original_error(platform, monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError("db down")
    monkeypatch.setattr(sys.modules[f"{PKG}.utils.schedule_prerun"], "rows_with_lost_login", broken)
    assert _text(platform.tool()) == "GitHub: not signed in."


def test_an_mcp_server_that_asked_for_a_sign_in_is_checked_past_the_cached_token(platform):
    platform.tool_result = lambda: {"error": "needs a sign-in", "requires_authorization": True}
    platform.tool()
    assert platform.fresh == [True]


@pytest.mark.parametrize("configured, expected", [
    ("https://elitea.example", "https://elitea.example"), ("127.0.0.1", "http://asked.example"),
    (None, "http://asked.example")])
def test_the_link_uses_the_public_address_or_else_the_requested_host(platform, monkeypatch, configured, expected):
    monkeypatch.setattr(sys.modules[f"{PKG}.utils.predict_utils"], "get_public_base_url", lambda: configured)
    assert platform.sign_in._public_origin() == expected


# --- the prompt (2026-07-28) ------------------------------------------------------------------------------------------

def test_a_client_that_opens_urls_is_prompted_and_the_call_goes_on(platform):
    first = platform.tool()
    assert first["resultType"] == "input_required"
    asked = first["inputRequests"]["sign_in"]
    assert asked["method"] == "elicitation/create"
    assert asked["params"]["mode"] == "url" and asked["params"]["url"] == LINK
    assert "content" not in first

    platform.on_sleep = platform.sign_in_done
    second = platform.answered(first)
    assert second["resultType"] == "complete" and json.loads(second["content"][0]["text"]) == "main"
    assert len(platform.sleeps) == 1 and platform.runs == ["branches", "branches"]


def test_a_sign_in_finished_before_the_retry_does_not_wait(platform):
    first = platform.tool()
    platform.sign_in_done()
    assert platform.answered(first)["isError"] is False
    assert platform.sleeps == []


def test_no_sign_in_waits_then_asks_again_and_never_runs_the_tool(platform):
    result = platform.tool()
    for prompt in (2, 3):
        result = platform.answered(result)
        assert result["resultType"] == "input_required" and result["requestState"] == str(prompt)
    assert sum(platform.sleeps) <= 2 * platform.sign_in.WAIT_SECONDS
    assert LINK in _text(platform.answered(result))
    assert platform.runs == ["branches"]


@pytest.mark.parametrize("action", ["decline", "cancel"])
def test_a_declined_prompt_ends_with_the_text_and_no_wait(platform, action):
    assert LINK in _text(platform.answered(platform.tool(), action=action))
    assert platform.sleeps == []


def test_an_expired_login_waits_for_a_new_one_not_for_the_dead_one(platform):
    platform.state, platform.token = "expired", "dead"
    first = platform.tool()
    assert "Re-login" in first["inputRequests"]["sign_in"]["params"]["message"]
    platform.on_sleep = lambda count: platform.sign_in_done() if count == 3 else None
    assert platform.answered(first)["isError"] is False
    assert len(platform.sleeps) == 3


def test_a_client_without_url_prompts_gets_the_text(platform):
    assert LINK in _text(platform.tool(urls=False))


@pytest.mark.parametrize("state", ["99", "-1", "x", "", 1, None])
def test_a_made_up_state_counts_as_no_prompt_shown(platform, state):
    assert platform.modern._prompts_shown({"requestState": state}) == 0


def test_a_viewer_is_sent_to_an_editor_and_not_prompted(platform):
    platform.can_sign_in = False
    text = _text(platform.tool())
    assert "Ask a project editor or admin" in text and "http" not in text


def test_a_credential_whose_app_is_gone_says_so(platform):
    platform.app_error = "OAuth app was removed"
    text = _text(platform.tool())
    assert "OAuth app was removed" in text and "http" not in text


def test_an_agent_gets_the_text_and_is_never_prompted_for(platform):
    text = _text(platform.tool(name="helper"))
    assert LINK in text and "may have done some steps" in text
    assert platform.runs == ["agent"]


@pytest.mark.parametrize("error, kept", [
    ("Timeout", "The agent run failed: Timeout\n"),
    ("Traceback (most recent call last):\n  File x\nToolException: GitHub: not signed in.\n",
     "The agent run failed: ToolException: GitHub: not signed in.\n")])
def test_an_agent_keeps_its_own_error_next_to_the_link(platform, error, kept):
    """A toolkit the run never used may be the one without a login, so the real reason must stay readable."""
    platform.agent_result = {"chat_history": [], "error": error}
    text = _text(platform.tool(name="helper"))
    assert text.startswith(kept) and LINK in text and "Traceback" not in text


PAUSED = {"error": None, "chat_history": [], "paused": True, "pause_type": "hitl",
          "hitl_interrupt": {"guardrail_type": "mcp_auth", "message": "MCP server x requires OAuth authorization",
                             "server_url": "https://mcp.example"}}


def test_an_agent_paused_for_an_mcp_sign_in_is_an_error_with_the_link(platform):
    platform.agent_result = PAUSED
    assert LINK in _text(platform.tool(name="helper"))
    assert platform.fresh == [True]


def test_an_agent_paused_for_a_server_with_no_linked_login_names_no_other_credential(platform):
    interrupt = {**PAUSED["hitl_interrupt"], "server_url": "https://other.example"}
    platform.agent_result = {**PAUSED, "hitl_interrupt": interrupt}
    assert _text(platform.tool(name="helper")) == "MCP server x requires OAuth authorization"


# --- the protocol -----------------------------------------------------------------------------------------------------

def test_discover_names_the_version_and_the_server(platform):
    body, status = platform.request("server/discover")
    result = body["result"]
    assert status == 200 and result["supportedVersions"] == ["2026-07-28"] and result["resultType"] == "complete"
    assert result["_meta"]["io.modelcontextprotocol/serverInfo"]["name"] and "ttlMs" in result and "cacheScope" in result


def test_the_tools_are_the_ones_the_older_protocol_lists(platform, monkeypatch):
    module = sys.modules[f"{PKG}.utils.mcp_service"]
    monkeypatch.setattr(module, "get_toolkit_schemas", lambda **kwargs: {}, raising=False)
    monkeypatch.setattr(module, "schema_for_toolkit_row", lambda *args: {}, raising=False)
    body, status = platform.request("tools/list")
    assert status == 200 and body["result"]["resultType"] == "complete"
    assert {tool["name"] for tool in body["result"]["tools"]} == {"gh_branches", "helper"}


def test_another_version_is_refused_with_the_supported_one(platform):
    body, status = platform.request("tools/list", version_="2030-01-01")
    assert status == 400 and body["error"]["code"] == -32022
    assert body["error"]["data"] == {"supported": ["2026-07-28"], "requested": "2030-01-01"}


def test_an_unknown_method_is_404(platform):
    body, status = platform.request("subscriptions/listen")
    assert status == 404 and body["error"]["code"] == -32601


@pytest.mark.parametrize("header", ["MCP-Protocol-Version", "Mcp-Method", "Mcp-Name"])
def test_a_header_that_differs_from_the_body_is_refused(platform, header):
    body, status = platform.request("tools/call", {"name": "gh_branches"}, headers={header: "other"})
    assert status == 400 and body["error"]["code"] == -32020 and platform.runs == []


def test_an_encoded_name_header_is_decoded(platform):
    platform.state = "ok"
    _, status = platform.request("tools/call", {"name": "gh_branches"},
                                 headers={"Mcp-Name": "=?base64?Z2hfYnJhbmNoZXM=?="})
    assert status == 200


@pytest.mark.parametrize("raw", [
    b"", b"[]", b"not json",
    b'{"id": 1, "method": "tools/list", "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28"}}}', b'{"id": 1, "result": {}}', b'{"id": 1, "method": "tools/list", "params": []}',
    b'{"id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}',
    b'{"id": 1, "method": "tools/call", "params": {"name": "x", "_meta": {"progressToken": 2}}}'])
def test_messages_of_the_older_protocol_are_left_to_its_code(platform, raw):
    assert platform.modern.parse_modern(raw) is None


@pytest.mark.parametrize("config, enabled", [
    ({}, True), ({"mcp_exposure": None}, True), ({"mcp_exposure": {"enabled": True}}, True),
    ({"mcp_exposure": {"protocol_2026_07_28": False}}, False)])
def test_the_switch_is_on_by_default_and_read_live(monkeypatch, platform, config, enabled):
    module = _load(monkeypatch, "mcp_config")
    monkeypatch.setattr(module, "_current_module",
                        lambda: types.SimpleNamespace(descriptor=types.SimpleNamespace(config=config)))
    assert module.is_mcp_modern_protocol_enabled() is enabled


def test_the_admin_switch_writes_the_key_the_code_reads():
    field = json.loads((PLUGIN_ROOT / "admin_schema.json").read_text())["properties"]["mcp_protocol_2026_07_28"]
    assert (field["path"], field["default"], field["requires_restart"]) == (
        "mcp_exposure.protocol_2026_07_28", True, False)
