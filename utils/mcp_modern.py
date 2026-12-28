"""MCP revision 2026-07-28 (#8007): no handshake, and a call that needs its user is answered with `input_required`."""
import base64
import json
from typing import Optional

from .mcp_sign_in import WAIT_SECONDS

VERSION = "2026-07-28"
META = "io.modelcontextprotocol/"
SIGN_IN_KEY = "sign_in"
MAX_PROMPTS = 3
METHOD_NOT_FOUND, INVALID_PARAMS, INTERNAL_ERROR = -32601, -32602, -32603
HEADER_MISMATCH, UNSUPPORTED_VERSION = -32020, -32022


def parse_modern(raw: bytes) -> Optional[dict]:
    """The JSON-RPC message when it is of the per-request revision; None leaves it to the `initialize`-based code."""
    try:
        message = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(message, dict) or message.get("jsonrpc") != "2.0" or not isinstance(message.get("method"), str):
        return None
    params = message.get("params")
    meta = params.get("_meta") if isinstance(params, dict) else None
    return message if isinstance(meta, dict) and f"{META}protocolVersion" in meta else None


def _error(message: dict, status: int, code: int, text: str, data: Optional[dict] = None) -> tuple:
    error = {"code": code, "message": text, **({"data": data} if data else {})}
    return {"jsonrpc": "2.0", "id": message.get("id"), "error": error}, status


def _decoded(value: str) -> str:
    if not (value.startswith("=?base64?") and value.endswith("?=")):
        return value
    try:
        return base64.b64decode(value[9:-2], validate=True).decode()
    except ValueError:
        return value


def _header_mismatch(message: dict, headers) -> Optional[str]:
    params = message["params"]
    expected = {"MCP-Protocol-Version": params["_meta"][f"{META}protocolVersion"], "Mcp-Method": message["method"]}
    if message["method"] == "tools/call":
        expected["Mcp-Name"] = params.get("name")
    return next((name for name, value in expected.items() if _decoded(headers.get(name) or "") != value), None)


def _shows_urls(params: dict) -> bool:
    capabilities = params["_meta"].get(f"{META}clientCapabilities")
    elicitation = capabilities.get("elicitation") if isinstance(capabilities, dict) else None
    return isinstance(elicitation, dict) and "url" in elicitation


def _prompts_shown(params: dict) -> int:
    # The state is only this counter: a changed one shows its sender more or fewer prompts, nothing else
    state = params.get("requestState")
    return int(state) if isinstance(state, str) and state in {str(n) for n in range(1, MAX_PROMPTS + 1)} else 0


def _sign_in_request(needed, shown: int) -> dict:
    return {
        "resultType": "input_required",
        "inputRequests": {SIGN_IN_KEY: {"method": "elicitation/create", "params": {
            "mode": "url", "url": needed.url, "message": needed.prompt}}},
        "requestState": str(shown + 1),
    }


def _call_tool(message: dict, session, dispatch) -> tuple:
    params = message["params"]
    responses, declined = params.get("inputResponses"), False
    if isinstance(responses, dict) and isinstance(responses.get(SIGN_IN_KEY), dict):
        declined = responses[SIGN_IN_KEY].get("action") != "accept"
        session.sign_in_wait = 0 if declined else WAIT_SECONDS
    answer, status = dispatch({"name": params.get("name"), "arguments": params.get("arguments") or {}})
    needed, shown = session.sign_in_needed, _prompts_shown(params)
    if "result" in answer and needed and needed.url and not declined and shown < MAX_PROMPTS and _shows_urls(params):
        answer = {**answer, "result": _sign_in_request(needed, shown)}
    return answer, status


def handle_modern(message: dict, headers, session) -> tuple:
    """(body, HTTP status) of one message of the per-request revision."""
    from .mcp_protocol import handle_post_request  # pylint: disable=C0415
    from .mcp_service import server_identity  # pylint: disable=C0415
    if "id" not in message:
        return "", 202
    version = message["params"]["_meta"][f"{META}protocolVersion"]
    if version != VERSION:
        return _error(message, 400, UNSUPPORTED_VERSION, "Unsupported protocol version",
                      {"supported": [VERSION], "requested": version})
    if mismatch := _header_mismatch(message, headers):
        return _error(message, 400, HEADER_MISMATCH, f"Header mismatch: {mismatch} is missing or differs from the body")

    def dispatch(params: dict) -> tuple:
        request = {"jsonrpc": "2.0", "id": message["id"], "method": message["method"], "params": params}
        body, status = handle_post_request(json.dumps(request).encode(), session)
        if "jsonrpc" not in body:
            return _error(message, status, INTERNAL_ERROR if status >= 500 else INVALID_PARAMS,
                          str(body.get("error") or "Invalid request"))
        return body, status

    method, (server_info, instructions) = message["method"], server_identity(session)
    if method == "server/discover":
        answer, status = {"jsonrpc": "2.0", "id": message["id"], "result": {
            "supportedVersions": [VERSION], "capabilities": {"tools": {}}, "instructions": instructions}}, 200
    elif method == "tools/list":
        answer, status = dispatch({})
    elif method == "tools/call":
        answer, status = _call_tool(message, session, dispatch)
    else:
        return _error(message, 404, METHOD_NOT_FOUND, f"Method not found: {method}")
    if "result" not in answer:
        return answer, status
    result = {"resultType": "complete", **answer["result"]}
    if method != "tools/call":
        result.update(ttlMs=0, cacheScope="private")
    result["_meta"] = {**(result.get("_meta") or {}), f"{META}serverInfo": server_info}
    return {**answer, "result": result}, status
