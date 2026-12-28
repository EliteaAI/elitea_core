"""Loads the tools of a saved remote MCP toolkit for a call a model may make (#8104).

The caller names the toolkit only: the server, the headers and the login come from the saved toolkit. The worker
connects to public addresses only, plus the hosts an administrator allowed.
"""
import json
import re
from urllib.parse import urlsplit

from pylon.core.tools import log
from tools import VaultClient, db

from . import internal_obo
from .admission import TOOLKIT_TASK, admit_dispatch, track_context
from .application_tools import expand_toolkit_settings
from .credential_slots import has_free_form_secret, mark_free_form_secret
from .exceptions import AdmissionDenied, PoolSaturationError
from .mcp_config import get_mcp_internal_hosts
from .mcp_sign_in import find_sign_in_needed, public_origin
from .mcp_tool_list_store import store_discovered_tools
from .predict_utils import STORED_LOGIN_USER_MARK
from .run_id import stamp_predict_run_id
from .stored_oauth_tokens import MCP_LOGIN_KEY, mcp_server_url
from .web_search import shared_toolkit_error
from ..models.elitea_tools import EliteATool
from ..models.pd.admission import ENTRY_TOOLKIT_TEST, admission_request_from
from ..models.pd.task_envelope import attach_envelope

LOAD_TASK = "indexer_mcp_load_toolkit_tools"   # a worker that cannot check the address does not have this task
CONNECT_SECONDS = 40   # MCP clients give up on a silent HTTP call after about 60 s
WAIT_SECONDS = 50


def load_toolkit_tools(module, project_id: int, user_id: int, toolkit_id: int) -> tuple:
    """``(answer, status)``. The caller's right to edit the toolkit was checked by the endpoint."""
    with db.with_project_schema_session(project_id) as session:
        row = session.query(EliteATool).filter(EliteATool.id == toolkit_id).first()
        if row is None:
            return {"error": f"No such toolkit with id {toolkit_id}"}, 404
        type_, name, stored, meta = row.type, row.name, dict(row.settings or {}), row.meta
    if share_error := shared_toolkit_error(project_id, user_id, type_, stored, meta):
        return {"error": share_error}, 403
    if type_ != "mcp" and not type_.startswith("mcp_"):
        return {"error": f"Toolkit {toolkit_id} is not a remote MCP toolkit"}, 400

    settings, internal_hosts = _connection(module, type_, stored)
    if not settings.get("url"):
        return {"error": f"Toolkit {toolkit_id} has no server URL"}, 400
    if settings["headers"] is None:
        return {"error": f"The headers of toolkit {toolkit_id} are not a JSON object"}, 400
    toolkit = {"id": toolkit_id, "type": type_, "name": name, "toolkit_name": name, "settings": settings}
    if internal_obo.has_internal_mcp({"tools": [toolkit]}) or internal_obo.inspect_internal_mcp({"tools": [toolkit]}):
        return {"error": "This toolkit connects to Elitea itself. Load its tools on the toolkit page."}, 400
    free_form_secret = has_free_form_secret(module, {"project_id": project_id, "tools": [toolkit]})
    if settings.get(MCP_LOGIN_KEY):
        try:
            toolkit["settings"] = expand_toolkit_settings("mcp", settings, project_id=project_id, user_id=user_id)
        except Exception as exc:  # pylint: disable=W0703
            log.warning("Toolkit %s: its saved MCP login could not be read (%s)", toolkit_id, type(exc).__name__)
            return {"error": "The saved login of this toolkit is not available to you. Check it on the toolkit page."}, 400

    try:
        tokens, context_ref = _decide_login(module, project_id, user_id, toolkit, free_form_secret)
    except AdmissionDenied as denied:
        return {"code": denied.reason_code, "message": denied.message}, 403

    result = _ask_worker(module, project_id, user_id, toolkit_id, context_ref, {
        "url": settings["url"], "headers": settings["headers"], "mcp_tokens": tokens, "internal_hosts": internal_hosts,
        "ssl_verify": settings.get("ssl_verify") is not False, "timeout": CONNECT_SECONDS,
    })
    if result is None:
        return {"error": "The MCP server did not answer in time"}, 408
    if result.get("requires_authorization"):
        return _sign_in_answer(project_id, user_id, toolkit), 409
    if not result.get("success"):
        return {"error": result.get("error") or "The tools could not be loaded"}, 400
    tools = result.get("tools") or []
    answer = {
        "tools": [{"name": tool.get("name"), "description": tool.get("description") or ""} for tool in tools],
        "tools_stored": store_discovered_tools(project_id, user_id, toolkit_id, requested_settings=stored, tools=tools),
    }
    if not answer["tools_stored"]:
        answer["note"] = "The list was not saved on the toolkit: it is empty, the toolkit was changed meanwhile, or " \
                         "it was read with a private login."
    if result.get("warning"):
        answer["warning"] = result["warning"]
    return answer, 200


def _connection(module, type_: str, stored: dict) -> tuple:
    """The settings the connection needs, and the hosts it may reach although they are internal."""
    source, internal_hosts = stored, get_mcp_internal_hosts()
    if type_ != "mcp":
        # A pre-configured server is chosen by an administrator: a URL on the toolkit is not used, as at run time
        url = mcp_server_url({"type": type_, "settings": stored})
        source = module.resolve_mcp_prebuilt_settings({"toolkit_type": type_, **stored, "url": url})
        internal_hosts = [*internal_hosts, urlsplit(url or "").hostname or ""]
    headers = source.get("headers") or {}
    if isinstance(headers, str):
        try:
            headers = json.loads(headers)
        except ValueError:
            headers = None
    settings = {"url": source.get("url"), "headers": dict(headers) if isinstance(headers, dict) else None,
                "ssl_verify": source.get("ssl_verify")}
    for key in (MCP_LOGIN_KEY, "server_name"):   # the name matches a saved login to a pre-configured server
        if stored.get(key):
            settings[key] = stored[key]
    return settings, internal_hosts


def _decide_login(module, project_id: int, user_id: int, toolkit: dict, free_form_secret: bool) -> tuple:
    """``(tokens, context_ref)``: the access token of the saved login, decided as a test run of this toolkit is."""
    effective = module.governance_effective
    payload = {"project_id": project_id, "toolkit_config": toolkit, STORED_LOGIN_USER_MARK: user_id}
    attach_envelope(payload, effective.profile.profile)
    mark_free_form_secret(payload, free_form_secret)
    call = {"kwargs": payload, "meta": {"project_id": project_id}}
    stamp_predict_run_id(call)
    admission = admission_request_from(
        module, sid=None, project_id=project_id, binding_project_id=project_id, version_row=None,
        run_kind="interactive", entry_point=ENTRY_TOOLKIT_TEST, toolkit_id=toolkit["id"])
    context_ref = admit_dispatch(module, TOOLKIT_TASK, call, admission, effective)
    return payload.get("mcp_tokens") or {}, context_ref


def _ask_worker(module, project_id, user_id, toolkit_id, context_ref, connection: dict):  # pylint: disable=R0913
    """The worker's result, or None when it did not come in time."""
    task_id = None
    try:
        connection = {**connection, "headers": dict(connection["headers"])}   # the toolkit keeps the references
        VaultClient(project_id).unsecret(connection["headers"])
        task_id = module.task_node.start_task(
            LOAD_TASK, args=[None, None], kwargs={**connection, "project_id": project_id, "user_id": user_id},
            pool="agents",
            meta={"task_name": LOAD_TASK, "project_id": project_id, "toolkit_id": toolkit_id, "user_id": user_id,
                  "llm_free": True, "user_input_preview": f"load the tools of MCP toolkit {toolkit_id}",
                  "user_context": {"user_id": user_id, "project_id": project_id}},
        )
    finally:
        if context_ref:   # closed when the task ends, or now if none started
            track_context(module, task_id, project_id, context_ref)
    if task_id is None:
        log.warning("No worker took %s (project %s)", LOAD_TASK, project_id)
        raise PoolSaturationError(pool="agents", retry_after=5)
    result = module.task_node.join_task(task_id, timeout=WAIT_SECONDS)
    if result is ...:
        module.task_node.stop_task(task_id)
        return None
    if not isinstance(result, dict):
        return {}
    return {**result, "error": _masked(result.get("error"), connection)}


def _masked(text, connection: dict) -> str:
    """The worker's error text without the headers and tokens of the connection, and without the query of a URL.
    The worker masks it as well; an older or another build may not."""
    secrets = [*connection["headers"].values()]
    for token in (connection["mcp_tokens"] or {}).values():
        secrets += [token.get("access_token"), token.get("fallback_access_token")] if isinstance(token, dict) else [token]
    text = str(text or "")
    for value in filter(None, secrets):
        for secret in (str(value).strip(), *str(value).split()[-1:]):
            text = re.sub(rf"(?<!\w){re.escape(secret)}(?!\w)", "***", text) if secret else text
    return re.sub(r"(https?://)(?:[^\s/@'\"<>]+@)?([^\s?#'\"<>]+)(?:[?#][^\s'\"<>)]*)?", r"\1\2", text)


def _sign_in_answer(project_id: int, user_id: int, toolkit: dict) -> dict:
    needed = find_sign_in_needed(project_id, user_id, lambda: [toolkit], fresh=True)
    if needed is not None:
        return {"error": needed.text(), "requires_authorization": True, "sign_in_url": needed.url}
    url = f"{public_origin()}/app/{project_id}/mcps/all/{toolkit['id']}"
    return {"error": "The MCP server needs a sign-in and this toolkit has no saved login that works. Ask the user to "
                     f"open this link and either choose a saved login or load the tools there.\n{url}",
            "requires_authorization": True, "sign_in_url": url}
