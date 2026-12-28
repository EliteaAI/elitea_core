import re
import traceback
import json

from mcp import types
from pylon.core.tools import log
from tools import db, auth, this, openapi_registry, sanitize_property_name

from ..models.all import ApplicationVersion
from ..utils.application_tools import toolkits_listing
from ..utils.application_utils import list_applications_api
from ..utils.toolkit_meta import is_local_mcp
from ..utils.toolkits_utils import get_listed_mcp_schemas, get_toolkit_schemas, schema_for_toolkit_row
from ..utils.exceptions import AdmissionDenied, InputGuardrailBlockedError, PoolSaturationError
from .internal_tools import MCP_CURRENT_PROJECT_SUFFIXES, MCP_PROJECT_SCOPED_SUFFIXES
from .mcp_session import SseSession
from .mcp_versioning import INTERNAL_MCP_ENVIRON_KEY
from . import mcp_raw_file
from .pipeline_execution import TriggerType


# Path parameters an API declares as ``<path:...>`` (an artifact's ``filename`` in a folder): several segments, each
# of them checked as one
MULTI_SEGMENT_PATH_PARAMS = frozenset({"filename", "path"})


def _path_segment(name, value) -> str:
    """One path parameter as path segment(s) of the in-process request. ``PATH_INFO`` is the decoded path (PEP 3333),
    so the value is not percent-encoded (the route would see ``%2F`` literally); what could leave its place is refused
    instead: a slash (but between the segments of a ``<path:...>`` parameter), a backslash, an empty or dot segment, a
    control character (CR/LF included), ``?`` or ``#``."""
    text = str(value)
    segments = text.split("/") if name in MULTI_SEGMENT_PATH_PARAMS else [text]
    for segment in segments:
        if (not segment or segment in (".", "..") or any(ch in segment for ch in "/\\?#")
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in segment)):
            raise ValueError(f"path parameter {name} must be a plain path segment")
    return text


AMBIGUOUS_TOOLKIT_TOOL = object()


class _RunTokenRefusal(Exception):
    """A tool call the run token's scope does not allow (#7214); its text is the readable refusal."""


class McpProjectScopeError(Exception):
    """Raised when a tool argument names a project the session is not confined to."""


def _is_blank(value) -> bool:
    """Models routinely emit an explicit null for an argument they mean to omit."""
    return value is None or (isinstance(value, str) and not value.strip())


def _same_path_value(supplied, scoped) -> bool:
    """Compare numerically when both sides are numbers, so 2, '2' and 2.0 all match."""
    try:
        return float(supplied) == float(scoped)
    except (TypeError, ValueError):
        return str(supplied).strip() == str(scoped).strip()


def _run_token_claims():
    """The verified run token claims of this request (#7214), or None. No import of the governance code otherwise."""
    try:
        from flask import g as flask_g, has_request_context  # pylint: disable=C0415
        if not has_request_context():
            return None
        claims = getattr(flask_g, "internal_obo", None)
    except Exception:  # pylint: disable=W0703
        return None
    return claims if isinstance(claims, dict) else None


def _refused_by_run_token(operation, target, tool_name, arguments=None, material=False):
    """A call under a run token (#7214): the readable refusal when its arguments name a project outside the token's
    targets, or its scope does not allow ``operation`` (or a write cannot be recorded), or it carries credential
    material (#7228), else None after recording a write. A call without a run token: None, nothing read."""
    if _run_token_claims() is None:
        return None
    from . import internal_obo  # pylint: disable=C0415
    try:
        internal_obo.check_targets(arguments or {}, target, tool_name)
        # a body classification may read (a stored type): only for a call its targets allow
        internal_obo.check_operation(operation, target, tool_name, material=material() if callable(material) else material)
    except internal_obo.OperationRefused as exc:
        return internal_obo.refusal_text(exc)
    return None


def _record_audit_only_material(method, path, path_params, body_params, url_path, api_tool):
    """Audit only (#7228): what enforce would refuse on a run token (a credential-material call) is recorded as
    would-deny and the call goes on. Under off and enforce nothing is read here."""
    try:
        from .governance import is_auditing  # pylint: disable=C0415
        if not is_auditing(this.module):
            return
        from . import internal_obo  # pylint: disable=C0415
        if not internal_obo.material_of_call(method, path, path_params, body_params):
            return
        project_id = path_params.get("project_id")
        project_id = int(project_id) if str(project_id or "").isdigit() else None
        internal_obo.record_would_deny_material(this.module, project_id, auth.current_user().get("id"),
                                                f"{method} {url_path}", api_tool.get("label", ""))
    except Exception as exc:  # pylint: disable=W0703
        log.error("MCP: an audit-only material check failed (%s)", type(exc).__name__)


def _with_governance(result) -> object:
    """The model's tool result: the API's answer, and (#7228 item 8 e) what a governed run's create or change filed for
    its user, with one sentence on what happens next (kinds, titles and states only; never a value)."""
    answer, governance = result.get("result"), result.get("governance_requests")
    if not isinstance(governance, dict):
        return answer
    return {**answer, "governance_requests": governance} if isinstance(answer, dict) \
        else {"result": answer, "governance_requests": governance}


def _listed(api_tool) -> bool:
    """Whether an API tool is listed: to a run token, never one that can only ever carry credential material (#7228).
    Without a run token every tool is listed, nothing read."""
    if _run_token_claims() is None:
        return True
    from .internal_obo import listed_for_run  # pylint: disable=C0415
    return listed_for_run(api_tool.get("method"), api_tool.get("path"))


class McpApiToolExecutor:
    """Handles execution of MCP API tools via direct Flask WSGI calls."""

    @staticmethod
    def execute(api_tool: dict, arguments: dict, default_path_params: dict = None,
                scoped_path_params: dict = None) -> dict:
        """
        Execute an API tool by calling Flask WSGI app directly.

        Args:
            api_tool: API tool metadata from openapi_registry with path, method, parameters
            arguments: Tool arguments from MCP client
            default_path_params: Server-side values for path params the client omitted
            scoped_path_params: Path params the session confines to a single value

        Returns:
            dict with 'result' or 'error' key
        """
        try:
            method = api_tool.get("method", "get").upper()
            path = api_tool.get("path", "")
            parameters = api_tool.get("parameters", [])

            path_params, query_params, body_params = McpApiToolExecutor._parse_arguments(
                arguments, parameters, default_path_params, scoped_path_params
            )
            if method in ("POST", "PUT", "PATCH"):
                # before the checks below, so they read the same values the endpoint gets
                body_params = McpApiToolExecutor._decode_json_strings(body_params, api_tool.get("args_schema"))
            url_path = McpApiToolExecutor._build_url_path(path, path_params)
            if _run_token_claims() is not None:
                from .internal_obo import material_of_call, operation_of, platform_arguments  # pylint: disable=C0415
                refused = _refused_by_run_token(   # classified by the tool's own path template, not the call's values
                    operation_of(method, path), f"{method} {url_path}", api_tool.get("label", ""),
                    platform_arguments(method, path, {**query_params, **body_params}),
                    material=lambda: material_of_call(method, path, path_params, body_params,
                                                      _run_token_claims().get("uid")))
                if refused:
                    return {"error": refused}
            else:
                _record_audit_only_material(method, path, path_params, body_params, url_path, api_tool)

            log.debug(f"Calling API tool: {method} {url_path} query={query_params} body={body_params}")

            environ = McpApiToolExecutor._build_wsgi_environ(method, url_path, query_params, body_params)

            status_code, body_data = McpApiToolExecutor._execute_wsgi_request(environ)
            log.debug(f"API tool response status: {status_code}")

            parsed = McpApiToolExecutor._parse_response(status_code, body_data)
            claims = _run_token_claims()
            if claims is not None and method in ("GET", "HEAD") and "result" in parsed:
                # (#7228) a stored toolkit secret never reaches a run token's read: redacted, the read itself served
                from .internal_obo import redact_for_run  # pylint: disable=C0415
                parsed["result"] = redact_for_run(parsed["result"], path_params.get("project_id"), claims.get("uid"))
            if claims is not None and "result" in parsed and method in ("POST", "PUT", "PATCH"):
                # (#7269) what a governed run created is requested for its user, as theirs, with the run as origin;
                # the call's own answer stands whatever happens here
                try:
                    from .governance_requests import file_for_run  # pylint: disable=C0415
                    governance = file_for_run(this.module, claims, method, path, path_params.get("project_id"),
                                              parsed["result"], path_params, body_params)
                except Exception as exc:  # pylint: disable=W0703
                    log.error("MCP: the run's governance request was not filed (%s)", type(exc).__name__)
                    governance = None
                if governance is not None:
                    parsed["governance_requests"] = governance
            return parsed

        except McpProjectScopeError as exc:
            log.warning("Refused out-of-scope API tool call %s: %s", api_tool.get('label'), exc)
            return {"error": f"Access denied: {exc}"}
        except Exception as exc:
            log.error(f"Error calling API tool {api_tool.get('label')}: {exc}")
            log.error(traceback.format_exc())
            return {"error": f"Failed to call API: {str(exc)}"}

    @staticmethod
    def _parse_arguments(
        arguments: dict, parameters: list, default_path_params: dict = None,
        scoped_path_params: dict = None,
    ) -> tuple[dict, dict, dict]:
        """Separate arguments into path, query, and body parameters.

        For path parameters with schema defaults (e.g. 'mode'), applies the default
        when the argument is not provided by the MCP client, then falls back to
        default_path_params; a client-supplied value always wins.

        A path parameter listed in scoped_path_params is the exception: the session confines it
        to one value, so a client naming anything else is refused rather than served.

        Clients send the sanitized property name that build_mcp_input_schema
        published (e.g. 'fname' for the 'fname[]' query param), so arguments are
        looked up by the sanitized name but forwarded under the original one.
        """
        path_params = {}
        query_params = {}
        body_params = {}
        consumed = set()
        scoped_path_params = scoped_path_params or {}

        for param in parameters:
            param_name = param.get("name")
            param_in = param.get("in")
            param_schema = param.get("schema", {})
            arg_name = sanitize_property_name(param_name)

            if param_in == "path" and param_name in scoped_path_params:
                scoped_value = scoped_path_params[param_name]
                supplied = arguments.get(arg_name)
                if not _is_blank(supplied) and not _same_path_value(supplied, scoped_value):
                    raise McpProjectScopeError(
                        f"this tool operates in project {scoped_value}; "
                        f"{param_name} {supplied} is outside the current project"
                    )
                path_params[param_name] = scoped_value
                consumed.add(arg_name)
            elif arg_name in arguments:
                if param_in == "path":
                    path_params[param_name] = arguments[arg_name]
                    consumed.add(arg_name)
                elif param_in == "query":
                    # #6410: a model that fills every published property emits `null` for an
                    # optional query param. urlencode would render that as the literal string
                    # "None", which the receiving endpoint then rejects as a bad value. A null
                    # optional query argument means "not supplied", so drop it.
                    if arguments[arg_name] is not None:
                        query_params[param_name] = arguments[arg_name]
                    consumed.add(arg_name)
            elif param_in == "path" and "default" in param_schema:
                path_params[param_name] = param_schema["default"]
            elif param_in == "path" and param_name in (default_path_params or {}):
                path_params[param_name] = default_path_params[param_name]
                log.warning(
                    "MCP client omitted required path param '%s'; defaulting to %s",
                    param_name, default_path_params[param_name],
                )

        for key, value in arguments.items():
            if key not in consumed:
                body_params[key] = value

        return path_params, query_params, body_params

    @staticmethod
    def _build_url_path(path_template: str, path_params: dict) -> str:
        """Replace path parameter placeholders with actual values."""
        unresolved = sorted(set(re.findall(r"{([^}]+)}", path_template)) - set(path_params))
        if unresolved:
            raise ValueError(f"Missing required path parameter(s): {', '.join(unresolved)}")

        return re.sub(r"{([^}]+)}", lambda found: _path_segment(found[1], path_params[found[1]]), path_template)

    @staticmethod
    def _build_wsgi_environ(method: str, url_path: str, query_params: dict, body_params: dict) -> dict:
        """
        Build minimal WSGI environ dict for direct Flask request.

        Only includes fields actually needed for internal API calls.
        """
        from io import BytesIO
        from urllib.parse import urlencode
        from flask import g as flask_g, request as flask_request

        environ = {
            'REQUEST_METHOD': method,
            'PATH_INFO': url_path.encode('utf-8').decode('latin-1'),
            # doseq repeats the key for list values ("fname[]=a&fname[]=b"), which is what
            # request.args.getlist() on the receiving endpoint expects.
            'QUERY_STRING': urlencode(query_params, doseq=True) if query_params else '',
            'wsgi.version': (1, 0),
            'wsgi.url_scheme': 'http',
            'wsgi.input': BytesIO(b''),
            'wsgi.errors': BytesIO(),
            'SERVER_NAME': 'internal',
            'SERVER_PORT': '0',
            'SERVER_PROTOCOL': 'HTTP/1.1',
            # A WSGI-only marker cannot be spoofed by a public HTTP header. Mutating
            # API handlers use it to apply internal-MCP safety rules without changing
            # the normal UI/API contract.
            INTERNAL_MCP_ENVIRON_KEY: True,
        }

        McpApiToolExecutor._add_auth_headers(environ, flask_g, flask_request)
        claims = _run_token_claims()
        if claims is not None:
            # the run token this endpoint verified: the API call below is the same request, not validated again (#7214)
            from .internal_obo import VERIFIED_ENVIRON_KEY  # pylint: disable=C0415
            environ[VERIFIED_ENVIRON_KEY] = claims
        McpApiToolExecutor._add_request_body(environ, method, body_params)

        return environ

    @staticmethod
    def _add_auth_headers(environ: dict, flask_g, flask_request) -> None:
        """
        Add authentication headers to WSGI environ.

        Forwards all available auth mechanisms to ensure internal request
        passes through auth middleware correctly.
        """
        if hasattr(flask_g, 'auth'):
            auth_obj = flask_g.auth
            environ['HTTP_X_AUTH_TYPE'] = getattr(auth_obj, 'type', 'public')
            environ['HTTP_X_AUTH_ID'] = str(getattr(auth_obj, 'id', '-'))
            environ['HTTP_X_AUTH_REFERENCE'] = getattr(auth_obj, 'reference', '-')
            log.debug(f"Forwarding auth: type={environ['HTTP_X_AUTH_TYPE']}, id={environ['HTTP_X_AUTH_ID']}")

        if flask_request and flask_request.headers.get('Authorization'):
            environ['HTTP_AUTHORIZATION'] = flask_request.headers['Authorization']

        if flask_request and flask_request.cookies:
            cookie_header = '; '.join([f"{k}={v}" for k, v in flask_request.cookies.items()])
            environ['HTTP_COOKIE'] = cookie_header
            log.debug(f"Forwarding {len(flask_request.cookies)} cookies for session auth")

    @staticmethod
    def _decode_json_strings(body_params: dict, args_schema: dict = None) -> dict:
        """Nested values an MCP client sent as JSON strings, decoded back. A field published as text stays text."""
        properties = (args_schema or {}).get("properties") or {}
        decoded = {}
        for key, value in body_params.items():
            is_text = (properties.get(key) or {}).get("type") == "string"
            if not is_text and isinstance(value, str) and len(value) > 1 and value[0] in ('{', '['):
                try:
                    value = json.loads(value)
                except (ValueError, TypeError):
                    pass
            decoded[key] = value
        return decoded

    @staticmethod
    def _add_request_body(environ: dict, method: str, body_params: dict) -> None:
        """Add request body to WSGI environ for POST/PUT/PATCH requests."""
        from io import BytesIO

        # a write without arguments still sends {}: the endpoints read request.json, which refuses a missing body
        if method in ("POST", "PUT", "PATCH"):
            body_json = json.dumps(body_params)
            body_bytes = body_json.encode('utf-8')
            environ['CONTENT_TYPE'] = 'application/json'
            environ['CONTENT_LENGTH'] = str(len(body_bytes))
            environ['wsgi.input'] = BytesIO(body_bytes)
        else:
            environ['CONTENT_LENGTH'] = '0'

    @staticmethod
    def _execute_wsgi_request(environ: dict) -> tuple[int, str]:
        """Execute WSGI request and return status code and body."""
        api_app = this.module.context.app_router.map.get("/api/")
        if not api_app:
            raise RuntimeError("API app not found in context")

        response_status = [None]
        response_headers = []
        response_body = []

        def start_response(status, headers, _exc_info=None):
            response_status[0] = status
            response_headers[:] = headers
            return response_body.append

        app_iter = api_app(environ, start_response)
        try:
            for data in app_iter:
                response_body.append(data)
        finally:
            if hasattr(app_iter, 'close'):
                app_iter.close()

        status_code = int(response_status[0].split()[0]) if response_status[0] else 500
        raw_body = b''.join(response_body)
        # (#8053) a file keeps its bytes; only an answer that is not a file is text. Under a run token the answer takes
        # the text path as before: redact_for_run reads it as JSON, and a file must not skip that redaction.
        if 200 <= status_code < 300 and mcp_raw_file.is_file_response(response_headers) \
                and _run_token_claims() is None:
            url_path = environ['PATH_INFO'].encode('latin-1').decode('utf-8')
            return status_code, mcp_raw_file.file_from_response(response_headers, raw_body, url_path)
        try:
            body_data = raw_body.decode('utf-8')
        except UnicodeDecodeError:
            if 200 <= status_code < 300 and mcp_raw_file.is_file_response(response_headers):
                # a binary file under a run token: not returned (redaction reads text); a readable refusal, not a crash
                return 415, ("This file is binary, so it is not returned to a governed run. "
                             "Download it outside the run.")
            raise

        return status_code, body_data

    @staticmethod
    def _parse_response(status_code: int, body_data) -> dict:
        """Parse API response body and return result or error dict."""
        if isinstance(body_data, mcp_raw_file.RawFile):
            return {"result": body_data}
        if 200 <= status_code < 300:
            try:
                result_data = json.loads(body_data) if body_data else {}
            except json.JSONDecodeError:
                result_data = body_data
            return {"result": result_data}
        else:
            try:
                error_data = json.loads(body_data) if body_data else {}
                if isinstance(error_data, dict):
                    error_msg = error_data.get("message") or error_data.get("error") or str(error_data)
                else:
                    error_msg = str(error_data)
            except json.JSONDecodeError:
                error_msg = body_data
            return {"error": error_msg or f"API call failed with status {status_code}"}


class McpService:
    def __init__(self, session: SseSession):
        self.session = session

    def handle_request(self, request: types.ClientRequest):
        match request.root:
            case types.PingRequest():
                self.session.dispatch_empty_response(request.root.id)
            case types.InitializeRequest():
                self.__handle_initialize_request(request.root)
            case types.CallToolRequest():
                self.__handle_call_tool_request(request.root)
            case types.ListToolsRequest():
                self.__handle_list_tools_request(request.root)
            case types.SetLevelRequest():
                self.__handle_logging_set_level_request(request.root)
            case _:
                _response_unsupported(self.session, request.root)

    def handle_notification(self, notification: types.JSONRPCNotification):
        pass

    def __handle_initialize_request(self, request: types.InitializeRequest):
        initialize_result = _build_initialize_result(
            request.id,
            resource_type=self.session.resource_type,
            resource_id=self.session.resource_id
        )
        self.session.dispatch_message(initialize_result.model_dump_json())

    def __handle_call_tool_request(self, request: types.CallToolRequest):
        response_content = ""
        file_content = None
        login_tools, agent = None, False   # set once a run ended: whose saved logins to check if it failed
        try:
            exposed = self.__get_exposed_version_by_tool_name(request.params.name)
            toolkit_claim = None if self.__is_dispatched_to_agent_first(exposed) \
                else self.__get_toolkit_by_name(request.params.name)
            toolkit = None if toolkit_claim is AMBIGUOUS_TOOLKIT_TOOL else toolkit_claim
            if exposed is not None and toolkit_claim is None:
                version_id = exposed.version_id
                log.debug("Starting agent call (version = %s)", version_id)
                refused = _refused_by_run_token("run", f"application_version {version_id}", request.params.name)
                if refused:
                    raise _RunTokenRefusal(refused)
                #
                result: dict = this.module.do_predict(
                    project_id=self.session.project_id,
                    user_id=auth.current_user()["id"],
                    version_id=version_id,
                    payload_in={"user_input": request.params.arguments["task"], "chat_history": []},
                    raw=None,
                    webhook_signature=None,
                    return_chat_history=True,
                    trigger_source=TriggerType.MCP,
                )
                login_tools, agent = self.__version_login_tools(exposed), True
                result = _paused_for_sign_in(result) or result
                #
                if "error" not in result or result["error"] is None:
                    chat_history = result.get("chat_history", [])
                    if chat_history and isinstance(chat_history, list) and "content" in chat_history[-1]:
                        response_content = chat_history[-1]["content"]
                    else:
                        response_content = ""
            elif toolkit:
                tk_name = _build_agent_identifier(toolkit.get('name', ''))
                tool_name = re.sub(rf"^{re.escape(tk_name)}_+", "", request.params.name)
                tool_params = request.params.arguments
                refused = _refused_by_run_token("run", f"toolkit {toolkit['id']} {tool_name}", request.params.name)
                if refused:
                    raise _RunTokenRefusal(refused)
                #
                toolkit_tools = self.__toolkit_login_tools(toolkit['id'])
                if self.__still_needs_sign_in(toolkit_tools):
                    result = {"error": self.session.sign_in_needed.text()}
                else:
                    result = this.module.do_runtool(
                        project_id=self.session.project_id,
                        user_id=auth.current_user()["id"],
                        toolkit_id=toolkit['id'],
                        tool_name=tool_name,
                        tool_params=tool_params,
                        webhook_signature=None
                    )
                    login_tools = toolkit_tools
                #
                if "error" not in result:
                    response_content = json.dumps(result["result"])
            elif api_tool := self.__get_api_tool_by_name(request.params.name):
                log.debug("Starting API tool call: %s", request.params.name)
                result = McpApiToolExecutor.execute(
                    api_tool, request.params.arguments, self.__session_default_path_params(),
                    self.__session_scoped_path_params()
                )
                if "error" not in result:
                    answer = result.get("result")
                    if isinstance(answer, mcp_raw_file.RawFile):
                        if refusal := mcp_raw_file.too_large_error(answer):
                            result = {"error": refusal}
                        else:
                            file_content = mcp_raw_file.to_content(answer)
                    else:
                        response_content = json.dumps(_with_governance(result))
            else:
                result = {"error": f"Version matching failure for {request.params.name}"}
        except _RunTokenRefusal as e:
            result = {"error": str(e)}
        except AdmissionDenied as e:
            # a governed agent run refused (an API token out of its scope, an unscoped token, #7336): readable
            result = {"error": f"{e.reason_code}: {e.message}"}
        except InputGuardrailBlockedError as e:
            result = e.body()
        except PoolSaturationError as e:
            log.warning("Pool saturation in MCP tool call: %s", e)
            result = {
                "error": "temporarily_unavailable",
                "message": "The service is busy processing other requests. Please try again in a few seconds.",
                "retry_after": e.retry_after,
            }
        except Exception as exc:
            log.info(f"Error in do_predict: {exc}")
            log.error("Exception stack trace:")
            log.error(traceback.format_exc())
            result = {"error": f"Prediction failure for {request.params.name}"}

        is_error = "error" in result and result["error"] is not None
        # The answer itself may be large and hold user data, so only its outcome and size are logged
        log.info("Tool %s: %s, %s characters", request.params.name, "error" if is_error else "ok", len(response_content or ""))
        if is_error:
            err = result["error"]
            response_content = err if isinstance(err, str) else json.dumps(err)
            response_content = self.__sign_in_text(login_tools, result, agent) or response_content
        #
        # Without isError the client cannot tell a failure from output (#6401).
        call_tool_result = _jrpc_server_response(request.id, types.CallToolResult(
            content=file_content if file_content is not None and not is_error
            else [types.TextContent(type="text", text=response_content)],
            isError=is_error,
        ))
        #
        self.session.dispatch_message(call_tool_result.model_dump_json())

    def __toolkit_login_tools(self, toolkit_id: int):
        user_id = auth.current_user()["id"]

        def load() -> list:
            from .predict_utils import get_toolkit_config  # pylint: disable=C0415
            return [get_toolkit_config(self.session.project_id, user_id, toolkit_id)]
        return load

    def __version_login_tools(self, exposed):
        user_id = auth.current_user()["id"]

        def load() -> list:
            from .schedule_prerun import version_tools  # pylint: disable=C0415
            return version_tools(self.session.project_id, exposed.application_id, exposed.version_id, user_id)
        return load

    def __still_needs_sign_in(self, load_tools) -> bool:
        """A call sent again after a sign-in prompt (#8007): give the user time to finish before the tool runs."""
        if getattr(self.session, 'sign_in_wait', None) is None:
            return False
        from .mcp_sign_in import wait_for_sign_in  # pylint: disable=C0415
        self.session.sign_in_needed = wait_for_sign_in(
            self.session.project_id, auth.current_user()["id"], load_tools, self.session.sign_in_wait)
        return self.session.sign_in_needed is not None

    def __sign_in_text(self, load_tools, result: dict, agent: bool):
        """The error of a run that failed for a missing or dead saved login (#8007), else None."""
        if load_tools is None or result.get("code") or result.get("reason_code"):   # a governance refusal stays as is
            return None
        from .mcp_sign_in import find_sign_in_needed  # pylint: disable=C0415
        needed = find_sign_in_needed(self.session.project_id, auth.current_user()["id"], load_tools,
                                     fresh=bool(result.get("requires_authorization")), server_url=result.get("server_url"))
        if needed is None:
            return None
        if not agent:   # an agent is never prompted for: sending its call again would repeat what it already did
            self.session.sign_in_needed = needed
            return needed.text()
        if result.get("requires_authorization"):
            return needed.text(agent=True)
        # The run may have failed for another reason: its own error stays first (the last line of a traceback)
        failure = str(result["error"]).strip().splitlines() or ["unknown error"]
        return f"The agent run failed: {failure[-1]}\n\n{needed.text(agent=True)}"

    def __handle_list_tools_request(self, request: types.ListToolsRequest):
        log.info("Processing request: %s", request.model_dump())
        #
        # Check if this is a resource-scoped request
        if self.session.resource_type and self.session.resource_id:
            tools = self.__get_scoped_tools()
        elif self.session.entity_category:
            tools = self.__get_category_tools(self.session.entity_category)
        else:
            tools = self.__get_all_tools()
        #
        list_tools_result = _jrpc_server_response(request.id, types.ListToolsResult(
            tools=tools,
            nextCursor=None,
        ))
        #
        self.session.dispatch_message(list_tools_result.model_dump_json())

    def __get_scoped_tools(self) -> list[types.Tool]:
        """Get tools for a specific resource (toolkit or application)"""
        tools = []

        if self.session.resource_type == "toolkit":
            tools = self.__get_toolkit_tools(self.session.resource_id)
        elif self.session.resource_type == "application":
            tools = self.__get_application_tools()

        return tools

    def __get_category_tools(self, openapi_tag: str) -> list[types.Tool]:
        """Get tools filtered by swagger section tag (e.g. elitea_core/applications)."""
        tools = []
        known_tool_names = set()

        if openapi_tag:
            for api_tool in openapi_registry.get_mcp_api_tools(filter_tags=[openapi_tag]):
                if not _listed(api_tool):
                    continue
                tool_name = _build_agent_identifier(api_tool.get("value", api_tool.get("label", "")))
                if tool_name in known_tool_names:
                    log.warning("Skipping API tool with colliding name: %s -> %s", api_tool.get("label"), tool_name)
                    continue
                known_tool_names.add(tool_name)
                tools.append(
                    types.Tool(
                        name=tool_name,
                        description=api_tool.get("description", ""),
                        inputSchema=api_tool.get("args_schema", {})
                    )
                )

        return tools

    def __get_toolkit_tools(self, toolkit_id: int) -> list[types.Tool]:
        """Get tools for a specific toolkit"""
        tools = []
        # filter_mcp=None: include both regular toolkits and user-connected MCP
        # toolkits (persisted with meta['mcp'] == True), which are excluded by the default
        # filter_mcp=False behavior (see EliteaAI/elitea_issues#6273).
        toolkits = toolkits_listing(
            project_id=self.session.project_id, query=None, limit=None, filter_mcp=None
        )["rows"]
        toolkit = next((tk for tk in toolkits if tk.get("id") == toolkit_id), None)

        if not toolkit:
            log.warning(f"Toolkit {toolkit_id} not found")
            return tools

        if not toolkit.get("meta", {}).get("mcp_options", {}).get("available_by_mcp", False):
            log.warning(f"Toolkit {toolkit_id} is not available via MCP")
            return tools

        find_schemas = get_listed_mcp_schemas if is_local_mcp(toolkit.get("meta")) else get_toolkit_schemas
        tk_schemas = find_schemas(project_id=self.session.project_id, user_id=auth.current_user()["id"])
        tk_type = toolkit.get("type")
        tk_name = toolkit.get("name")
        tk_description = toolkit.get("description", "")
        selected_tools = toolkit.get('settings', {}).get('selected_tools', [])
        tk_schema = tk_schemas.get(tk_type, {})

        for tool in selected_tools:
            tools.append(
                types.Tool(
                    name=_build_agent_identifier(f"{tk_name}_{tool}"),
                    description=f"Tool '{tool}' from toolkit type '{tk_type}'. Toolkit description: {tk_description}",
                    inputSchema=tk_schema.get('properties', {}).get('selected_tools', {}).get('args_schemas', {}).get(tool, {})
                )
            )

        return tools

    def __get_application_tools(self) -> list[types.Tool]:
        """The one version this session is scoped to, under its agent's name, when it is exposed (#1597)"""
        return [
            _build_agent_tool(exposed.tool_name, exposed.description) for exposed in self.__exposed_agent_versions()
        ]

    def __get_all_tools(self) -> list[types.Tool]:
        """Get all tools (legacy behavior)"""
        tools = []
        #
        # Expand toolkits to export as mcp server tools.
        # filter_mcp=None: include both regular toolkits and user-connected MCP
        # toolkits (persisted with meta['mcp'] == True); the default filter_mcp=False would silently
        # drop connected MCP toolkits from this list (EliteaAI/elitea_issues#6273).
        toolkits = [
            toolkit
            for toolkit in toolkits_listing(
                project_id=self.session.project_id, query=None, limit=None, filter_mcp=None
            )["rows"]
            if toolkit.get("meta", {}).get("mcp_options", {}).get("available_by_mcp", False)
        ]
        tk_schemas = get_toolkit_schemas(project_id=self.session.project_id, user_id=auth.current_user()["id"]) if toolkits else {}
        mcp_schemas = get_listed_mcp_schemas(project_id=self.session.project_id, user_id=auth.current_user()["id"]) \
            if any(is_local_mcp(toolkit.get("meta")) for toolkit in toolkits) else {}
        #
        # Track exported tool names across toolkits, agents, and API tools so
        # a non-unique name can't silently shadow another tool (dispatch in
        # __get_toolkit_by_name resolves by name too, so names must stay
        # unique here).
        known_tool_names = set()
        #
        for toolkit in toolkits:
            tk_type = toolkit.get("type")
            tk_name = toolkit.get("name")
            tk_description = toolkit.get("description", "")
            selected_tools = toolkit.get('settings', {}).get('selected_tools', [])
            tk_schema = schema_for_toolkit_row(tk_type, toolkit.get("meta"), tk_schemas, mcp_schemas)
            #
            for tool in selected_tools:
                tool_name = _build_agent_identifier(f"{tk_name}_{tool}")
                #
                if tool_name in known_tool_names:
                    log.warning(
                        "Skipping toolkit tool with colliding name: %s (toolkit id=%s) -> %s",
                        tk_name, toolkit.get("id"), tool_name,
                    )
                    continue
                #
                known_tool_names.add(tool_name)
                #
                tools.append(
                    types.Tool(
                        name=tool_name,
                        description=f"Tool '{tool}' from toolkit type '{tk_type}'. Toolkit description: {tk_description}",
                        inputSchema=tk_schema.get('properties', {}).get('selected_tools', {}).get('args_schemas',
                                                                                                  {}).get(tool, {})
                    )
                )
        #
        # Expand agents(applications) to export as mcp server tools
        #
        for exposed in self.__exposed_agent_versions():
            if exposed.tool_name in known_tool_names:
                log.warning(
                    "Skipping agent with colliding name: %s -> %s",
                    exposed.application_name, exposed.tool_name,
                )
                continue
            #
            known_tool_names.add(exposed.tool_name)
            #
            tools.append(_build_agent_tool(exposed.tool_name, exposed.description))

        api_tools = openapi_registry.get_mcp_api_tools()
        for api_tool in api_tools:
            if not _listed(api_tool):
                continue
            tool_name = _build_agent_identifier(api_tool.get("value", api_tool.get("label", "")))

            if tool_name in known_tool_names:
                log.warning(
                    "Skipping API tool with colliding name: %s -> %s",
                    api_tool.get("label"), tool_name,
                )
                continue

            known_tool_names.add(tool_name)

            tools.append(
                types.Tool(
                    name=tool_name,
                    description=api_tool.get("description", ""),
                    inputSchema=api_tool.get("args_schema", {})
                )
            )

        return tools

    def __handle_logging_set_level_request(self, request: types.SetLevelRequest):
        set_level_empty_result_json = _jrpc_server_response(request.id, types.EmptyResult()).model_dump_json()
        self.session.dispatch_message(set_level_empty_result_json)

    def __exposed_agent_versions(self) -> list:
        """The agent versions an external client reaches in this session: the ``mcp``-tagged ones, under enforce only
        those with an active identity binding, and in a session scoped to one version that version alone (#1597,
        #7341)"""
        if not self.session.tags or self.session.resource_type == "toolkit" or self.session.entity_category:
            return []
        from .governance import is_governed  # pylint: disable=C0415
        from .mcp_exposed_version import read_exposed_versions  # pylint: disable=C0415
        scoped_version_id = self.session.resource_id if self.session.resource_type == "application" else None
        with db.get_session(self.session.project_id) as session:
            listing = {"limit": None}
            if scoped_version_id is not None:
                application_id = session.query(ApplicationVersion.application_id).filter(
                    ApplicationVersion.id == scoped_version_id
                ).scalar()
                if application_id is None:
                    return []
                listing = {"limit": 1, "ids": [application_id]}
            applications = list_applications_api(
                project_id=self.session.project_id,
                session=session,
                tags=self.session.tags,
                **listing,
            )["applications"]
            return read_exposed_versions(
                session, self.session.project_id, applications, is_governed(this.module), scoped_version_id
            )

    def __get_exposed_version_by_tool_name(self, tool_name: str):
        return next((exposed for exposed in self.__exposed_agent_versions() if exposed.tool_name == tool_name), None)

    def __is_dispatched_to_agent_first(self, exposed) -> bool:
        """A tool named after its agent goes to the agent without reading the toolkits, as it always has (a session
        scoped to one version serves only such a tool). Only an ``<agent>_<version>`` name (#1597) yields to a toolkit
        tool the list shows under that name."""
        if exposed is None:
            return False
        from .mcp_exposed_version import is_named_after_agent  # pylint: disable=C0415
        return is_named_after_agent(exposed)

    def __get_toolkit_by_name(self, toolkit_name: str):
        """The toolkit exporting ``toolkit_name``, ``AMBIGUOUS_TOOLKIT_TOOL`` when several do, else None."""
        # filter_mcp=None: match against both regular and connected MCP toolkits
        # so tool-call dispatch works for MCP-connected toolkits too
        # (EliteaAI/elitea_issues#6273).
        toolkits = toolkits_listing(
            project_id=self.session.project_id, query=None, limit=None, filter_mcp=None
        )
        #
        # Only toolkits explicitly opted into MCP exposure may be dispatched to
        # here. This mirrors the gate already applied in __get_toolkit_tools /
        # __get_all_tools: without it, widening the underlying listing to
        # include MCP-connected toolkits (which carry the user's own remote
        # credentials) would make them callable by name even though the owner
        # never opted them into this path.
        # AMBIGUOUS_TOOLKIT_TOOL marks a tool name seen on more than one toolkit,
        # so a call can tell "not found" apart from "ambiguous" and refuse to
        # dispatch either candidate rather than silently pick whichever toolkit
        # was iterated first.
        known_tool_names = {}
        for toolkit in toolkits["rows"]:
            if not toolkit.get("meta", {}).get("mcp_options", {}).get("available_by_mcp", False):
                continue
            #
            tk_name = toolkit.get("name")
            selected_tools = toolkit.get('settings', {}).get('selected_tools', [])
            #
            for tool in selected_tools:
                tool_name = _build_agent_identifier(f"{tk_name}_{tool}")
                if tool_name in known_tool_names:
                    # Non-unique tool name across toolkits: don't silently route
                    # to whichever toolkit happened to be seen first.
                    log.warning(
                        "Ambiguous toolkit tool name, refusing to dispatch: %s (toolkit id=%s)",
                        tool_name, toolkit.get("id"),
                    )
                    known_tool_names[tool_name] = AMBIGUOUS_TOOLKIT_TOOL
                    continue
                known_tool_names[tool_name] = toolkit
        return known_tool_names.get(toolkit_name)

    def __get_api_tool_by_name(self, tool_name: str) -> dict | None:
        """Find an API tool by its MCP tool name."""
        api_tools = openapi_registry.get_mcp_api_tools()
        #
        for api_tool in api_tools:
            api_tool_name = _build_agent_identifier(api_tool.get("value", api_tool.get("label", "")))
            if api_tool_name == tool_name:
                return api_tool
        #
        return None

    def __session_default_path_params(self) -> dict:
        if self.session.entity_category in MCP_CURRENT_PROJECT_SUFFIXES:
            return {'project_id': self.session.project_id}
        return {}

    def __session_scoped_path_params(self) -> dict:
        scope_project_id = getattr(self.session, 'scope_project_id', None)
        if scope_project_id is not None and self.session.entity_category in MCP_PROJECT_SCOPED_SUFFIXES:
            return {'project_id': scope_project_id}
        return {}


def _paused_for_sign_in(result: dict) -> dict | None:
    """An agent run waiting for an MCP sign-in as an error: nobody can answer that pause from an MCP client."""
    waiting = [result.get("hitl_interrupt"), *(result.get("hitl_interrupts") or [])] if result.get("paused") else []
    asked = next((item for item in waiting if isinstance(item, dict) and item.get("guardrail_type") == "mcp_auth"), None)
    if asked is None:
        return None
    return {"error": asked.get("message") or "This agent needs a sign-in.", "requires_authorization": True,
            "server_url": asked.get("server_url")}


def server_identity(session: SseSession) -> tuple:
    """(serverInfo, instructions) of the session's scope, the same in every protocol revision."""
    result = _build_initialize_result("", session.resource_type, session.resource_id).result
    return result["serverInfo"], result["instructions"]


def _build_initialize_result(id: str, resource_type: str = None, resource_id: int = None) -> types.JSONRPCResponse:
    # Build server name based on scope
    if resource_type and resource_id:
        server_name = f"ELITEA-{resource_type.upper()}-{resource_id}"
        instructions = f"ELITEA {resource_type.title()} (ID: {resource_id})"
    else:
        server_name = "ELITEA MCP SERVER"
        instructions = "ELITEA"

    return _jrpc_server_response(id, types.InitializeResult(
        protocolVersion="2024-11-05",
        capabilities=types.ServerCapabilities(
            logging={},
            resources=types.ResourcesCapability(subscribe=False, listChanged=False),
            tools=types.ToolsCapability(listChanged=True),
            experimental={},
            prompts=types.PromptsCapability(listChanged=False),
        ),
        serverInfo=types.Implementation(name=server_name, version="0.1.0"),
        instructions=instructions,
    ))


def _jrpc_server_response(id: str, inner_server_result) -> types.JSONRPCResponse:
    # Optional fields must be absent rather than null: clients validate them as
    # optional-but-not-nullable, and newer mcp releases keep adding such fields.
    result_dict = types.ServerResult(inner_server_result).model_dump(
        by_alias=True, exclude_none=True,
    )
    return types.JSONRPCResponse(jsonrpc="2.0", id=id, result=result_dict)


def _response_unsupported(session: SseSession, request):
    session.dispatch_error_response(request.id, types.METHOD_NOT_FOUND, f"'{request.method}' request is currently not supported.")


def _build_agent_tool(name: str, description: str) -> types.Tool:
    return types.Tool(
        name=name,
        description=description,
        inputSchema={
            "type": "object",
            "properties": {
                "task": {
                    "type": "string",
                    "description": "Task or message for agent"
                }
            },
            "required": ["task"]
        }
    )


def _build_agent_identifier(name):
    return re.sub(r'[^A-Za-z0-9_\-]', "_", name)
