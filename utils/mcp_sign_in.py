"""Which credential of a failed MCP tool call needs a sign-in, and the link where its user can do it (#8007)."""
import hashlib
import time
from dataclasses import dataclass
from typing import Callable, Optional

from pylon.core.tools import log
from tools import rpc_tools

WAIT_SECONDS = 40   # MCP clients give up on a silent HTTP call after about 60 s
POLL_SECONDS = 3
RELOGIN_HINT = 'If the page shows "Connected", use Re-login.'


@dataclass(frozen=True)
class SignInNeeded:
    toolkit: str
    credential: str
    credential_type: str
    configuration_uuid: str
    expired: bool
    url: Optional[str] = None       # None: this user cannot sign in on the credential
    blocked: Optional[str] = None   # why nobody can sign in now (its OAuth app is gone)

    @property
    def reason(self) -> str:
        state = "its saved login stopped working" if self.expired else "nobody has signed in on it yet"
        return f"Toolkit '{self.toolkit}' needs a sign-in on the credential '{self.credential}': {state}."

    @property
    def prompt(self) -> str:
        return f"{self.reason} {RELOGIN_HINT}" if self.expired else self.reason

    def text(self, agent: bool = False) -> str:
        """The tool error of a client that shows no sign-in prompt; the model passes it on to the user."""
        if self.blocked:
            return f"{self.reason} Signing in is not possible now: {self.blocked}"
        if not self.url:
            return f"{self.reason} Ask a project editor or admin to sign in on it in Elitea, then try again."
        again = "then run the agent again. It may have done some steps before it stopped." if agent \
            else "then call this tool again."
        hint = f" {RELOGIN_HINT}" if self.expired else ""
        return f"{self.reason} Ask the user to open this link and sign in, {again}{hint}\n{self.url}"


def _public_origin() -> str:
    from .predict_utils import get_public_base_url  # pylint: disable=C0415
    configured = get_public_base_url() or ""
    if configured.startswith(("http://", "https://")):
        return configured
    from flask import request  # pylint: disable=C0415
    return request.host_url.rstrip("/")   # APP_HOST may be a bare host


def _describe(row: dict, tools: list, user_id: int) -> SignInNeeded:
    from .schedule_prerun import LOGIN_EXPIRED  # pylint: disable=C0415
    uuid, credential_type = row["credential_uuid"], row["credential_type"]
    needed = {"toolkit": row["toolkit"], "credential": row.get("credential_title") or credential_type,
              "credential_type": credential_type, "configuration_uuid": uuid, "expired": row["login"] == LOGIN_EXPIRED}
    # A private credential lives in its owner's personal project, not in the toolkit's
    project_id = next(value.get("configuration_project_id") for tool in tools
                      for value in (tool.get("settings") or {}).values()
                      if isinstance(value, dict) and value.get("configuration_uuid") == uuid)
    rpc = rpc_tools.RpcMixin().rpc.timeout(5)
    if not rpc.configurations_can_manage_stored_login(project_id=project_id, user_id=user_id):
        return SignInNeeded(**needed)
    target = rpc.configurations_sign_in_target(project_id=project_id, configuration_uuid=uuid,
                                               expected_type=credential_type)
    if not target or target.get("error"):
        return SignInNeeded(**needed, blocked=(target or {}).get("error") or "the credential was not found")
    return SignInNeeded(**needed, url=f"{_public_origin()}/app/{project_id}/credentials/all/{target['id']}?connect=1")


def find_sign_in_needed(project_id: int, user_id: int, load_tools: Callable[[], list],
                        fresh: bool = False, server_url: Optional[str] = None) -> Optional[SignInNeeded]:
    """The first credential of the toolkits (of `server_url` only, when given) with a missing or dead login, or None."""
    try:
        from .schedule_prerun import rows_with_lost_login  # pylint: disable=C0415
        tools = load_tools()
        if server_url:
            from .stored_oauth_tokens import mcp_login_fits_tool  # pylint: disable=C0415
            tools = [tool for tool in tools if mcp_login_fits_tool(tool, server_url)]
        row = next(rows_with_lost_login(project_id, user_id, tools, fresh), None)
        return _describe(row, tools, user_id) if row else None
    except Exception as exc:  # pylint: disable=W0703
        log.warning("MCP: the sign-in check of a failed call did not finish (%s)", type(exc).__name__)
        return None


def _login_mark(project_id: int, user_id: int, needed: SignInNeeded) -> Optional[str]:
    from .stored_login_store import load_login  # pylint: disable=C0415
    try:
        login = load_login(project_id, user_id, needed.configuration_uuid, needed.credential_type)
    except Exception:  # pylint: disable=W0703
        return None
    token = (login or {}).get("refresh_token")
    return hashlib.sha256(token.encode()).hexdigest() if token else None


def wait_for_sign_in(project_id: int, user_id: int, load_tools: Callable[[], list], seconds: float,
                     sleep: Callable = time.sleep) -> Optional[SignInNeeded]:
    """None once the login is usable or a new one was saved; what is still needed after `seconds`."""
    needed = find_sign_in_needed(project_id, user_id, load_tools)
    if needed is None or not needed.url:
        return needed
    before = _login_mark(project_id, user_id, needed)
    for _ in range(int(seconds // POLL_SECONDS)):
        sleep(POLL_SECONDS)
        if _login_mark(project_id, user_id, needed) not in (None, before):
            return None
    return needed
