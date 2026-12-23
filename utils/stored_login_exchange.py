"""Server-side sign-in for every stored-login credential type (#7917): the tokens never reach the browser."""
from typing import Callable, Optional
from urllib.parse import unquote, urlparse

from pylon.core.tools import log

from .entra_host import is_entra_authority_url
from .mcp_oauth import credential_token_endpoint_allowed, is_same_endpoint
from .mcp_saved_login import (
    MCP_LOGIN_TYPE, SavedLoginRefused, _account_from, forget_cached_tokens,
)

ATLASSIAN_RESOURCES_URL = "https://api.atlassian.com/oauth/token/accessible-resources"
NO_REFRESH_TOKEN_TEXT = ("The sign-in returned no refresh token, so runs without you cannot use it. "
                         "Check that the app grants offline access.")
ACCESS_TOKEN_KIND = "access"
SITE_BASE_KEYS = ("base_url", "url")


def _rpc(timeout: int = 10):
    from tools import rpc_tools  # pylint: disable=C0415
    return rpc_tools.RpcMixin().rpc.timeout(timeout)


def _host(url) -> str:
    return (urlparse(str(url or "").strip()).hostname or "").lower()


def _atlassian_accessible_resources(access_token: str, data: dict, get: Callable) -> dict:
    """Atlassian Cloud tokens are per account: pick the site the credential names and keep its cloud_id."""
    site = next((data.get(k) for k in SITE_BASE_KEYS if data.get(k)), None)
    if not _host(site):
        raise SavedLoginRefused("invalid_request", "Set the site URL on the credential before signing in", 400)
    response = get(ATLASSIAN_RESOURCES_URL, headers={"Authorization": f"Bearer {access_token}",
                                                     "Accept": "application/json"}, timeout=10)
    if not response.ok:
        raise SavedLoginRefused("post_login_failed", "Atlassian did not list the sites of this account", 502)
    for resource in response.json() or []:
        if isinstance(resource, dict) and _host(resource.get("url")) == _host(site) and resource.get("id"):
            return {"cloud_id": str(resource["id"])}
    raise SavedLoginRefused("site_mismatch", f"This account has no access to {_host(site)}", 403)


POST_LOGIN_HOOKS = {"atlassian_accessible_resources": _atlassian_accessible_resources}

ATLASSIAN_API = "https://api.atlassian.com"
# Who-am-I path per credential type; both answer with displayName (Jira) or displayName/publicName (Confluence)
_ATLASSIAN_MYSELF = {
    "atlassian_cloud_me": {"jira": "/ex/jira/{cloud_id}/rest/api/3/myself",
                           "confluence": "/ex/confluence/{cloud_id}/wiki/rest/api/user/current"},
    "atlassian_dc_myself": {"jira": "/rest/api/2/myself", "confluence": "/rest/api/user/current",
                            "bitbucket": "/plugins/servlet/applinks/whoami"},
}
BITBUCKET_CLOUD_API = "https://api.bitbucket.org"
FIGMA_API = "https://api.figma.com"
# GitHub's /user answers with login; github.com uses its API host, Enterprise Server <instance>/api/v3 (#7923)
_GITHUB_USER_BASE = {"github": "https://api.github.com", "github_app": "https://api.github.com"}
# GitLab's /api/v4/user answers with username; gitlab.com or the self-managed app's instance (#7924)
_GITLAB_USER_BASE = {"gitlab": "https://gitlab.com"}
_ACCOUNT_KEYS = ("login", "emailAddress", "email", "displayName", "publicName", "name", "username")


def lookup_account(name: Optional[str], access_token: str, credential_type: str, facts: dict,
                   app: Optional[dict], get: Callable = None) -> Optional[str]:
    """Display name of the signed-in account; display only, so any failure just leaves it empty."""
    if name == "github_user":
        instance = str((app or {}).get("instance_url") or "").rstrip("/")
        path, base = "/user", _GITHUB_USER_BASE.get((app or {}).get("provider")) or (instance and f"{instance}/api/v3")
    elif name == "gitlab_user":
        path = "/api/v4/user"
        base = _GITLAB_USER_BASE.get((app or {}).get("provider")) or str((app or {}).get("instance_url") or "").rstrip("/")
    elif name == "bitbucket_cloud_user":
        path, base = "/2.0/user", BITBUCKET_CLOUD_API
    elif name == "figma_me":
        path, base = "/v1/me", FIGMA_API
    else:
        path = (_ATLASSIAN_MYSELF.get(name or "") or {}).get(credential_type)
        # The token's own host: Cloud's fixed API host, or the DC app's pinned instance (never the credential URL)
        base = ATLASSIAN_API if name == "atlassian_cloud_me" else str((app or {}).get("instance_url") or "").rstrip("/")
    if not path or not access_token:
        return None
    if not base or ("{cloud_id}" in path and not facts.get("cloud_id")):
        return None
    if get is None:
        import requests  # pylint: disable=C0415
        get = requests.get
    try:
        response = get(base + path.format(cloud_id=facts.get("cloud_id")), timeout=5, allow_redirects=False,
                       headers={"Authorization": f"Bearer {access_token}", "Accept": "application/json"})
        if name == "atlassian_dc_myself" and credential_type == "bitbucket":
            # Bitbucket Data Center has no JSON "myself"; it names the user in a header
            body = {"username": unquote(response.headers.get("X-AUSERNAME") or "")} if response.ok else {}
        else:
            body = response.json() if response.ok else {}
    except Exception:  # pylint: disable=W0703
        log.warning("Account lookup %s failed", name)
        return None
    for key in (("username",) if name == "gitlab_user" else _ACCOUNT_KEYS):
        value = body.get(key) if isinstance(body, dict) else None
        if isinstance(value, str) and value.strip():
            return value.strip()[:200]
    return None


def run_post_login(name: Optional[str], access_token: str, data: dict, get: Callable = None) -> dict:
    """Facts a provider needs after sign-in; an unknown hook name fails loudly (D11)."""
    if not name:
        return {}
    hook = POST_LOGIN_HOOKS.get(name)
    if hook is None:
        raise SavedLoginRefused("post_login_unknown", f"Unknown sign-in step '{name}'", 500)
    if get is None:
        import requests  # pylint: disable=C0415
        get = requests.get
    return hook(access_token, data, get)


def load_sign_in_target(project_id: int, configuration_uuid: Optional[str], credential_type: Optional[str],
                        user_id) -> dict:
    """The credential being signed in, with its client; team = editors and admins, private = only its owner."""
    if not configuration_uuid or not credential_type:
        raise SavedLoginRefused("invalid_request", "configuration_uuid and credential_type are required", 400)
    rpc = _rpc()
    if not rpc.configurations_can_manage_stored_login(project_id=project_id, user_id=user_id):
        raise SavedLoginRefused("forbidden", "Viewers cannot log in or out on a team credential", 403)
    target = rpc.configurations_sign_in_target(project_id=project_id, configuration_uuid=configuration_uuid,
                                               expected_type=credential_type)
    if not target:
        raise SavedLoginRefused("not_found", "Credential not found in this project", 404)
    if target.get("error"):
        raise SavedLoginRefused("app_unavailable", target["error"], 400)
    return target


def sign_in_client(target: dict, browser_endpoint: Optional[str]) -> dict:
    """Client, secret, scope and token endpoint the code is exchanged with; nothing here comes from the browser."""
    data, app = target.get("data") or {}, target.get("app")
    if app:
        scopes = [s for s in app.get("scopes") or [] if s != "offline_access"]
        # Azure DevOps keeps its login in Main, so it needs a refresh token even with auto refresh off (#7922)
        keep = app.get("auto_refresh_token", True) or target.get("type") == "ado"
        if keep and app.get("provider") == "microsoft_entra":
            scopes = ["offline_access", *scopes]
        endpoint = app.get("token_endpoint")
        if not is_same_endpoint(endpoint or "", browser_endpoint):
            raise SavedLoginRefused("access_denied", "token_endpoint is not the sign-in address of this app", 403)
        return {"client_id": app.get("client_id"), "client_secret": app.get("client_secret"),
                "token_endpoint": endpoint, "scope": " ".join(scopes) or None, "post_login": app.get("post_login"),
                "account_lookup": app.get("account_lookup")}
    if not credential_token_endpoint_allowed(target["type"], data, browser_endpoint):
        raise SavedLoginRefused("access_denied", "token_endpoint is not the sign-in address of this credential", 403)
    scope = data.get("scopes") or data.get("scope")
    if isinstance(scope, list):
        scope = " ".join(scope)
    if scope and is_entra_authority_url(browser_endpoint) and "offline_access" not in scope.split():
        scope = f"offline_access {scope}"
    return {"client_id": data.get("client_id"), "client_secret": data.get("client_secret"),
            "token_endpoint": browser_endpoint, "scope": scope or None, "post_login": None, "account_lookup": None}


def save_signed_in_login(project_id: int, target: dict, token_data: dict, post_login: Optional[str],
                         account_lookup: Optional[str] = None) -> dict:
    """Run the provider's post-login step, save the login and drop cached tokens; return no token at all."""
    refresh, kind = token_data.get("refresh_token"), None
    if not refresh and (target.get("app") or {}).get("refresh_optional") and token_data.get("access_token"):
        # GitHub OAuth App token: never expires, no refresh token (D12); kept in the same hidden slot
        refresh, kind = token_data["access_token"], ACCESS_TOKEN_KIND
    if not refresh:
        raise SavedLoginRefused("no_refresh_token", NO_REFRESH_TOKEN_TEXT, 422)
    facts = run_post_login(post_login, token_data.get("access_token") or "", target.get("data") or {})
    account = _account_from(token_data) or lookup_account(
        account_lookup, token_data.get("access_token") or "", target["type"], facts, target.get("app"))
    saved = _rpc().configurations_save_stored_login(
        project_id=target["project_id"], configuration_uuid=target["uuid"], expected_type=target["type"],
        fields={"refresh_token": refresh}, login_meta={"account": account, **facts, **({"token_kind": kind} if kind else {})})
    if not saved:
        raise SavedLoginRefused("conflict", "The credential changed meanwhile; try the sign-in again", 409)
    forget_cached_tokens(target["uuid"])
    log.info("Login saved on %s credential %s", target["type"], target["uuid"])
    return {"account": account, "saved": True}


# Known types, used when the registry cannot be read; a failed read must not refuse every sign-in
KNOWN_SERVER_SAVED_TYPES = frozenset({MCP_LOGIN_TYPE, "dataverse", "teams", "outlook", "sharepoint", "ms_graph",
                                      "jira", "confluence", "github", "gitlab", "ado", "bitbucket",
                                      "figma"})


def is_server_saved(credential_type: Optional[str], login_types: Callable = None) -> bool:
    """Types whose login only Main holds: every registry type, the Microsoft/Dataverse types and mcp_login."""
    if not credential_type:
        return False
    if credential_type in (MCP_LOGIN_TYPE, "dataverse"):
        return True
    if login_types is None:
        from .stored_login_store import oauth_login_types  # pylint: disable=C0415
        login_types = oauth_login_types
    try:
        return credential_type in login_types()
    except Exception:  # pylint: disable=W0703
        log.warning("OAuth login types not read; using the known list for %s", credential_type)
        return credential_type in KNOWN_SERVER_SAVED_TYPES
