"""Access tokens for credentials holding a stored OAuth login, so runs without browser tokens can use them."""

import hashlib
import time
from collections.abc import Mapping, Set
from typing import Callable, Optional
from urllib.parse import urlparse

from pylon.core.tools import log

ENTRA_AUTHORITY = "https://login.microsoftonline.com/"
GRAPH_DEFAULT_SCOPE = "https://graph.microsoft.com/.default"
CACHE_PREFIX = "oauth:stored:at:"
SCOPE_REFUSED_PREFIX = "oauth:stored:scoperefused:"
LOCK_PREFIX = "oauth:stored:lock:"
LOCK_SECONDS = 30
LOCK_WAIT_SECONDS = 5
LOCK_POLL_SECONDS = 0.25
EXPIRY_MARGIN_SECONDS = 120
GRAPH_CONFIGURATION_KEYS = ("sharepoint_configuration", "outlook_configuration", "teams_configuration",
                            "ms_graph_configuration")
SAVED_LOGIN_BACKS_BROWSER_TOKEN = frozenset({"sharepoint"})
# The login can never be refreshed again (revoked, expired, or its app is gone); anything else is transient.
# GitHub names a revoked or expired refresh token `bad_refresh_token` and a wrong app secret
# `incorrect_client_credentials`, both with HTTP 200 (#7859)
EXPIRED_ERRORS = frozenset({"invalid_grant", "invalid_client", "unauthorized_client",
                            "bad_refresh_token", "incorrect_client_credentials"})


CLIENT_ERRORS = frozenset({"invalid_client", "unauthorized_client", "incorrect_client_credentials"})


class StoredLoginExpired(Exception):
    """The saved login of a credential was refused for good: the owner must sign in again."""

    def __init__(self, configuration_uuid: str, error: str):
        super().__init__(f"stored login of {configuration_uuid} expired: {error}")
        self.configuration_uuid, self.error = configuration_uuid, error


class StoredLoginScopeRefused(Exception):
    """The saved login stands, but the provider refuses it the extra scope its login asked for (#7753)."""


def _graph_login(config: dict) -> Optional[dict]:
    authority = (config.get("oauth_discovery_endpoint") or "").rstrip("/")
    authority = authority.removesuffix("/v2.0")  # the token path already carries v2.0
    if not authority.startswith(ENTRA_AUTHORITY):
        return None
    scopes = config.get("scopes") or [GRAPH_DEFAULT_SCOPE]
    if isinstance(scopes, str):
        scopes = scopes.split()
    return {"authority": authority, "token_key": config.get("oauth_discovery_endpoint"),
            "token_endpoint": f"{authority}/oauth2/v2.0/token",
            "scope": " ".join(["offline_access", *[s for s in scopes if s != "offline_access"]])}


def _dataverse_login(config: dict) -> Optional[dict]:
    tenant = (config.get("tenant_id") or "").strip()
    host = (urlparse((config.get("url") or "").strip()).hostname or "").lower()
    if not tenant or not host.endswith(".dynamics.com"):
        return None
    authority = f"{ENTRA_AUTHORITY}{tenant}"
    return {"authority": authority, "token_key": authority, "token_endpoint": f"{authority}/oauth2/v2.0/token",
            "scope": f"https://{host}/user_impersonation offline_access"}


def canonical_resource(server_url: str) -> str:
    """Same key the SDK looks MCP tokens up by (lowercase scheme/host, no trailing slash)."""
    parsed = urlparse((server_url or "").strip())
    resource = parsed._replace(scheme=parsed.scheme.lower(), netloc=parsed.netloc.lower()).geturl()
    return resource[:-1] if resource.endswith("/") else resource


def _mcp_login(config: dict) -> Optional[dict]:
    url, token_endpoint = (config.get("url") or "").strip(), (config.get("token_endpoint") or "").strip()
    if not url.startswith(("https://", "http://")) or not token_endpoint.startswith(("https://", "http://")):
        return None
    scopes = config.get("scopes") or ""
    scope = " ".join(scopes) if isinstance(scopes, list) else str(scopes)
    return {"authority": token_endpoint, "token_endpoint": token_endpoint, "token_key": canonical_resource(url),
            "scope": scope.strip() or None, "resource": config.get("resource") or None, "mcp": True}


MCP_LOGIN_KEY = "mcp_login_configuration"


def _catalogue_servers() -> dict:
    """MCP servers of the admin config, as the indexer last reported them; empty until its first report."""
    try:
        from tools import this  # pylint: disable=C0415,E0401
        return getattr(this.module, "mcp_prebuilt_configs", None) or {}
    except Exception:  # pylint: disable=W0703
        return {}


def _catalogue_server(tool: dict) -> Optional[dict]:
    """The admin config of a pre-configured toolkit ({} when it is gone); None for any other toolkit."""
    settings, type_ = (tool or {}).get("settings") or {}, (tool or {}).get("type") or ""
    if not type_.startswith("mcp_"):
        return None
    name = str(settings.get("server_name") or type_.removeprefix("mcp_"))
    return _catalogue_servers().get(name.lower().replace(" ", "_").strip()) or {}


def mcp_server_url(tool: dict) -> Optional[str]:
    """The URL the runtime connects an MCP toolkit to; a pre-configured one never uses a URL from its own settings."""
    server = _catalogue_server(tool)
    return (((tool or {}).get("settings") or {}) if server is None else server).get("url")


def saved_login_supported(tool: dict) -> bool:
    """False when the admin marked the server as giving no refresh token: only a browser sign-in works there."""
    return (_catalogue_server(tool) or {}).get("refresh_supported", True) is not False


def is_catalogue_url(server_url: Optional[str]) -> bool:
    return bool(server_url) and any(
        server.get("url") and canonical_resource(server["url"]) == canonical_resource(server_url)
        for server in _catalogue_servers().values())


def catalogue_oauth_client(server_url: Optional[str]) -> Optional[dict]:
    """The OAuth client the admin config holds for this server. Its secret stays in Main and is never saved."""
    for server in _catalogue_servers().values():
        if server_url and server.get("client_id") and server.get("url") \
                and canonical_resource(server["url"]) == canonical_resource(server_url):
            return {"client_id": server["client_id"], "client_secret": server.get("client_secret") or None,
                    "scopes": server.get("scopes") or server.get("scope")}
    return None


def with_effective_client(config: dict) -> dict:
    """A login saved without a client was made with the admin's one, which is read again at each use."""
    client = None if config.get("client_id") else catalogue_oauth_client(config.get("url"))
    return {**config, "client_id": client["client_id"], "client_secret": client["client_secret"]} if client else config


def mcp_login_fits_tool(tool: dict, login_url: Optional[str]) -> bool:
    """A saved MCP login serves only the server it was made for; the SDK keys tokens by the toolkit's URL."""
    tool_url = mcp_server_url(tool)
    return bool(tool_url and login_url) and saved_login_supported(tool) \
        and canonical_resource(tool_url) == canonical_resource(login_url)


def _provider_login(config: dict) -> Optional[dict]:
    """Any credential signed in through a registered OAuth app: the provider facts come with the stored login."""
    oauth = config.get("oauth")
    endpoint = (oauth.get("token_endpoint") or "").strip() if isinstance(oauth, dict) else ""
    if not endpoint.startswith(("https://", "http://")):
        return None
    # An Entra login names its resource on refresh, or Entra returns a Graph token (#7922)
    scopes = [s for s in (oauth.get("scopes") or []) if s and s != "offline_access"]
    return {"authority": endpoint, "token_endpoint": endpoint, "token_key": oauth.get("provider") or endpoint,
            "scope": " ".join(["offline_access", *scopes]) if scopes else None, "expired_errors": tuple(oauth.get("expired_errors") or ())}


STATIC_LOGIN_RESOLVERS = {**{key: _graph_login for key in GRAPH_CONFIGURATION_KEYS},
                          "dataverse_configuration": _dataverse_login, MCP_LOGIN_KEY: _mcp_login}
PROVIDER_TYPES_TTL_SECONDS = 60
_provider_types = {"at": 0.0, "types": frozenset()}


def provider_login_keys() -> frozenset:
    """Settings keys of credential types a registered provider serves; a failed read keeps the last answer."""
    if time.monotonic() - _provider_types["at"] >= PROVIDER_TYPES_TTL_SECONDS:
        try:
            from .stored_login_store import oauth_login_types  # pylint: disable=C0415
            _provider_types["types"] = frozenset(f"{t}_configuration" for t in oauth_login_types())
            _provider_types["at"] = time.monotonic()   # stamped on success only: a failure is retried next call
        except Exception as e:  # pylint: disable=W0703
            log.warning("OAuth provider types not read: %s", type(e).__name__)
    return _provider_types["types"]


class _LoginResolvers(Mapping):
    """Static entries (Microsoft, Dataverse, MCP) win; any other type a provider serves resolves generically."""

    def __getitem__(self, key):
        if key in STATIC_LOGIN_RESOLVERS:
            return STATIC_LOGIN_RESOLVERS[key]
        if key in provider_login_keys():
            return _provider_login
        raise KeyError(key)

    def __iter__(self):
        return iter([*STATIC_LOGIN_RESOLVERS, *sorted(provider_login_keys() - set(STATIC_LOGIN_RESOLVERS))])

    def __len__(self):
        return len(STATIC_LOGIN_RESOLVERS) + len(provider_login_keys() - set(STATIC_LOGIN_RESOLVERS))


class _UnattendedLoginTypes(Set):
    """Credential types whose saved login Main can refresh: the keys of LOGIN_RESOLVERS, as they stand now."""

    def __contains__(self, key):
        return key in LOGIN_RESOLVERS

    def __iter__(self):
        return iter(LOGIN_RESOLVERS)

    def __len__(self):
        return len(LOGIN_RESOLVERS)


LOGIN_RESOLVERS = _LoginResolvers()
UNATTENDED_LOGIN_TYPES = _UnattendedLoginTypes()


def iter_credential_refs(tools: list):
    """(configuration_uuid, credential type, resolver, tool) per tool credential; only pointers are taken."""
    for tool in tools or []:
        settings = (tool or {}).get("settings") or {}
        for settings_key, resolve in LOGIN_RESOLVERS.items():
            config = settings.get(settings_key)
            if not isinstance(config, dict) or not config.get("configuration_uuid"):
                continue
            yield config["configuration_uuid"], settings_key.removesuffix("_configuration"), resolve, tool


def _browser_mcp_token_key(tokens: dict, token_key: str, tool: dict) -> Optional[str]:
    # The SDK also matches the toolkit type (pre-built MCPs); only a live browser token wins over the saved login
    for key in (token_key, (tool or {}).get("type") or ""):
        value = tokens.get(key) if key else None
        if (isinstance(value, dict) and value.get("access_token")) or (isinstance(value, str) and value):
            return key
    return None


def _login_fingerprint(config: dict, login: dict) -> str:
    # Ties the cache entry to this exact login, so a different or re-done login never reads another's token
    material = "|".join([str(config.get("refresh_token")), str(config.get("client_id")),
                         login["authority"], str(login.get("scope"))])
    return hashlib.sha256(material.encode()).hexdigest()[:32]


ENDPOINT_OK_PREFIX = "oauth:stored:ep:"
ENDPOINT_OK_SECONDS = 3600


def _mcp_endpoint_trusted(redis, login: dict, server_url: str, discover: Callable) -> bool:
    """The saved token endpoint is still the one the MCP server advertises; checked hourly per server+endpoint."""
    key = ENDPOINT_OK_PREFIX + hashlib.sha256(f"{server_url}|{login['token_endpoint']}".encode()).hexdigest()[:32]
    if redis.get(key):
        return True
    try:
        trusted = login["token_endpoint"] in discover(server_url)
    except Exception:  # pylint: disable=W0703
        return False
    if trusted:
        redis.setex(key, ENDPOINT_OK_SECONDS, "1")
    return trusted


def _non_expiring_token(config: dict, rejected_fp: Optional[str], fresh: bool = False,
                        get: Optional[Callable] = None) -> str:
    # Nothing to refresh: the provider rejecting this very token means it was revoked
    token = config["refresh_token"]
    # Same fingerprint as stored_login_grant.token_fp, which the SDK sends for a rejected token
    if rejected_fp is not None and hashlib.sha256(token.encode()).hexdigest()[:16] == rejected_fp:
        raise StoredLoginExpired(config["configuration_uuid"], "revoked")
    if fresh and _revoked_at_github(config, token, get):
        raise StoredLoginExpired(config["configuration_uuid"], "revoked")
    return token


def _revoked_at_github(config: dict, token: str, get: Optional[Callable]) -> bool:
    """A fresh check (pre-run) asks GitHub once; only a 401 counts, any other failure is transient."""
    base = str(config.get("base_url") or "https://api.github.com").strip().rstrip("/")
    if get is None:
        import requests  # pylint: disable=C0415
        get = requests.get
    try:
        reply = get(f"{base}/user", headers={"Authorization": f"Bearer {token}"}, timeout=10)
    except Exception:  # pylint: disable=W0703
        return False
    return getattr(reply, "status_code", None) == 401


def get_access_token(redis, config: dict, login: dict, refresh_fn: Callable, sleep: Callable = time.sleep,
                     save_fn: Optional[Callable] = None, discover_fn: Optional[Callable] = None,
                     fresh: bool = False, rejected_fp: Optional[str] = None) -> Optional[str]:
    """Cached access token for the stored login, refreshed at most once per lifetime; None on a transient error.
    `fresh` (#7859) skips the cache; `rejected_fp` (#7916) serves a cached token other than the rejected one."""
    if config.get("token_kind") == "access":
        return _non_expiring_token(config, rejected_fp, fresh)
    uses_admin_client = False
    if login.get("mcp"):
        uses_admin_client = not config.get("client_id")
        config = with_effective_client(config)
        if not config.get("client_id"):
            # Asked without a client, the provider would answer invalid_client and the login would be dropped
            log.warning("Saved MCP login %s: its OAuth client is not in the admin config; not refreshed",
                        config.get("configuration_uuid"))
            return None
    suffix = f"{config['configuration_uuid']}:{_login_fingerprint(config, login)}"
    cache_key, lock_key = f"{CACHE_PREFIX}{suffix}", f"{LOCK_PREFIX}{suffix}"
    refused_key = f"{SCOPE_REFUSED_PREFIX}{suffix}"
    if login.get("scope_only") and redis.get(refused_key):
        raise StoredLoginScopeRefused()
    if rejected_fp is not None:
        from .stored_login_grant import token_fp  # pylint: disable=C0415
        cached = redis.get(cache_key)
        if cached and token_fp(cached) != rejected_fp:
            return cached   # another run already refreshed past the rejected token
        fresh = True
    stale = redis.get(cache_key) if fresh else None
    cached = None if fresh else redis.get(cache_key)
    if cached:
        return cached
    if not redis.set(lock_key, "1", nx=True, ex=LOCK_SECONDS):
        # Another run is refreshing this login; wait for its result instead of reporting a false logout
        for _ in range(int(LOCK_WAIT_SECONDS / LOCK_POLL_SECONDS)):
            sleep(LOCK_POLL_SECONDS)
            cached = redis.get(cache_key)
            if cached and cached != stale:  # a fresh check never takes the token it was asked to look past
                return cached
        return None
    try:
        cached = redis.get(cache_key)
        if cached and (not fresh or cached != stale):
            return cached   # refreshed by another caller between our check and the lock: never reuse its old token
        if login.get("mcp") and discover_fn and not _mcp_endpoint_trusted(redis, login, config.get("url"), discover_fn):
            # The secret and refresh token never go to an endpoint the server does not advertise (edited credential)
            log.warning("Saved MCP login %s: token endpoint not advertised by its server; not refreshed",
                        config.get("configuration_uuid"))
            return None
        extra = {"resource": login["resource"]} if login.get("resource") else {}
        data = refresh_fn(
            token_endpoint=login["token_endpoint"],
            refresh_token_value=config["refresh_token"],
            client_id=config.get("client_id"),
            client_secret=config.get("client_secret"),
            scope=login.get("scope"),
            **extra,
        )
        token = data.get("access_token")
        if not token:
            return None
        lifetime = int(data.get("expires_in") or 3600)
        # Short-lived tokens (some MCP servers: 1-5 min) still get cached, else every run refreshes
        ttl = lifetime - min(EXPIRY_MARGIN_SECONDS, lifetime // 4)
        if ttl > 0:
            redis.setex(cache_key, ttl, token)
        # Cached first: runs waiting on the lock read the token without waiting for the slower vault write
        rotated = data.get("refresh_token")
        if rotated and rotated != config["refresh_token"] and _save_rotated(save_fn, config, rotated) and ttl > 0:
            # The next run loads the rotated token: cache under its fingerprint too, or every run refreshes again
            rotated_fp = _login_fingerprint({**config, "refresh_token": rotated}, login)
            redis.setex(f"{CACHE_PREFIX}{config['configuration_uuid']}:{rotated_fp}", ttl, token)
        return token
    except Exception as e:  # pylint: disable=W0703
        if getattr(e, "passthrough", False):   # the caller's own refusal (#7916 rate limit), not a provider failure
            raise
        error = getattr(e, "error", None)
        if uses_admin_client and error in CLIENT_ERRORS:
            log.warning("Saved MCP login %s: the provider refused the OAuth client of the admin config (%s)",
                        config.get("configuration_uuid"), error)
            return None   # the admin's mistake: the users' logins stay and work again once it is fixed
        if login.get("scope_only") and error == "invalid_grant":
            redis.delete(cache_key)
            redis.setex(refused_key, 600, "1")
            raise StoredLoginScopeRefused() from None
        if error in EXPIRED_ERRORS or error in login.get("expired_errors", ()):
            _forget_tokens(redis, cache_key, config["configuration_uuid"])
            raise StoredLoginExpired(config["configuration_uuid"], error) from None
        log.warning("Stored OAuth login refresh failed for credential %s: %s",
                    config.get("configuration_uuid"), type(e).__name__)
        return None
    finally:
        redis.delete(lock_key)


def _forget_tokens(redis, cache_key: str, configuration_uuid: str) -> None:
    # A dead login's token must not serve the next runs; rotations cached it under older fingerprints too
    keys = {cache_key, *getattr(redis, "scan_iter", lambda **k: ())(match=f"{CACHE_PREFIX}{configuration_uuid}:*",
                                                                     count=100)}
    for key in keys:
        redis.delete(key)


def make_rotation_saver(rpc) -> Callable:
    """save_fn writing a rotated refresh token back to the credential's own project, unless the login changed."""
    from .stored_login_store import rotation_saver  # pylint: disable=C0415
    return rotation_saver(rpc)


def _save_rotated(save_fn: Optional[Callable], config: dict, rotated: str) -> bool:
    # Providers that rotate on every use invalidate the old token, so a lost write-back means a re-login later
    if save_fn is None:
        log.warning("Stored OAuth login of credential %s rotated but cannot be saved here",
                    config.get("configuration_uuid"))
        return False
    try:
        if save_fn(config, rotated):
            return True
        log.warning("Rotated refresh token of credential %s not saved: the login changed meanwhile",
                    config.get("configuration_uuid"))
    except Exception as e:  # pylint: disable=W0703
        log.warning("Rotated refresh token of credential %s not saved: %s", config.get("configuration_uuid"),
                    type(e).__name__)
    return False


def collect_payload_tools(payload: dict) -> list:
    tools = list(payload.get("tools") or [])
    application = payload.get("application") if isinstance(payload.get("application"), dict) else {}
    for entry in (application.get("subagent_version_details") or {}).values():
        tools.extend(((entry or {}).get("version_details") or {}).get("tools") or [])
    return tools


MCP_LOGIN_SECRET_FIELDS = ("refresh_token", "client_secret")


def strip_mcp_login_secrets(tools: list) -> None:
    # The runtime only needs the access token; the long-lived login never leaves Main
    for tool in tools or []:
        config = ((tool or {}).get("settings") or {}).get(MCP_LOGIN_KEY)
        if isinstance(config, dict):
            for field in MCP_LOGIN_SECRET_FIELDS:
                config.pop(field, None)


def inject_stored_oauth_tokens(payload: dict, redis, refresh_fn: Callable, load_fn: Callable,
                               save_fn: Optional[Callable] = None, discover_fn: Optional[Callable] = None,
                               allowed_uuids: Optional[Set] = None, grant_scope: Optional[tuple] = None) -> int:
    """Add stored-login access tokens to payload['mcp_tokens'] (browser tokens win); `allowed_uuids` limits them under
    enforce, `grant_scope` (project_id, user_id) records them for the mid-run refresh grant (#7916)."""
    # Payload tool dicts can be client-supplied: only their uuid is used, the login comes from load_fn (DB)
    tokens = payload.setdefault("mcp_tokens", {})
    strip_mcp_login_secrets(collect_payload_tools(payload))
    added, seen = 0, set()
    for configuration_uuid, credential_type, resolve, tool in iter_credential_refs(collect_payload_tools(payload)):
        if configuration_uuid in seen:
            continue
        seen.add(configuration_uuid)
        if allowed_uuids is not None and configuration_uuid not in allowed_uuids:
            continue
        config = load_fn(configuration_uuid, credential_type)
        if not config or not config.get("refresh_token") or config.get("configuration_uuid") != configuration_uuid:
            continue
        login = resolve(config)
        if not login:
            continue
        if login.get("mcp"):
            if not mcp_login_fits_tool(tool, config.get("url")):
                log.warning("Saved MCP login %s is for another server than its toolkit; not used", configuration_uuid)
                seen.discard(configuration_uuid)   # another toolkit of the run may be on the login's own server
                continue
            # The SDK sends a token keyed by canonical URL only to that server, so it cannot leak elsewhere
            token_key = login["token_key"]
            browser_key = _browser_mcp_token_key(tokens, token_key, tool)
        else:
            token_key = f"{configuration_uuid}:{login['token_key']}"
            if token_key in tokens:
                if grant_scope is not None and credential_type in SAVED_LOGIN_BACKS_BROWSER_TOKEN:
                    from .stored_login_grant import mark_grantable  # pylint: disable=C0415
                    mark_grantable(redis, payload, *grant_scope, configuration_uuid, credential_type)
                continue
        try:
            token = get_access_token(redis, config, login, refresh_fn, save_fn=save_fn, discover_fn=discover_fn)
        except StoredLoginExpired:
            log.warning("Stored OAuth login of credential %s expired", configuration_uuid)
            continue
        if token and login.get("mcp") and browser_key:
            # Browser token still goes first; the SDK retries with this one if the server rejects it
            entry = tokens[browser_key]
            tokens[browser_key] = {**(entry if isinstance(entry, dict) else {"access_token": entry}),
                                   "fallback_access_token": token}
            if browser_key != token_key:
                # Kept under a toolkit type, which names no server: the SDK compares this URL before it uses the login
                tokens[browser_key]["fallback_server_url"] = token_key
        elif token:
            tokens[token_key] = {"access_token": token}
            added += 1
            if grant_scope is not None and not login.get("mcp"):
                from .stored_login_grant import mark_grantable  # pylint: disable=C0415
                mark_grantable(redis, payload, *grant_scope, configuration_uuid, credential_type)
    return added
