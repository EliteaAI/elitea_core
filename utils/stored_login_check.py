"""A saved login's access token for a connection check (#7918): Main refreshes and saves the rotation."""

from typing import Callable, Optional

CHECKED_TYPES = frozenset({"sharepoint", "outlook", "teams", "ms_graph", "dataverse", "jira", "confluence", "github",
                           "gitlab", "ado", "bitbucket"})


def access_token_for_check(module, project_id: int, user_id, configuration_uuid: str, credential_type: str,
                           load_fn: Optional[Callable] = None, refresh_fn: Optional[Callable] = None,
                           save_fn: Optional[Callable] = None) -> Optional[str]:
    """None when there is no saved login, it expired, or the provider did not answer."""
    from .stored_oauth_tokens import LOGIN_RESOLVERS, StoredLoginExpired, get_access_token  # pylint: disable=C0415
    if credential_type not in CHECKED_TYPES or not configuration_uuid:
        return None
    if load_fn is None or refresh_fn is None or save_fn is None:
        from tools import rpc_tools  # pylint: disable=C0415,E0401
        from .mcp_oauth import refresh_token  # pylint: disable=C0415
        from .stored_login_store import load_login, rotation_saver  # pylint: disable=C0415
        rpc = rpc_tools.RpcMixin().rpc.timeout(5)
        load_fn = load_fn or (lambda *args: load_login(*args, rpc))
        refresh_fn, save_fn = refresh_fn or refresh_token, save_fn or rotation_saver(rpc)
    config = load_fn(project_id, user_id, configuration_uuid, credential_type)
    if not config or not config.get("refresh_token") or config.get("configuration_uuid") != configuration_uuid:
        return None
    try:
        login = LOGIN_RESOLVERS[f"{credential_type}_configuration"](config)
        if not login:
            return None
        return get_access_token(module.get_redis_client(), config, login, refresh_fn, save_fn=save_fn)
    except StoredLoginExpired:
        return None
    finally:
        for field in ("refresh_token", "client_secret"):
            config.pop(field, None)
