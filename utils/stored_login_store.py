"""Where a stored OAuth login is read and its rotated refresh token written; the one place #7132 changes."""

from typing import Callable, Optional

from pylon.core.tools import log

RPC_TIMEOUT_SECONDS = 5


def _rpc(rpc=None):
    if rpc is not None:
        return rpc
    from tools import rpc_tools  # pylint: disable=C0415
    return rpc_tools.RpcMixin().rpc.timeout(RPC_TIMEOUT_SECONDS)


def load_login(project_id: int, user_id, configuration_uuid: str, credential_type: str, rpc=None) -> Optional[dict]:
    """The saved login of a credential the user's run can expand, or None; the DB decides, never the payload."""
    return _rpc(rpc).configurations_get_stored_login(
        project_id=project_id, user_id=user_id, configuration_uuid=configuration_uuid, expected_type=credential_type)


def save_rotated_login(config: dict, rotated: str, rpc=None) -> bool:
    """Write a rotated refresh token to the credential's own project, unless the login changed since it was read."""
    if not config.get("project_id") or not config.get("type"):
        return False
    return bool(_rpc(rpc).configurations_save_stored_login(
        project_id=config["project_id"], configuration_uuid=config["configuration_uuid"],
        expected_type=config["type"], fields={"refresh_token": rotated},
        expected_refresh_token=config["refresh_token"]))


def clear_dead_login(project_id: int, configuration_uuid: str, credential_type: str, dead_token: str,
                     rpc=None) -> None:
    """Drop a refresh token the provider refused for good; pinned, so a newer re-login is never wiped (#7859)."""
    try:
        _rpc(rpc).configurations_save_stored_login(
            project_id=project_id, configuration_uuid=configuration_uuid, expected_type=credential_type,
            fields={"refresh_token": None}, expected_refresh_token=dead_token)
    except Exception:  # pylint: disable=W0703
        log.warning("Expired saved login of credential %s was not cleared", configuration_uuid)


def oauth_login_types(rpc=None) -> frozenset:
    """Credential types a registered OAuth provider serves, from the configurations plugin."""
    return frozenset(_rpc(rpc).configurations_oauth_login_types())


def rotation_saver(rpc=None) -> Callable:
    return lambda config, rotated: save_rotated_login(config, rotated, rpc)
