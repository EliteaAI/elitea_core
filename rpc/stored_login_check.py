from pylon.core.tools import web, log


class RPC:
    @web.rpc('elitea_core_stored_login_access_token', 'stored_login_access_token_for_check')
    def stored_login_access_token_for_check(self, project_id: int, user_id, configuration_uuid: str,
                                            credential_type: str):
        """Access token of a saved login for a connection check (#7918); the refresh token stays in Main."""
        from ..utils.stored_login_check import access_token_for_check  # pylint: disable=C0415
        try:
            return access_token_for_check(self, project_id, user_id, configuration_uuid, credential_type)
        except Exception as e:  # pylint: disable=W0703
            log.warning("Stored login of credential %s not resolved for a check: %s",
                        configuration_uuid, type(e).__name__)
            return None
