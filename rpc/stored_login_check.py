from pydantic import ValidationError
from pylon.core.tools import web, log

from ..models.pd.stored_login_refresh import StoredLoginCheckRequest


class RPC:
    @web.rpc('elitea_core_stored_login_access_token', 'stored_login_access_token_for_check')
    def stored_login_access_token_for_check(self, project_id, user_id, configuration_uuid, credential_type):
        """Access token of a saved login for a connection check (#7918); the refresh token stays in Main."""
        from ..utils.stored_login_check import access_token_for_check  # pylint: disable=C0415
        try:
            request = StoredLoginCheckRequest.model_validate({
                "project_id": project_id, "user_id": user_id, "configuration_uuid": configuration_uuid,
                "credential_type": credential_type})
        except ValidationError:
            return None   # malformed: refused before any lookup, nothing of it is logged
        try:
            return access_token_for_check(self, **request.model_dump())
        except Exception as e:  # pylint: disable=W0703
            log.warning("Stored login of credential %s not resolved for a check: %s",
                        configuration_uuid, type(e).__name__)
            return None
