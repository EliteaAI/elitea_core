from pylon.core.tools import web

from ..utils.internal_tools import get_default_attachment_bucket


class RPC:
    @web.rpc("elitea_core_get_attachment_bucket", "get_attachment_bucket")
    def get_attachment_bucket(self, project_id: int) -> str:
        """The project's conversation attachments bucket, resolved the way chat resolves it."""
        return get_default_attachment_bucket(project_id)
