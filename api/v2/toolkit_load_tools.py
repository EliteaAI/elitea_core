"""Load the tools of a saved remote MCP toolkit (#8104)."""
from pylon.core.tools import log
from tools import api_tools, auth, config as c, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.exceptions import PoolSaturationError
from ...utils.folder_access import require_folder_access, TOOLKIT_ENTITY_TYPES
from ...utils.mcp_config import is_mcp_exposure_enabled
from ...utils.mcp_load_tools import load_toolkit_tools


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Load the tools of a remote MCP toolkit",
        description="Connect to the server of a saved remote MCP toolkit, return its tools and store them on the toolkit.",
        mcp_description="""
        USE after creating a remote MCP toolkit, or when its server has new tools: connects to the server saved in the
        toolkit, returns the names and descriptions of its tools and stores the list on the toolkit. It does not
        change which tools are selected. Takes the toolkit id only; to change the URL, headers or login use
        put_elitea_core_tool first. If the server needs a sign-in, the error has a link: give it to the user, then
        call this again.""",
        tags=["elitea_core/toolkits"],
        mcp_tool=True,
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.tool.update"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(TOOLKIT_ENTITY_TYPES, 'toolkit_id', write=True)
    def post(self, project_id: int, toolkit_id: int):
        if not is_mcp_exposure_enabled():
            return {"error": "MCP exposure is disabled on this deployment"}, 403
        try:
            return load_toolkit_tools(self.module, project_id, auth.current_user()['id'], toolkit_id)
        except PoolSaturationError as e:
            return {
                "error": "temporarily_unavailable",
                "message": "No worker could take this call. Please try again in a few seconds.",
                "retry_after": e.retry_after,
            }, 503
        except Exception as e:  # pylint: disable=W0703
            # The text of the error may carry a header or a token: only its type is kept
            log.error("Loading the tools of MCP toolkit %s failed: %s", toolkit_id, type(e).__name__)
            return {"error": "The tools could not be loaded"}, 500


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<int:toolkit_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
