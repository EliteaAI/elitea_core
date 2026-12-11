from ...utils.constants import PROMPT_LIB_MODE
from ...utils.conversation_access import _admin_checker
from tools import api_tools, auth, config as c, register_openapi  # pylint: disable=E0401


class PromptLibAPI(api_tools.APIModeHandler):  # pylint: disable=R0903
    @register_openapi(
        name="Get run progress",
        description="Current step of a running agent or pipeline run, keyed by the run_id returned with task_id. "
                    "The first call starts progress for the run and may wait a few seconds; later calls are cheap. "
                    "No tool arguments or outputs are returned.",
        parameters=[
            {"name": "project_id", "in": "path", "required": True, "schema": {"type": "integer"}},
            {"name": "run_id", "in": "path", "required": True, "schema": {"type": "string"}},
        ],
        tags=["elitea_core/applications"],
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.task.get"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, run_id: str, **kwargs):
        caller_id = auth.current_user().get("id")
        # The admin RPC runs only when the caller is not the run's owner
        def is_admin(_owner_id):
            try:
                return _admin_checker(project_id, caller_id)()
            except Exception:  # pylint: disable=W0703
                return False
        return self.module.run_progress_get(project_id, run_id, caller_id, is_admin)


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<string:run_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
