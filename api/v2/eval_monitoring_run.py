"""Run now for the project's monitored agents: all of them, or the ones named. Project admins only.

Joins the evaluation job already open (another project's, or the scheduled one) instead of waiting
for it; allowed once every few minutes per project.
"""

from flask import request
from pylon.core.tools import log  # pylint: disable=E0611,E0401

from tools import api_tools, auth, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.eval_auto_service import run_now_project
from ...utils.project_settings_access import require_project_settings_admin
from .eval_monitoring_agents import MONITORING_READ, MONITORING_ROLES

_REFUSED = {'maintenance': 503, 'cooldown': 429, 'nothing_monitored': 409,
            'one_agent_for_a_version': 400, 'no_such_version': 404}


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Run monitored agents now",
        description="Queues the project's monitored agents (or {\"application_ids\": [...]}) for "
                    "evaluation now, whatever their last result. With one application id and a "
                    "\"version_id\", that version is evaluated live (e.g. one Analyze with AI forked).",
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
        ],
        tags=["elitea_core/evaluation"],
    )
    @auth.decorators.check_api({"permissions": [MONITORING_READ], "recommended_roles": MONITORING_ROLES})
    @api_tools.endpoint_metrics
    @require_project_settings_admin
    def post(self, project_id: int, **kwargs):
        body = request.json if request.is_json and isinstance(request.json, dict) else {}
        application_ids = body.get("application_ids")
        version_id = body.get("version_id")
        if version_id is not None and (not isinstance(version_id, int) or isinstance(version_id, bool)):
            return {"error": "version_id must be an integer"}, 400
        if application_ids is not None and (
                not isinstance(application_ids, list)
                or not all(isinstance(i, int) and not isinstance(i, bool) for i in application_ids)):
            return {"error": "application_ids must be a list of integers"}, 400
        try:
            result = run_now_project(project_id, user_id=auth.current_user().get("id"),
                                     application_ids=application_ids, version_id=version_id)
        except Exception:  # pylint: disable=broad-except
            log.exception("Could not start the monitored agents of project %s", project_id)
            return {"error": "The evaluation could not be started"}, 503
        if result.get("started") or result.get("joined"):
            return result, 200
        if result.get("already_in_job"):
            # Every named agent is already in the open job: nothing new, and nothing wrong.
            return {**result, "reason": "already_in_job"}, 200
        return result, _REFUSED.get(result.get("reason"), 409)


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        "<int:project_id>",
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
