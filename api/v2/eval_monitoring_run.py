"""Run now for the project's monitored agents: all of them, or the ones named. Project admins only.

Joins the evaluation job already open (another project's, or the scheduled one) instead of waiting
for it; allowed once every few minutes per project.
"""

from flask import request
from pydantic import ValidationError
from pylon.core.tools import log  # pylint: disable=E0611,E0401

from tools import api_tools, auth, register_openapi

from ...models.pd.eval_monitoring import RunMonitoredNowRequest
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.eval_auto_service import run_now_project
from ...utils.project_settings_access import require_project_settings_admin
from .eval_monitoring_agents import MONITORING_READ, MONITORING_ROLES

# Each refusal's status. already_in_job (no version given) is not a refusal: the agents are being
# evaluated, just in a job that was open already.
_REFUSED = {'maintenance': 503, 'monitoring_disabled': 409, 'project_excluded': 409, 'cooldown': 429, 'daily_limit': 429,
            'nothing_monitored': 409, 'one_agent_for_a_version': 400, 'no_such_version': 404,
            'agent_busy': 409, 'job_full': 409, 'nothing_due': 200, 'already_in_job': 200}


def answer(result: dict):
    """The HTTP answer for a ``run_now_project`` result: always with a ``reason`` when nothing new
    started, and ``Retry-After`` on a 429."""
    if result.get('started') or result.get('joined'):
        return result, 200
    reason = result.get('reason') or 'nothing_due'
    status = _REFUSED.get(reason, 409)
    headers = {'Retry-After': str(int(result['retry_after']))} if status == 429 and result.get('retry_after') else {}
    return {**result, 'reason': reason}, status, headers


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Run monitored agents now",
        description="Queues the project's monitored agents (or {\"application_ids\": [...]}, at least one) "
                    "for evaluation now, whatever their last result. With one application id and a "
                    "\"version_id\", that version is evaluated live (e.g. one Analyze with AI forked); "
                    "that answers 409 agent_busy while the open job holds the agent.",
        request_body=RunMonitoredNowRequest,
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
        ],
        tags=["elitea_core/evaluation"],
    )
    @auth.decorators.check_api({"permissions": [MONITORING_READ], "recommended_roles": MONITORING_ROLES})
    @api_tools.endpoint_metrics
    @require_project_settings_admin
    def post(self, project_id: int, **kwargs):
        payload = request.get_json(silent=True) if request.data else {}
        if not isinstance(payload, dict):
            return {"error": "the body must be a JSON object"}, 400
        try:
            body = RunMonitoredNowRequest.model_validate(payload)
        except ValidationError as exc:
            return exc.errors(include_url=False, include_context=False, include_input=False), 400
        try:
            result = run_now_project(project_id, user_id=auth.current_user().get("id"),
                                     application_ids=body.application_ids, version_id=body.version_id)
        except Exception:  # pylint: disable=broad-except
            log.exception("Could not start the monitored agents of project %s", project_id)
            return {"error": "The evaluation could not be started"}, 503
        return answer(result)


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        "<int:project_id>",
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
