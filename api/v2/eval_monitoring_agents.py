"""The project's monitored agents: which agents the scheduled evaluation watches, and how.

Read by anyone who may view the Monitoring page; changed by project admins only (and the owner of a
personal project).
"""

from flask import request
from pydantic import ValidationError
from pylon.core.tools import log  # pylint: disable=E0611,E0401

from tools import api_tools, config as c, auth, register_openapi

from ...models.pd.eval_monitoring import MonitoredAgentPick, MonitoredAgentsAdd
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.eval_monitoring_service import (
    MonitoringError, add_agents, agent_tags, list_selection, remove_agent, update_agent,
)
from ...utils.project_settings_access import require_project_settings_admin

MONITORING_READ = "models.applications.evaluation.monitoring.read"
MONITORING_ROLES = {
    c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
    c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
}
_PATH = [
    {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
]
_AGENT_PATH = _PATH + [{"name": "application_id", "in": "path", "schema": {"type": "integer"}}]


def _failed(exc: MonitoringError):
    return {"error": str(exc)}, exc.status


def _invalid(exc: ValidationError):
    return exc.errors(include_url=False, include_context=False, include_input=False), 400


def _picks(model) -> list:
    """The validated picks as the service takes them: unset settings left out, not sent as None."""
    return [{**pick.model_dump(exclude={'settings'}), 'settings': pick.settings.model_dump(exclude_none=True)}
            for pick in model]


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="List the project's monitored agents",
        description="The agents the scheduled evaluation monitors in this project, with their settings. "
                    "With an application_id: that agent's version tags, which a tag pick can choose from.",
        parameters=_PATH,
        tags=["elitea_core/evaluation"],
    )
    @auth.decorators.check_api({"permissions": [MONITORING_READ], "recommended_roles": MONITORING_ROLES})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, application_id: int = None, **kwargs):
        if application_id is not None:
            return {"application_id": application_id, "tags": agent_tags(project_id, application_id)}, 200
        return list_selection(project_id), 200

    @register_openapi(
        name="Add agents to monitoring",
        description="Body: one agent, or {\"agents\": [...]}. Each takes application_id, version_policy "
                    "(default | tag), version_tag and settings (mode, history_window_days, "
                    "history_max_turns). An agent already monitored is updated. Project admins only.",
        parameters=_PATH,
        tags=["elitea_core/evaluation"],
    )
    @auth.decorators.check_api({"permissions": [MONITORING_READ], "recommended_roles": MONITORING_ROLES})
    @api_tools.endpoint_metrics
    @require_project_settings_admin
    def post(self, project_id: int, **kwargs):
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return {"error": "the body must be a JSON object"}, 400
        try:
            body = MonitoredAgentsAdd.model_validate(payload if "agents" in payload else {"agents": [payload]})
        except ValidationError as exc:
            return _invalid(exc)
        if any(pick.application_id is None for pick in body.agents):
            return {"error": "application_id is required for each agent"}, 400
        try:
            return add_agents(project_id, _picks(body.agents), user_id=auth.current_user().get("id")), 200
        except MonitoringError as exc:
            return _failed(exc)

    @register_openapi(
        name="Change a monitored agent's settings",
        description="Replaces the agent's version choice and settings. Project admins only.",
        parameters=_AGENT_PATH,
        tags=["elitea_core/evaluation"],
    )
    @auth.decorators.check_api({"permissions": [MONITORING_READ], "recommended_roles": MONITORING_ROLES})
    @api_tools.endpoint_metrics
    @require_project_settings_admin
    def put(self, project_id: int, application_id: int = None, **kwargs):
        if application_id is None:
            return {"error": "application_id is required"}, 400
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return {"error": "the body must be a JSON object"}, 400
        try:
            pick = MonitoredAgentPick.model_validate(payload)
        except ValidationError as exc:
            return _invalid(exc)
        try:
            return update_agent(project_id, application_id, _picks([pick])[0]), 200
        except MonitoringError as exc:
            return _failed(exc)

    @register_openapi(
        name="Remove an agent from monitoring",
        description="Its past results and runs are kept. Project admins only.",
        parameters=_AGENT_PATH,
        tags=["elitea_core/evaluation"],
    )
    @auth.decorators.check_api({"permissions": [MONITORING_READ], "recommended_roles": MONITORING_ROLES})
    @api_tools.endpoint_metrics
    @require_project_settings_admin
    def delete(self, project_id: int, application_id: int = None, **kwargs):
        if application_id is None:
            return {"error": "application_id is required"}, 400
        if not remove_agent(project_id, application_id):
            return {"error": "the agent is not monitored"}, 404
        log.info("monitoring: agent %s of project %s removed", application_id, project_id)
        return {"ok": True}, 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        "<int:project_id>",
        "<int:project_id>/<int:application_id>",
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
