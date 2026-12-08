"""The project's Monitoring view: one row per monitored agent with its latest evaluation, the status
tiles and a short score trend. Scores and reasons only, never chat text (the run page redacts)."""

from flask import request
from pylon.core.tools import log  # pylint: disable=E0611,E0401

from tools import api_tools, auth, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.eval_monitoring_service import monitoring_view
from .eval_monitoring_agents import MONITORING_READ, MONITORING_ROLES


def _int_arg(name: str, default: int) -> int:
    try:
        return int(request.args.get(name, default))
    except (TypeError, ValueError):
        return default


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Monitoring view",
        description="Monitored agents with their latest status, score, reason, mode, trigger and run, "
                    "the status counts and a score trend. Filters: search, status, reason, mode.",
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "search", "in": "query", "schema": {"type": "string"}},
            {"name": "status", "in": "query", "schema": {"type": "string"}},
            {"name": "reason", "in": "query", "schema": {"type": "string"}},
            {"name": "mode", "in": "query", "schema": {"type": "string"}},
            {"name": "limit", "in": "query", "schema": {"type": "integer"}},
            {"name": "offset", "in": "query", "schema": {"type": "integer"}},
        ],
        tags=["elitea_core/evaluation"],
    )
    @auth.decorators.check_api({"permissions": [MONITORING_READ], "recommended_roles": MONITORING_ROLES})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, **kwargs):
        try:
            return monitoring_view(
                project_id, search=request.args.get("search"), status=request.args.get("status") or None,
                reason=request.args.get("reason") or None, mode=request.args.get("mode") or None,
                limit=_int_arg("limit", 100), offset=_int_arg("offset", 0)), 200
        except Exception:  # pylint: disable=broad-except
            log.exception("Could not build the monitoring view of project %s", project_id)
            return {"error": "The monitoring view could not be loaded"}, 503


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        "<int:project_id>",
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
