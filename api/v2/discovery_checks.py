"""The Discoverability page of project settings (#6746): the description check of every entity discovery could
offer, limited to the kinds the caller may list and the folders the caller can open."""
from flask import request
from pylon.core.tools import log  # pylint: disable=E0611,E0401

from tools import api_tools, auth, config as c, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.discovery_check_views import build_discoverability_page


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="List description checks",
        description="The project's agents, pipelines, toolkits, MCP servers and skills with the result of their "
                    "description check, with counts per result.",
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "kind", "in": "query", "schema": {"type": "string", "enum": ["agent", "pipeline", "toolkit", "mcp", "skill"]}},
            {"name": "check", "in": "query", "schema": {"type": "string", "enum": ["ok", "pending", "needs_rework", "not_checked"]}},
            {"name": "search", "in": "query", "schema": {"type": "string"}},
            {"name": "sort_by", "in": "query", "schema": {"type": "string", "enum": ["check", "name", "kind", "checked_at"]}},
            {"name": "sort_order", "in": "query", "schema": {"type": "string", "enum": ["asc", "desc"]}},
            {"name": "limit", "in": "query", "schema": {"type": "integer"}},
            {"name": "offset", "in": "query", "schema": {"type": "integer"}},
        ],
        tags=["elitea_core/chat"],
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.applications.list"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, **kwargs):
        limit = min(max(request.args.get('limit', default=20, type=int), 1), 100)
        offset = max(request.args.get('offset', default=0, type=int), 0)
        try:
            return build_discoverability_page(
                project_id, auth.current_user()['id'], kind=request.args.get('kind'), check=request.args.get('check'),
                search=request.args.get('search'), sort_by=request.args.get('sort_by', 'check'),
                sort_order=request.args.get('sort_order', 'asc'), limit=limit, offset=offset,
            ), 200
        except Exception:  # pylint: disable=broad-except
            log.exception("Could not read the description checks of project %s", project_id)
            return {"error": "The description checks could not be read"}, 503


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
