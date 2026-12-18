"""The automatic-discovery switch of one toolkit (#8019), set by whoever can edit the toolkit."""
from flask import request
from pydantic import ValidationError

from tools import api_tools, auth, config as c, db, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.discovery_switch_store import (
    DiscoverySwitch, record_switch, switch_toolkit, SwitchTargetMissing, toolkit_switch_state,
)
from ...utils.folder_access import TOOLKIT_ENTITY_TYPES, require_folder_access


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Get the automatic-discovery switch of a toolkit",
        description="discovery_off says whether it is held back from automatic discovery; frozen, that it is "
                    "published and its switch can not be changed.",
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "tool_id", "in": "path", "schema": {"type": "integer"}},
        ],
        tags=["elitea_core/toolkits"],
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.tool.details"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        },
    })
    @api_tools.endpoint_metrics
    @require_folder_access(TOOLKIT_ENTITY_TYPES, 'tool_id')
    def get(self, project_id: int, tool_id: int, **kwargs):
        try:
            with db.with_project_schema_session(project_id) as session:
                return toolkit_switch_state(session, tool_id), 200
        except SwitchTargetMissing as e:
            return {'error': str(e)}, 404

    @register_openapi(
        name="Set the automatic-discovery switch of a toolkit",
        description="off true keeps chats from finding and loading the toolkit on their own; false releases it. "
                    "Attaching the toolkit to a chat or an agent is not affected.",
        request_body=DiscoverySwitch,
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "tool_id", "in": "path", "schema": {"type": "integer"}},
        ],
        tags=["elitea_core/toolkits"],
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.tool.update"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        },
    })
    @api_tools.endpoint_metrics
    @require_folder_access(TOOLKIT_ENTITY_TYPES, 'tool_id', write=True)
    def put(self, project_id: int, tool_id: int, **kwargs):
        try:
            switch = DiscoverySwitch.model_validate(request.get_json(silent=True) or {})
        except ValidationError as e:
            return e.errors(include_url=False, include_context=False, include_input=False), 400
        try:
            with db.with_project_schema_session(project_id) as session:
                was_off = switch_toolkit(session, tool_id, switch.off)
                session.commit()
        except SwitchTargetMissing as e:
            return {'error': str(e)}, 404
        record_switch(project_id, auth.current_user().get('id'), 'toolkit', tool_id, was_off, switch.off)
        return {'discovery_off': switch.off}, 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<int:tool_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
