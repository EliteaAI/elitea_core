"""The automatic-discovery switch of one version of an agent or pipeline (#8019), set by whoever can edit it."""
from flask import request
from pydantic import ValidationError

from tools import api_tools, auth, config as c, db, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.discovery_switch_store import (
    DiscoverySwitch, record_switch, switch_version, SwitchFrozen, SwitchTargetMissing, version_switch_state,
)
from ...utils.folder_access import APPLICATION_ENTITY_TYPES, require_folder_access


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Get the automatic-discovery switch of an agent or pipeline version",
        description="discovery_off says whether it is held back from automatic discovery; frozen, that it is "
                    "published and its switch can not be changed.",
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "application_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "version_id", "in": "path", "schema": {"type": "integer"}},
        ],
        tags=["elitea_core/applications"],
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.version.details"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        },
    })
    @api_tools.endpoint_metrics
    @require_folder_access(APPLICATION_ENTITY_TYPES, 'application_id')
    def get(self, project_id: int, application_id: int, version_id: int, **kwargs):
        try:
            with db.with_project_schema_session(project_id) as session:
                return version_switch_state(session, application_id, version_id), 200
        except SwitchTargetMissing as e:
            return {'error': str(e)}, 404

    @register_openapi(
        name="Set the automatic-discovery switch of an agent or pipeline version",
        description="off true keeps chats from finding and running the agent on their own while this version is its "
                    "default; false releases it. A published version can not be changed.",
        request_body=DiscoverySwitch,
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "application_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "version_id", "in": "path", "schema": {"type": "integer"}},
        ],
        tags=["elitea_core/applications"],
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.version.update"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        },
    })
    @api_tools.endpoint_metrics
    @require_folder_access(APPLICATION_ENTITY_TYPES, 'application_id', write=True)
    def put(self, project_id: int, application_id: int, version_id: int, **kwargs):
        try:
            switch = DiscoverySwitch.model_validate(request.get_json(silent=True) or {})
        except ValidationError as e:
            return e.errors(include_url=False, include_context=False, include_input=False), 400
        try:
            with db.with_project_schema_session(project_id) as session:
                was_off = switch_version(session, application_id, version_id, switch.off)
                session.commit()
        except SwitchTargetMissing as e:
            return {'error': str(e)}, 404
        except SwitchFrozen as e:
            return {'error': str(e)}, 400
        record_switch(project_id, auth.current_user().get('id'), 'version', version_id, was_off, switch.off)
        return {'discovery_off': switch.off}, 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<int:application_id>/<int:version_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
