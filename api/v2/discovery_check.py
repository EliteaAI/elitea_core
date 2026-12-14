"""The description check of capability discovery (#6746): the state of one entity, for its editor.

A small read of its own, so the editor never has to load the entity again to learn the result of a check.
"""
from pylon.core.tools import log  # pylint: disable=E0611,E0401

from tools import api_tools, auth, config as c, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.discovery_check_views import DETAILS_PERMISSIONS, FOLDER_TYPES, read_entity_check
from ...utils.folder_access import entity_access_error
from ...utils.subagent_prefetch import has_project_permission


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Get the description check of an entity",
        description="Whether automatic discovery uses the agent, pipeline, toolkit or skill, as its description "
                    "check says: ok, pending or needs_rework; null when the check does not apply.",
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "entity_type", "in": "path", "schema": {"type": "string", "enum": list(FOLDER_TYPES)}},
            {"name": "entity_id", "in": "path", "schema": {"type": "integer"}},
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
    def get(self, project_id: int, entity_type: str, entity_id: int, **kwargs):
        if entity_type not in FOLDER_TYPES:
            return {'error': 'Not found'}, 404
        user_id = auth.current_user()['id']
        if not has_project_permission(project_id, user_id, DETAILS_PERMISSIONS[entity_type]):
            return {'error': 'Access denied'}, 403
        denied = entity_access_error(project_id, FOLDER_TYPES[entity_type], entity_id)
        if denied is not None:
            return denied
        try:
            return read_entity_check(project_id, entity_type, entity_id, user_id), 200
        except Exception:  # pylint: disable=broad-except
            log.exception("Could not read the description check of %s %s in project %s", entity_type, entity_id, project_id)
            return {'state': None}, 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<string:entity_type>/<int:entity_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
