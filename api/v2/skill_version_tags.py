from flask import request

from tools import api_tools, config as c, db, auth, register_openapi

from ...models.skill import SkillVersion
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.folder_access import require_folder_access
from ...utils.skill_category_utils import get_active_skill_categories
from .version_tags import TagEditModel, apply_tag_edit


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Add or remove tags on a skill version",
        description=(
            "Changes only the tags of one skill version; no other field is touched. Body: {add: [names], remove: [names]}. "
            "Only tags that already exist in the project can be added (see the tags list); category names are refused. "
            "Adding a tag already on the version, or removing one that is not on it, changes nothing. The same name in "
            "both lists is refused. A published or embedded version is refused. Returns the version's tags after the change."
        ),
        request_body=TagEditModel,
        tags=["elitea_core/skills"],
        mcp_tool=True,
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.skills.update"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access('skill', 'skill_id', write=True)
    def patch(self, project_id: int, skill_id: int, version_id: int, **kwargs):
        with db.with_project_schema_session(project_id) as session:
            version = session.query(SkillVersion).filter(
                SkillVersion.id == version_id,
                SkillVersion.skill_id == skill_id,
            ).first()
            if not version:
                return {'error': f'Version {version_id} not found or does not belong to skill {skill_id}'}, 404
            return apply_tag_edit(session, version, request.get_json(silent=True), get_active_skill_categories())


class API(api_tools.APIBase):
    url_params = api_tools.with_modes(["<int:project_id>/<int:skill_id>/<int:version_id>"])
    mode_handlers = {PROMPT_LIB_MODE: PromptLibAPI}
