from flask import request
from pydantic import BaseModel, Field, ValidationError

from tools import api_tools, config as c, db, auth, register_openapi

from ...models.all import Tag, ApplicationVersion
from ...models.enums.all import PublishStatus
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.folder_access import require_folder_access, APPLICATION_ENTITY_TYPES
from ...utils.category_utils import get_active_categories
from ...utils.tag_edit import plan, TagEditError


class TagEditModel(BaseModel):
    add: list[str] = Field(default_factory=list, description="Tag names to add. Each must already exist in the project.")
    remove: list[str] = Field(default_factory=list, description="Tag names to remove. A name not on the version is ignored.")


def apply_tag_edit(session, version, body: dict, reserved=()):
    """Change only the tags of `version`. Returns (payload, status). Only tags that already exist in the project are
    used (a model does not create tenant-wide tags); `reserved` names (categories) are refused."""
    try:
        edit = TagEditModel.model_validate(body or {})
        names, added, removed = plan([t.name for t in version.tags], edit.add, edit.remove, reserved)
    except ValidationError as e:
        return e.errors(include_url=False, include_context=False, include_input=False), 400
    except TagEditError as e:
        return {'error': str(e)}, 400
    if version.status in (PublishStatus.published, PublishStatus.embedded):
        return {'error': f'Version {version.id} is {version.status} and its tags can not be changed. Unpublish it first.'}, 400

    if added or removed:
        existing = {t.name: t for t in session.query(Tag).filter(Tag.name.in_(names)).all()}
        unknown = [n for n in added if n not in existing]
        if unknown:
            return {'error': f"Unknown tag(s): {', '.join(unknown)}. Only tags that already exist can be added; "
                             "list them with the tags tool."}, 400
        version.tags[:] = [existing[n] for n in names]
        session.commit()
    return {
        'version_id': version.id,
        'tags': [{'id': t.id, 'name': t.name} for t in version.tags],
        'added': added,
        'removed': removed,
    }, 200


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Add or remove tags on an agent or pipeline version",
        description=(
            "Changes only the tags of one version; no other field is touched. Body: {add: [names], remove: [names]}. "
            "Only tags that already exist in the project can be added (see the tags list); category names are refused. "
            "Adding a tag already on the version, or removing one that is not on it, changes nothing. The same name in "
            "both lists is refused. A published or embedded version is refused. Returns the version's tags after the change."
        ),
        request_body=TagEditModel,
        tags=["elitea_core/applications"],
        mcp_tool=True,
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.version.update"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(APPLICATION_ENTITY_TYPES, 'application_id', write=True)
    def patch(self, project_id: int, application_id: int, version_id: int, **kwargs):
        with db.with_project_schema_session(project_id) as session:
            version = session.query(ApplicationVersion).filter(
                ApplicationVersion.id == version_id,
                ApplicationVersion.application_id == application_id,
            ).first()
            if not version:
                return {'error': f'Version {version_id} not found or does not belong to application {application_id}'}, 404
            return apply_tag_edit(session, version, request.get_json(silent=True), get_active_categories())


class API(api_tools.APIBase):
    url_params = api_tools.with_modes(["<int:project_id>/<int:application_id>/<int:version_id>"])
    mode_handlers = {PROMPT_LIB_MODE: PromptLibAPI}
