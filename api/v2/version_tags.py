from flask import request
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy.exc import IntegrityError

from tools import api_tools, config as c, db, auth, register_openapi

from ...models.all import Tag, ApplicationVersion
from ...models.enums.all import PublishStatus
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.folder_access import require_folder_access, APPLICATION_ENTITY_TYPES
from ...utils.tag_edit import plan, TagEditError


class TagEditModel(BaseModel):
    add: list[str] = Field(default_factory=list, description="Tag names to add. A name that does not exist yet is created.")
    remove: list[str] = Field(default_factory=list, description="Tag names to remove. A name not on the version is ignored.")


def apply_tag_edit(session, version, body: dict):
    """Change only the tags of `version`. Returns (payload, status)."""
    try:
        edit = TagEditModel.model_validate(body or {})
        names, added, removed = plan([t.name for t in version.tags], edit.add, edit.remove)
    except ValidationError as e:
        return e.errors(include_url=False, include_context=False, include_input=False), 400
    except TagEditError as e:
        return {'error': str(e)}, 400
    if version.status in (PublishStatus.published, PublishStatus.embedded):
        return {'error': f'Version {version.id} is {version.status} and its tags can not be changed. Unpublish it first.'}, 400

    if added or removed:
        existing = {t.name: t for t in session.query(Tag).filter(Tag.name.in_(names)).all()}
        for name in added:
            if name not in existing:
                tag = Tag(name=name)
                session.add(tag)
                existing[name] = tag
        try:
            session.flush()
        except IntegrityError:
            # shortcut: two callers creating the same new tag at once; the loser gets a 409 and retries by hand
            session.rollback()
            return {'error': 'Another request created the same tag at the same time. Try again.'}, 409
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
            "A name that does not exist in the project is created. Adding a tag already on the version, or removing one "
            "that is not on it, changes nothing. The same name in both lists is refused. A published or embedded "
            "version is refused. Returns the version's tags after the change."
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
            return apply_tag_edit(session, version, request.get_json(silent=True))


class API(api_tools.APIBase):
    url_params = api_tools.with_modes(["<int:project_id>/<int:application_id>/<int:version_id>"])
    mode_handlers = {PROMPT_LIB_MODE: PromptLibAPI}
