from typing import Optional
from uuid import uuid4
from pathlib import Path

from flask import request
from pydantic import ValidationError

from tools import config as c, api_tools, auth, db, register_openapi
from .skill import resolve_version_id
from ...models.skill import SkillVersion
from ...models.pd.icon_meta import UpdateIcon

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.folder_access import entity_access_error, icon_delete_refusal


# routes/skill_icon
FLASK_ROUTE_URL: str = 'elitea_core.skill_icon'
MAX_FILE_SIZE_KB: int = 512
MAX_ICON_DIMENSION: int = 64

ICONS_PATH = '<string:mode>/<int:project_id>'
ICON_VERSION_PATH = '<string:mode>/<int:project_id>/<int:skill_version_id>'
ICON_NAME_PATH = '<string:mode>/<int:project_id>/<string:icon_name>'


def _write_refusal(project_id: int, skill_version_id: int):
    """The folder refusal for the skill of the version, or None; a missing version is left to the handler."""
    with db.get_session(project_id) as session:
        skill_id = session.query(SkillVersion.skill_id).filter(SkillVersion.id == skill_version_id).scalar()
    return entity_access_error(project_id, 'skill', skill_id, write=True) if skill_id else None


def _safe_int(value, default: int) -> int:
    """Parse a client-supplied query/form value, falling back to default on
    missing or non-numeric input (rather than 500ing on int() ValueError)."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="List uploaded skill icons",
        description=(
            "Lists icons uploaded for skills in the project, paginated via "
            "'skip'/'limit' query params. Each row carries the icon file name "
            "and its public URL."
        ),
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "skip", "in": "query", "required": False, "schema": {"type": "integer", "default": 0}},
            {"name": "limit", "in": "query", "required": False, "schema": {"type": "integer", "default": 200}},
        ],
        path_suffix_override=ICONS_PATH,
        tags=["elitea_core/skills"],
        mcp_tool=False,
        available_to_users=False,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.skills.upload_icon.get"],
        "recommended_roles": {
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, **kwargs):
        skip = _safe_int(request.args.get('skip'), 0)
        limit = _safe_int(request.args.get('limit'), 200)
        folder_path: Path = self.module.skill_icon_path.joinpath(str(project_id))
        folder_path.mkdir(parents=True, exist_ok=True)
        results = self.module.context.rpc_manager.call.social_get_icons_list(
            project_id, FLASK_ROUTE_URL, folder_path, skip, limit
        )
        return results, 200

    @register_openapi(
        name="Upload a skill icon",
        description=(
            "Uploads an image (multipart 'file', max 512 KB) as a skill icon; the "
            "image is resized to at most 64x64 and stored as PNG. When the "
            "skill_version_id query parameter is supplied, the icon is immediately "
            "bound to that skill version (stored in its meta.icon_meta)."
        ),
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "skill_version_id", "in": "query", "required": False, "schema": {"type": "integer"}, "description": "Optional numeric skill version id to bind the uploaded icon to."},
        ],
        path_suffix_override=ICONS_PATH,
        tags=["elitea_core/skills"],
        mcp_tool=False,
        available_to_users=False,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.skills.upload_icon.post"],
        "recommended_roles": {
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    def post(self, project_id: int, skill_version_id: Optional[int] = None, **kwargs):
        skill_version_id, error = resolve_version_id(skill_version_id, 'skill_version_id')
        if error:
            return error
        if skill_version_id and (refused := _write_refusal(project_id, skill_version_id)):
            return refused

        if 'file' not in request.files:
            return {'error': 'No file in request.files'}, 400

        file = request.files['file']

        # kB
        max_file_size = MAX_FILE_SIZE_KB * 1024

        # move the cursor to the end of the file
        file.seek(0, 2)
        file_size = file.tell()
        file.seek(0)

        if file_size > max_file_size:
            return {'error': f'File size exceeds {MAX_FILE_SIZE_KB} KB'}, 400

        # Clamp client-supplied dimensions: 0/negative values would bypass the
        # min-dimension guard in social_save_image, oversized values inflate the
        # thumbnail box.
        final_width = min(max(_safe_int(request.form.get('width'), MAX_ICON_DIMENSION), 1), MAX_ICON_DIMENSION)
        final_height = min(max(_safe_int(request.form.get('height'), MAX_ICON_DIMENSION), 1), MAX_ICON_DIMENSION)
        folder_path: Path = self.module.skill_icon_path.joinpath(str(project_id))
        folder_path.mkdir(parents=True, exist_ok=True)
        file_path: Path = folder_path.joinpath(f'{uuid4()}.png')

        result = self.module.context.rpc_manager.call.social_save_image(
            file, file_path, FLASK_ROUTE_URL, final_width, final_height, project_id
        )
        if result['ok']:
            if skill_version_id:
                self.module.context.rpc_manager.call.social_update_icon_with_entity(
                    project_id, skill_version_id,
                    self.module.skill_icon_path, result['data'], SkillVersion
                )
            return result['data'], 200
        else:
            return result['error'], 400

    @register_openapi(
        name="Set a skill version's icon",
        description=(
            "Binds an already-uploaded icon (by name/url meta payload) to the "
            "given skill version, storing it in the version's meta.icon_meta. "
            "Sending empty name/url resets the version to the default icon."
        ),
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "skill_version_id", "in": "path", "schema": {"type": "integer"}},
        ],
        path_suffix_override=ICON_VERSION_PATH,
        response_model=UpdateIcon,
        tags=["elitea_core/skills"],
        mcp_tool=False,
        available_to_users=False,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.skills.upload_icon.update"],
        "recommended_roles": {
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    def put(self, project_id, skill_version_id, **kwargs):
        if refused := _write_refusal(project_id, skill_version_id):
            return refused
        raw = dict(request.json)
        try:
            update_input = UpdateIcon.parse_obj(raw)
        except ValidationError as e:
            return {'error': f'Validation error on item: {e}'}, 400

        with db.get_session(project_id) as session:
            version = session.query(SkillVersion).filter(
                SkillVersion.id == skill_version_id
            ).first()
            if not version:
                return {'ok': False, 'msg': f'There is no such version id {skill_version_id}'}, 404

            icon_meta = update_input.as_entity_meta()
            if version.meta:
                version.meta['icon_meta'] = icon_meta
            else:
                version.meta = {'icon_meta': icon_meta}
            session.commit()

        return {'updated': True}, 200

    @register_openapi(
        name="Delete an uploaded skill icon",
        description=(
            "Deletes an uploaded skill icon file and unlinks it from every skill "
            "version that uses it (those versions revert to the default icon)."
        ),
        parameters=[
            {"name": "project_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "icon_name", "in": "path", "schema": {"type": "string"}},
        ],
        path_suffix_override=ICON_NAME_PATH,
        tags=["elitea_core/skills"],
        mcp_tool=False,
        available_to_users=False,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.skills.upload_icon.delete"],
        "recommended_roles": {
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    def delete(self, project_id, icon_name, **kwargs):
        if refused := icon_delete_refusal(project_id, 'skill', SkillVersion, SkillVersion.skill_id, icon_name):
            return refused
        folder_path: Path = self.module.skill_icon_path.joinpath(str(project_id))
        folder_path.mkdir(parents=True, exist_ok=True)

        return self.module.context.rpc_manager.call.social_delete_icon_from_entity(
            project_id, icon_name, folder_path, SkillVersion
        ), 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '',
        ICONS_PATH,
        ICON_VERSION_PATH,
        ICON_NAME_PATH,
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
