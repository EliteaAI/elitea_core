from io import BytesIO
from pathlib import PurePosixPath

from flask import send_file

from tools import api_tools, config as c, auth, register_openapi

from ...utils.skill_files import read_version_file
from ...utils.skill_utils import SkillError
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.utils import add_public_project_id


FILE_PATH = '<string:mode>/<int:skill_id>/<int:version_id>/<path:path>'


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Download one file bundled with a published catalog skill version",
        description=(
            "Returns the raw bytes of the file at the given path under the skill root of a published version of "
            "a catalog skill. A version that is not published is not found. The ETag header carries the file's "
            "sha256. The response is sandboxed, so an uploaded page or image never runs as the platform."
        ),
        parameters=[
            {"name": "skill_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "version_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "path", "in": "path", "schema": {"type": "string"},
             "description": "File path under the skill root, such as references/guide.md"},
        ],
        path_suffix_override=FILE_PATH,
        tags=["elitea_core/skills"],
    )
    @add_public_project_id
    @auth.decorators.check_api({
        "permissions": ["models.applications.public_application.details"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, skill_id: int, version_id: int, path: str, **kwargs):
        try:
            entry, content = read_version_file(
                project_id=project_id, skill_id=skill_id, version_id=version_id, path=path, published_only=True,
            )
        except SkillError as exc:
            return {"error": str(exc)}, exc.http_status, {'Cache-Control': 'no-store'}
        response = send_file(
            BytesIO(content),
            mimetype=entry['content_type'],
            download_name=PurePosixPath(entry['path']).name,
            as_attachment=False,
        )
        response.headers['ETag'] = entry['sha256']
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Content-Security-Policy'] = 'sandbox'
        return response


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:skill_id>/<int:version_id>/<path:path>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
