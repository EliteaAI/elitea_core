from tools import api_tools, config as c, auth, register_openapi

from ...utils.skill_files import list_version_files
from ...utils.skill_utils import SkillError
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.utils import add_public_project_id


VERSION_PATH = '<string:mode>/<int:skill_id>/<int:version_id>'


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="List the files bundled with a published catalog skill version",
        description=(
            "Returns the manifest of the files stored with a published version of a catalog skill: path under "
            "the skill root, size in bytes, sha256, content type and whether the file is text. A version that is "
            "not published is not found. Read one file with the public_skill_file endpoint."
        ),
        parameters=[
            {"name": "skill_id", "in": "path", "schema": {"type": "integer"}},
            {"name": "version_id", "in": "path", "schema": {"type": "integer"}},
        ],
        path_suffix_override=VERSION_PATH,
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
    def get(self, project_id: int, skill_id: int, version_id: int, **kwargs):
        try:
            files = list_version_files(
                project_id=project_id, skill_id=skill_id, version_id=version_id, published_only=True,
            )
        except SkillError as exc:
            return {"error": str(exc)}, exc.http_status
        return {"files": files}, 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:skill_id>/<int:version_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
