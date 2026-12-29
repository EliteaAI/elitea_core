"""Apply accepted instruction edits to a version in place, atomically.

The in-place counterpart of ``version_instruction_fork``, for the review dialogs' "Update in place"
choice. The client never sends the whole version back: it sends the edits and the hash of the text
it reviewed, and the server applies them under a row lock, so an edit made meanwhile (to the
instructions or any other field of the version) is never overwritten. A stale hash, an anchor that
no longer matches, or a published or embedded version answers 409 and changes nothing.
"""

from flask import request
from pydantic import ValidationError

from tools import api_tools, auth, config as c, db, register_openapi

from ...models.all import ApplicationVersion
from ...models.pd.enhance_from_eval import InstructionsForkRequest
from ...models.pd.version import ApplicationVersionUpdateModel
from ...utils.application_utils import applications_update_version
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.folder_access import require_folder_access, APPLICATION_ENTITY_TYPES
from ...utils.mcp_versioning import (
    InstructionsPatchConflictError,
    apply_instructions_patch_batch,
    instructions_sha256,
)

LOCKED_STATUSES = ('published', 'embedded')


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Apply instruction edits to a version in place",
        description=(
            "Applies a batch of exact-replacement instruction edits to the given draft version, all or "
            "nothing, if its instructions still hash to expected_instructions_sha256. Only the "
            "instructions change. 409 when they changed since, an anchor does not match, or the "
            "version is published or embedded (fork it instead)."
        ),
        request_body=InstructionsForkRequest,
        tags=["elitea_core/applications"],
        mcp_tool=False,
        available_to_users=False,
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
    def post(self, project_id: int, application_id: int, version_id: int, **kwargs):
        try:
            data = InstructionsForkRequest.model_validate(request.get_json(silent=True) or {})
        except ValidationError as exc:
            return exc.errors(include_url=False, include_context=False, include_input=False), 400

        with db.with_project_schema_session(project_id) as session:
            # The lock holds the version from the hash check to the commit: a save in between waits,
            # then finds the new text and is the one refused if it was built on the old one
            version = session.query(ApplicationVersion).filter(
                ApplicationVersion.id == version_id,
                ApplicationVersion.application_id == application_id,
            ).with_for_update().one_or_none()
            if version is None:
                return {'error': 'Application version not found'}, 404
            if version.status in LOCKED_STATUSES:
                return {'error': f'Version {version.name} is {version.status}; save the edits as a new version'}, 409
            try:
                updated = apply_instructions_patch_batch(
                    version.instructions,
                    expected_sha256=data.expected_instructions_sha256,
                    patches=[patch.model_dump() for patch in data.patches],
                )
            except InstructionsPatchConflictError as exc:
                session.rollback()
                return {'error': str(exc)}, 409
            update = ApplicationVersionUpdateModel.model_validate({
                'id': version.id,
                'application_id': application_id,
                'project_id': project_id,
                'author_id': version.author_id,
                'name': version.name,
                'agent_type': version.agent_type,
                'instructions': updated,
            })
            result = applications_update_version(update, session, commit=False)
            if not result['updated']:
                session.rollback()
                return result['msg'], 400
            session.commit()
            response = result['data']
            response['instructions_sha256'] = instructions_sha256(updated)
            return response, 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<int:application_id>/<int:version_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
