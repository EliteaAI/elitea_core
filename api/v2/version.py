from queue import Empty

import json
import copy
from flask import request
from pydantic import ValidationError

from pylon.core.tools import log
from sqlalchemy.orm import selectinload

from tools import api_tools, auth, config as c, db, VaultClient, register_openapi

from ...models.all import Application, ApplicationVersion
from ...models.pd.version import (
    ApplicationVersionDetailModel,
    ApplicationVersionMcpSettings,
    ApplicationVersionMcpUpdateModel,
    ApplicationVersionUpdateModel
)
from ...utils.application_utils import (
    applications_update_version,
    VersionNotUpdatableError
)
from ...utils.create_utils import clone_persisted_application_version
from ...utils.conversation_starters_utils import ConversationStartersLimitError, limit_error_response
from ...utils.mcp_versioning import (
    INTERNAL_MCP_ENVIRON_KEY,
    InstructionsPatchConflictError,
    build_mcp_backup_version_name,
    instructions_sha256,
    merge_mcp_meta,
    sanitize_mcp_settings_update,
)
from ...utils.subagent_prefetch import expand_version_for_runtime
from ....configurations.utils import expand_configuration
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.folder_access import require_folder_access, APPLICATION_ENTITY_TYPES


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Retrieve the complete configuration of a specific agent or pipeline version by numeric version ID — includes resolved tool metadata, LLM settings, and pipeline YAML graph",
        description="Returns the full configuration of a specific agent or pipeline version, including toolkits, tools, tool mappings, and variables.",
        mcp_description="""
        USE when you have a numeric version_id and need full tool, configuration, or instruction details.
        DO NOT USE when:
        - You only know the version name → use get_elitea_core_application with version_name
        - You need application metadata (name, description) → use get_elitea_core_application
        - You need a list of all versions → use get_elitea_core_versions

        Reading the response by type:
        Agent: response.instructions = system prompt text; response.llm_settings = model config.
        Pipeline: response.instructions = YAML string → parse to understand graph nodes and edges.

        Examples:
        1. Read agent system prompt: GET .../version/prompt_lib/42/7/101
        → response.instructions = 'You are a code review expert...'

        2. Inspect pipeline graph: GET .../15/202
        → response.agent_type = 'pipeline' → parse response.instructions as YAML.

        3. Check available tools: response.tools[].settings.selected_tools = restricted tool list for this version.""",
        tags=["elitea_core/applications"],
        mcp_tool=True,
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.version.details"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(APPLICATION_ENTITY_TYPES, 'application_id')
    def get(self, project_id: int, application_id: int, version_id: int, **kwargs):
        with db.with_project_schema_session(project_id) as session:
            application_version = session.query(ApplicationVersion).filter(
                ApplicationVersion.id == version_id,
                ApplicationVersion.application_id == application_id
            ).options(
                selectinload(ApplicationVersion.tools),
                selectinload(ApplicationVersion.tool_mappings),
                selectinload(ApplicationVersion.variables),
                selectinload(ApplicationVersion.tags)
            ).first()
            if not application_version:
                return {'error': f'Application[{application_id}] version[{version_id}] not found'}, 400
            version_details = ApplicationVersionDetailModel.from_orm(application_version)
            for tool in version_details.tools:
                tool.set_agent_type(project_id)
                tool.fix_name(project_id)
                tool.set_agent_meta_and_fields(project_id)
                tool.set_online(project_id)

            result = version_details.model_dump(mode='json')
            result['instructions_sha256'] = instructions_sha256(
                application_version.instructions
            )

            log.debug(f"{result=}")
            return result, 200

    # Returns unsecreted credentials, so it needs the right to read project secrets
    @auth.decorators.check_api({
        "permissions": ["configuration.secrets.secret.unsecret"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "viewer": False, "editor": True},
            c.DEFAULT_MODE: {"admin": True, "viewer": False, "editor": True},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(APPLICATION_ENTITY_TYPES, 'application_id', write=True)
    def patch(self, project_id: int, application_id: int, version_id: int, **kwargs):
        user_id = auth.current_user().get('id')
        # Platform predicts send expanded details up front (#7064); anything here is an outside caller
        log.info(
            "[version_patch] expanded version fetch: project=%s application=%s version=%s user=%s",
            project_id, application_id, version_id, user_id,
        )

        # Shared with the predict-time sub-agent prefetch so both paths return identical details
        version_details = expand_version_for_runtime(
            project_id=project_id,
            application_id=application_id,
            version_id=version_id,
            user_id=user_id,
        )
        if 'error' in version_details:
            return {'error': version_details['error']}, 404

        from ...utils import internal_obo  # pylint: disable=C0415
        claims = internal_obo.current_claims()
        if claims is not None:
            # a governed run's own fetch (#7229, C9-SEC-30): sealed as a dispatch of this version under the run would be
            from ...utils.admission import seal_fetched_version  # pylint: disable=C0415
            from ...utils.exceptions import AdmissionDenied  # pylint: disable=C0415
            try:
                seal_fetched_version(self.module, claims, project_id, application_id, version_id, version_details)
            except AdmissionDenied as denied:
                return {'code': denied.reason_code, 'message': denied.message}, 403

        return version_details, 200

    @register_openapi(
        name="Update non-instruction settings of an existing draft agent or pipeline version — internal MCP prompt and YAML edits use the safe patch tool",
        description="Updates the configuration of an existing agent or pipeline version. Only versions that are not published state can be updated.",
        request_body=ApplicationVersionUpdateModel,
        mcp_request_body=ApplicationVersionMcpUpdateModel,
        mcp_description="""
        USE to modify non-instruction fields of an existing draft agent or pipeline version.
        DO NOT USE when:
        - Renaming application or changing description → use put_elitea_core_application
        - Changing agent instructions or pipeline YAML → use the safe instructions patch tool
        - Version is published or embedded → will fail; create a new version and change that one
        - Creating a new version → use post_elitea_core_versions

        REQUIRED path params: project_id, application_id, version_id (the numeric version ID).
        Only pass fields you want to change — unset fields are NOT overwritten. Identity,
        author, and the current version name are resolved by the server.

        IMPORTANT: This tool cannot change `instructions`. For an instruction change only,
        first read the version, then use the safe instructions patch tool with the returned
        instructions_sha256.
        This tool automatically creates a backup version before other internal-MCP edits.

        Step limit of a run: { 'step_limit': 50 }. Built-in tools: { 'internal_tools': ['planner', 'pyodide'] }.

        Agent settings example:
        { 'llm_settings': { 'model_name': 'gpt-5-mini', 'temperature': 0.1 } }

        Pipeline metadata example:
        { 'welcome_message': 'Pipeline ready.' }
        → Omit instructions and pipeline_settings to preserve the graph and trigger.

        Error: HTTP 400 'Version is published' → create a new version and change that one.""",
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
    def put(self, project_id: int, application_id: int, version_id: int = None, **kwargs):
        version_data = dict(request.json)
        internal_mcp_request = bool(request.environ.get(INTERNAL_MCP_ENVIRON_KEY))
        version_data['author_id'] = auth.current_user().get("id")
        version_data['application_id'] = application_id
        version_data['id'] = version_id
        version_data['project_id'] = project_id
        try:
            with db.with_project_schema_session(project_id) as session:
                backup_version = None
                if internal_mcp_request:
                    source_version = session.query(ApplicationVersion).filter(
                        ApplicationVersion.id == version_id,
                        ApplicationVersion.application_id == application_id,
                    ).one_or_none()
                    application = session.query(Application).filter(
                        Application.id == application_id,
                    ).one_or_none()
                    if not source_version or not application:
                        return {'error': 'Application version not found'}, 404
                    # The schema no longer exposes instructions, but cached and older MCP
                    # clients can keep sending its former empty-string default after deploy.
                    version_data = sanitize_mcp_settings_update(
                        version_data, source_version.instructions
                    )
                    version_data.setdefault('name', source_version.name)
                    version_data = merge_mcp_meta(
                        version_data,
                        ApplicationVersionMcpSettings.model_validate(version_data).model_dump(),
                        source_version.meta,
                    )

                version_data = ApplicationVersionUpdateModel.model_validate(version_data)
                if internal_mcp_request:
                    backup_version = clone_persisted_application_version(
                        source_version=source_version,
                        application=application,
                        new_version_name=build_mcp_backup_version_name(version_id),
                        author_id=version_data.author_id,
                        session=session,
                    )

                res = applications_update_version(version_data, session, commit=False)
                if not res['updated']:
                    session.rollback()
                    return res['msg'], 400
                session.commit()
                # #7401: triggers on this version re-check their connections; a webhook that broke switches off
                from ...utils.schedule_prerun import recheck_version_triggers_later
                recheck_version_triggers_later(project_id, version_id)
                if backup_version is not None:
                    res['data']['mcp_backup_version'] = {
                        'id': backup_version.id,
                        'name': backup_version.name,
                    }
        except VersionNotUpdatableError as e:
            return {'error': str(e)}, 400
        except InstructionsPatchConflictError as e:
            return {'error': str(e)}, 409
        except ConversationStartersLimitError as e:
            return limit_error_response(e), 400
        except ValidationError as e:
            return e.errors(
                include_url=False,
                include_context=False,
                include_input=False,
            ), 400

        return res['data'], 201

    @register_openapi(
        mcp_tool=True,
        name="Delete a specific agent or pipeline version by numeric version ID — optionally reassign dependents to a replacement version",
        description="Deletes a specific agent or pipeline version. If the version is referenced by other entities, provide a replacement_version_id to reassign dependents before deletion.",
        mcp_description="""
        USE to permanently delete a draft or unpublished agent or pipeline version.
        DO NOT USE when:
        - You want to unpublish a version → not possible through MCP, it is done in the UI
        - The version is currently published or embedded and referenced — provide replacement_version_id to safely reassign dependents

        REQUIRED path params: project_id, application_id, version_id (the numeric version ID).
        OPTIONAL query param: replacement_version_id — numeric ID of the version to reassign dependents to before deleting.

        Example: DELETE .../prompt_lib/42/7/101?replacement_version_id=99
        → Reassigns all references from version 101 to version 99, then deletes version 101.

        Error: HTTP 400 with 'error' field — e.g. version not found or deletion not allowed.""",
        tags=["elitea_core/applications"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.version.delete"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(APPLICATION_ENTITY_TYPES, 'application_id', write=True)
    def delete(self, project_id: int, application_id: int, version_id: int = None):
        # Get optional replacement_version_id from query params
        replacement_version_id = request.args.get('replacement_version_id')
        if replacement_version_id:
            try:
                replacement_version_id = int(replacement_version_id)
            except (ValueError, TypeError):
                return {"ok": False, "error": "Invalid replacement_version_id"}, 400

        if request.environ.get(INTERNAL_MCP_ENVIRON_KEY):
            from ...utils.mcp_delete_guard import version_delete_refusal  # pylint: disable=C0415
            if reason := version_delete_refusal(project_id, version_id, bool(replacement_version_id)):
                return {"ok": False, "error": reason}, 409
        result = self.module.delete_application_version(
            project_id, version_id, replacement_version_id=replacement_version_id
        )
        if 'error' in result:
            return {"ok": False, "error": result['error']}, 400
        return result, 200

class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<int:application_id>',
        '<int:project_id>/<int:application_id>/<int:version_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
