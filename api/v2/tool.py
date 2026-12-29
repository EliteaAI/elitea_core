import json

from flask import request
from pydantic import ValidationError
from yaml import safe_load, YAMLError
from tools import api_tools, auth, config as c, db, register_openapi

from pylon.core.tools import log

from ...models.all import ApplicationVersion
from ...models.enums.events import ApplicationEvents
from ...models.elitea_tools import EliteATool, EntityToolMapping
from ...models.pd.tool import ToolDetails, ToolAPIUpdateModel, ToolUpdateRelationModel

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.discovery_switch import with_stored_discovery_switch
from ...models.enums.all import ToolEntityTypes
from ...models.enums.all import AgentTypes

from ...utils.pipeline_utils import from_str_to_yaml
from ...utils.application_tools import (
    delete_toolkit,
    toolkit_change_relation,
    ToolkitChangeRelationError,
    expand_toolkit_settings,
    ValidatorNotSupportedError,
    ConfigurationExpandError,
    wrap_provider_hub_secret_fields,
)
from ...utils.folder_access import (
    require_folder_access, entity_access_error, version_write_refusal, TOOLKIT_ENTITY_TYPES,
)
from ...utils.mcp_tool_list import keep_stored_available_tools
from ...utils.permissions import ProjectPermissionChecker


class PromptLibAPI(api_tools.APIModeHandler):
    @auth.decorators.check_api({
        "permissions": ["models.applications.tool.details"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(TOOLKIT_ENTITY_TYPES, 'tool_id')
    def get(self, project_id: int, tool_id: int, **kwargs):
        # Check for expand parameter to return expanded credentials
        expand = request.args.get('expand', '').lower() == 'true'

        if expand:
            # Resolved secrets need edit rights; tool.details alone is granted to viewers.
            denied, status_code = ProjectPermissionChecker(project_id).check_permissions(
                ["models.applications.tool.update"]
            )
            if status_code != 200:
                return denied, status_code
            # Read-only folder access must not resolve secrets either.
            error = entity_access_error(project_id, TOOLKIT_ENTITY_TYPES, tool_id, write=True)
            if error is not None:
                return error

        with db.with_project_schema_session(project_id) as session:
            result = session.query(EliteATool).filter(
                EliteATool.id == tool_id
            ).first()
            if not result:
                return {'error': f'No such tool with id {tool_id}'}, 400
            result = ToolDetails.from_orm(result)
            result.fix_name(project_id)
            result.set_online(project_id)
            result.set_agent_meta_and_fields(project_id)
            result.check_is_pinned(project_id)

            tool_data = result.model_dump(mode='json')

            # Every user is a public-project viewer, and viewers there hold tool.update
            if expand and (tool_data.get('meta') or {}).get('shared'):
                from ...utils.web_search import is_public_admin
                if not is_public_admin(project_id, auth.current_user()['id']):
                    return {'error': 'Expanding a shared toolkit requires project admin rights'}, 403

            # Expand credential configurations if requested
            if expand and tool_data.get('settings') and tool_data.get('type'):
                try:
                    user_id = auth.current_user()['id']
                    expanded_settings = expand_toolkit_settings(
                        tool_data['type'],
                        tool_data['settings'],
                        project_id=project_id,
                        user_id=user_id
                    )
                    tool_data['settings'] = expanded_settings
                    log.debug(f"Expanded toolkit settings for tool {tool_id}")
                except ValidatorNotSupportedError as e:
                    log.debug(f"Toolkit {tool_id} does not support settings expansion: {e}")
                except ConfigurationExpandError as e:
                    log.warning(f"Failed to expand credentials for tool {tool_id}: {e}")
                except Exception as e:
                    log.warning(f"Error expanding toolkit settings for tool {tool_id}: {e}")

            return tool_data, 200

    @register_openapi(
        name="Delete a toolkit",
        description="Permanently deletes one toolkit instance from the project. This is separate from unlinking it from an agent version, which keeps the toolkit. Cannot be undone.",
        tags=["elitea_core/toolkits"],
        mcp_tool=True,
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.tool.delete"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(TOOLKIT_ENTITY_TYPES, 'tool_id', write=True)
    def delete(self, project_id, tool_id):
        with db.with_project_schema_session(project_id) as session:
            if tool := session.query(EliteATool).get(tool_id):
                # MCP only (#8051): a model may delete an unused toolkit, never a shared or linked one.
                # The HTTP/UI delete keeps its behaviour. Imported here so a module that loads this handler alone
                # needs no stub for the guard.
                from ...utils.mcp_versioning import INTERNAL_MCP_ENVIRON_KEY  # pylint: disable=C0415
                if request.environ.get(INTERNAL_MCP_ENVIRON_KEY):
                    from ...utils.mcp_delete_guard import toolkit_delete_refusal  # pylint: disable=C0415
                    try:
                        refusal = toolkit_delete_refusal(session, tool)
                    except Exception:  # pylint: disable=W0703
                        log.exception("toolkit %s: delete eligibility could not be checked", tool_id)
                        refusal = "Could not verify that the toolkit is unused, so it was not deleted."
                    if refusal:
                        return {"ok": False, "error": refusal}, 409
                toolkit_data = delete_toolkit(session, project_id, tool)
                self.module.context.event_manager.fire_event(
                    ApplicationEvents.toolkit_deleted.value, toolkit_data
                )
                return '', 204
            return {"ok": False, "error": "Tool is not found"}, 400

    @register_openapi(
        name="Link Agent to Toolkit",
        description="Link an agent (application) to a toolkit.",
        request_body=ToolUpdateRelationModel,
        tags=["elitea_core/toolkits"],
        mcp_tool=True,
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.tool.patch"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(TOOLKIT_ENTITY_TYPES, 'tool_id', write=True)
    def patch(self, project_id: int, tool_id: int):
        relation_payload = request.get_json(silent=True)
        if relation_payload is None:
            relation_payload = request.get_json(force=True, silent=True)
        update_relation_data = dict(relation_payload or {})

        try:
            parent = ToolUpdateRelationModel.parse_obj(update_relation_data)
            if refused := version_write_refusal(project_id, parent.entity_version_id):
                return refused
            result = toolkit_change_relation(
                project_id=project_id,
                toolkit_id=tool_id,
                relation_data=update_relation_data
            )
        except ValidationError as e:
            return e.errors(
                include_url=False,
                include_context=False,
                include_input=False,
            ), 400
        except ToolkitChangeRelationError as e:
            return {'error': str(e)}, 400
        except Exception as e:
            log.exception(f"Error while changing toolkit relation: {str(e)}")
            return {'error': 'Can not change toolkit relation'}, 500

        # #7401: a newly linked toolkit may not run unattended; the triggers of that version check again
        from ...utils.schedule_prerun import recheck_version_triggers_later
        recheck_version_triggers_later(project_id, update_relation_data.get('entity_version_id'))
        return result, 201

    @register_openapi(
        name="Update Toolkit",
        description="Update an existing toolkit's configuration.",
        request_body=ToolAPIUpdateModel,
        mcp_description="""
        USE to modify an existing toolkit instance — update its name, settings, or configuration references.

        DO NOT USE when:
        - Linking/unlinking a toolkit to an agent version → use patch (Link Agent to Toolkit)
        - Creating a new toolkit → use post (Create Toolkit)

        REQUIRED path params: project_id, tool_id (numeric toolkit ID).
        Pass only the fields you want to change.""",
        tags=["elitea_core/toolkits"],
        mcp_tool=True,
        available_to_users=True,
    )
    @auth.decorators.check_api(
        {
            "permissions": ["models.applications.tool.update"],
            "recommended_roles": {
                c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
                c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
            },
        }
    )
    @api_tools.endpoint_metrics
    @require_folder_access(TOOLKIT_ENTITY_TYPES, 'tool_id', write=True)
    def put(self, project_id: int, tool_id: int):
        json_payload = request.get_json(silent=True)
        if json_payload is None:
            json_payload = request.get_json(force=True, silent=True)
        payload = dict(json_payload or {})
        payload['project_id'] = project_id
        payload['user_id'] = auth.current_user()['id']

        from ...utils.toolkit_meta import keep_stored_index_schedules, with_local_mcp
        from ...utils.toolkits_utils import update_keeps_local_mcp
        with db.with_project_schema_session(project_id) as session:
            stored = session.query(EliteATool.type, EliteATool.meta).filter(EliteATool.id == tool_id).first()
        payload['meta'] = with_local_mcp(
            payload.get('meta'), update_keeps_local_mcp(stored, payload, project_id, payload['user_id']))

        try:
            update_data = ToolAPIUpdateModel.model_validate(payload)
        except ValidationError as e:
            return e.errors(
                include_url=False,
                include_context=False,
                include_input=False,
            ), 400

        update_data.fix_name(project_id)

        from ...utils.web_search import shared_toolkit_error
        with db.with_project_schema_session(project_id) as session:
            # Read the old flag under a row lock in the same transaction as the update
            current = session.query(EliteATool.meta, EliteATool.settings).filter(
                EliteATool.id == tool_id).with_for_update().first()
            update_data.settings = keep_stored_available_tools(
                update_data.settings, current.settings if current else None)
            # index schedules are written by the schedule endpoints only (#7305): the stored ones stay as they are
            update_data.meta = keep_stored_index_schedules(update_data.meta, current.meta if current else None)
            update_data.meta = with_stored_discovery_switch(update_data.meta, current.meta if current else None)
            share_error = shared_toolkit_error(
                project_id, payload['user_id'], update_data.type, update_data.settings, update_data.meta,
                was_shared=bool(current and (current.meta or {}).get('shared')),
            )
            if share_error:
                return {'error': share_error}, 403

            from tools import serialize, store_secrets
            from ...utils.toolkits_utils import takes_mcp_flag
            wrap_provider_hub_secret_fields(update_data.type, update_data.settings, project_id)
            store_secrets(update_data.dict(), project_id)

            user_id = auth.current_user()['id']
            if not update_data.meta.get('mcp') and takes_mcp_flag(update_data.type, update_data.meta, update_data.settings, project_id, user_id):
                update_data.meta['mcp'] = True

            old_tool = session.query(EliteATool).filter(
                EliteATool.id == tool_id
            ).first()

            if not old_tool:
                return {'error': f'No such tool with id {tool_id}'}, 400

            old_tool_parsed = ToolDetails.from_orm(old_tool)
            old_tool_parsed.fix_name(project_id)

            tool_query = session.query(EliteATool).filter(
                EliteATool.id == tool_id,
            )
            tool_query.update(
                serialize(update_data)
            )
            new_tool = tool_query.first()
            if current and ((current.meta or {}).get('shared') or update_data.meta.get('shared')):
                from ...utils.web_search import invalidate_web_search_cache
                invalidate_web_search_cache()

            new_tool_parsed = ToolDetails.from_orm(new_tool)
            new_tool_parsed.fix_name(project_id)
            new_tool_parsed.set_online(project_id)
            new_tool_parsed.set_agent_meta_and_fields(project_id)

            toolkit_pipelines_query = session.query(ApplicationVersion).join(
                EntityToolMapping, ApplicationVersion.id == EntityToolMapping.entity_version_id
            ).filter(
                ApplicationVersion.agent_type == AgentTypes.pipeline.value,
                EntityToolMapping.tool_id == tool_id,
                EntityToolMapping.entity_type == ToolEntityTypes.agent.value
            )
            toolkit_renamed = old_tool_parsed.toolkit_name != new_tool_parsed.toolkit_name
            for pipeline in (toolkit_pipelines_query.all() if toolkit_renamed else []):
                if not pipeline.instructions:
                    continue

                # Plain parse: pipeline-level validation (e.g. reserved state vars) must not block toolkit save
                try:
                    instructions = safe_load(pipeline.instructions)
                except YAMLError:
                    instructions = None
                if not isinstance(instructions, dict):
                    log.warning(f"Skipping toolkit rename in unparseable pipeline version {pipeline.id}")
                    continue

                for node in instructions.get('nodes', []):
                    tool_names = node.get('tool_names', {})
                    if old_tool_parsed.toolkit_name in tool_names:
                        tool_names[new_tool_parsed.toolkit_name] = tool_names.pop(old_tool_parsed.toolkit_name)
                new_instructions = from_str_to_yaml(instructions)
                session.query(ApplicationVersion).filter(
                    ApplicationVersion.id == pipeline.id,
                ).update(
                    {
                        'instructions': new_instructions,
                    }
                )
            session.commit()
            # #7401: a changed credential or endpoint may no longer run unattended
            from ...utils.schedule_prerun import recheck_toolkit_triggers_later
            recheck_toolkit_triggers_later(project_id, tool_id)
            toolkit_data = new_tool_parsed.dict()
            toolkit_data['project_id'] = project_id
            self.module.context.event_manager.fire_event(
                ApplicationEvents.toolkit_updated.value,
                {
                    "id": tool_id,
                    "owner_id": project_id,
                    "data": toolkit_data
                }
            )
            return new_tool_parsed.model_dump(mode='json'), 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>',
        '<int:project_id>/<int:tool_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
