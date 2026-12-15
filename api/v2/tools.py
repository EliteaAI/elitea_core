from queue import Empty

from flask import request
from pydantic import ValidationError

from tools import api_tools, config as c, db, auth, serialize, store_secrets, register_openapi, rpc_tools
from pylon.core.tools import log

from ...models.all import EliteATool
from ...models.enums.events import ApplicationEvents
from ...models.pd.tool import ToolDetails, ToolCreateModel
from ...utils.toolkits_utils import get_mcp_schemas, takes_mcp_flag
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.application_tools import toolkits_listing, wrap_provider_hub_secret_fields
from ...utils.toolkit_meta import drop_index_schedules, is_local_mcp, with_local_mcp
from ...utils.toolkit_security import is_toolkit_blocked


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="List Toolkits",
        description="Get project toolkits with tools, supporting filtering and pagination.",
        tags=["elitea_core/toolkits"],
        mcp_tool=True,
        parameters=[
            {"name": "query", "in": "query", "required": False, "schema": {"type": "string"},
             "description": "Free-text search query to filter toolkits by name."},
            {"name": "limit", "in": "query", "required": False, "schema": {"type": "integer", "default": 10},
             "description": "Maximum number of results to return."},
            {"name": "offset", "in": "query", "required": False, "schema": {"type": "integer", "default": 0},
             "description": "Pagination offset."},
            {"name": "sort_by", "in": "query", "required": False, "schema": {"type": "string", "default": "created_at"},
             "description": "Field to sort by."},
            {"name": "sort_order", "in": "query", "required": False, "schema": {"type": "string", "default": "desc"},
             "description": "Sort order (asc or desc)."},
            {"name": "toolkit_type", "in": "query", "required": False,
             "schema": {"type": "array", "items": {"type": "string"}},
             "description": "Filter by one or more toolkit types. Repeat for multiple values."},
            {"name": "mcp", "in": "query", "required": False, "schema": {"type": "boolean", "default": False},
             "description": "Filter to MCP-enabled toolkits only."},
            {"name": "application", "in": "query", "required": False, "schema": {"type": "boolean", "default": False},
             "description": "Filter to application-type toolkits only."},
            {"name": "author_id", "in": "query", "required": False, "schema": {"type": "integer"},
             "description": "Filter by author user ID."},
            {"name": "search_artifact", "in": "query", "required": False, "schema": {"type": "string"},
             "description": "Filter toolkits that reference a specific artifact."},
            {"name": "ids", "in": "query", "required": False, "schema": {"type": "string"},
             "description": "Comma-separated list of toolkit IDs to filter by (max 100). Used for folder contents."},
            {"name": "has_indexes", "in": "query", "required": False, "schema": {"type": "boolean", "default": False},
             "description": "Return only toolkits that have at least one index. Used by the schedule picker."},
        ],
        available_to_users=True,
    )
    @auth.decorators.check_api(
        {
            "permissions": ["models.applications.tools.list"],
            "recommended_roles": {
                c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
                c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
            },
        }
    )
    @api_tools.endpoint_metrics
    def get(self, project_id: int, **kwargs):
        query = request.args.get('query')
        limit = request.args.get('limit', default=10, type=int)
        offset = request.args.get('offset', default=0, type=int)
        sort_by = request.args.get("sort_by", default="created_at")
        sort_order = request.args.get("sort_order", default='desc')
        toolkit_type = request.args.getlist("toolkit_type")
        filter_mcp = request.args.get('mcp', 'false').lower() == 'true'
        filter_application = request.args.get('application', 'false').lower() == 'true'
        author_id = request.args.get('author_id', type=int)
        search_artifact = request.args.get('search_artifact')
        ids_param = request.args.get('ids')
        has_indexes = request.args.get('has_indexes', 'false').lower() == 'true'

        try:
            result = toolkits_listing(
                project_id=project_id,
                query=query,
                toolkit_type=toolkit_type,
                limit=limit,
                offset=offset,
                sort_by=sort_by,
                sort_order=sort_order,
                filter_mcp=filter_mcp,
                filter_application=filter_application,
                author_id=author_id,
                search_artifact=search_artifact,
                ids=ids_param,
                has_indexes=has_indexes,
            )

            # Enrich with folder info (bulk query) - non-blocking
            try:
                rows = result.get('rows', [])
                toolkit_ids = [row['id'] for row in rows if row.get('id')]
                if toolkit_ids:
                    user_id = auth.current_user().get("id")
                    # Determine entity type based on filter_mcp
                    entity_type = 'mcp' if filter_mcp else 'toolkit'
                    folder_map = rpc_tools.RpcMixin().rpc.timeout(3).social_get_entities_folder_info_bulk(
                        entity_type=entity_type,
                        project_id=project_id,
                        entity_ids=toolkit_ids,
                        user_id=user_id
                    )
                    for row in rows:
                        folder_info = folder_map.get(row['id'])
                        if folder_info:
                            row['folder_id'] = folder_info.get('folder_id')
                            row['folder_name'] = folder_info.get('folder_name')
            except Empty:
                log.debug("Folder info RPC not available, skipping folder enrichment")
            except Exception as folder_err:
                log.warning(f"Failed to enrich toolkits with folder info: {folder_err}")

            return result, 200
        except Exception as e:
            log.error(str(e))
            return {
                "ok": False,
                "error": "Failed to list toolkits"
            }, 400

    @register_openapi(
        name="Create Toolkit",
        description="Create a new toolkit in the project.",
        request_body=ToolCreateModel,
        mcp_description="""
        USE to create a new toolkit instance in the project for attaching to agent versions.

        DO NOT USE when:
        - You need to list existing toolkits → use get_elitea_core_tools
        - You need to link a toolkit to an agent → use patch_elitea_core_tool after creating

        REQUIRED body fields: type, name. Pass settings as required by the toolkit type schema.""",
        tags=["elitea_core/toolkits"],
        mcp_tool=True,
        available_to_users=True,
    )
    @auth.decorators.check_api(
        {
            "permissions": ["models.applications.tools.create"],
            "recommended_roles": {
                c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
                c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
            },
        }
    )
    @api_tools.endpoint_metrics
    def post(self, project_id: int, **kwargs):
        payload = request.get_json(silent=True)
        if payload is None:
            payload = request.get_json(force=True, silent=True)
        data = dict(payload or {})
        data['user_id'] = data['author_id'] = auth.current_user()['id']
        data['project_id'] = project_id
        data['meta'] = drop_index_schedules(data.get('meta'))
        data.pop('id', None)
        user_id = data['user_id']
        data['meta'] = with_local_mcp(
            data['meta'],
            is_local_mcp(data['meta']) and data.get('type') in get_mcp_schemas(project_id, user_id),
        )

        try:
            tool_data = ToolCreateModel.model_validate(data)
        except ValidationError as e:
            return {"ok": False, "error": e.errors(
                include_url=False,
                include_context=False,
                include_input=False,
            )}, 400

        # Security check: Block creation of blocked toolkit types
        if is_toolkit_blocked(tool_data.type):
            log.warning(f"[SECURITY] Blocked attempt to create toolkit of type '{tool_data.type}'")
            return {
                "ok": False,
                "error": f"Toolkit type '{tool_data.type}' is not available in this deployment"
            }, 403

        # if tool_data.type == 'application':
        #     with db.get_session(project_id) as session:
        #         application_tool: EliteATool = session.query(EliteATool).where(
        #             EliteATool.type == 'application',
        #             EliteATool.settings['application_version_id'].astext.cast(Integer) == tool_data.settings[
        #                 'application_version_id']
        #         ).first()
        #         if application_tool:
        #             result = ToolDetails.from_orm(application_tool)
        #             result.fix_name(project_id)
        #             result.set_online(project_id)
        #             result.set_agent_type(project_id)
        #             result.set_icon_meta(project_id)
        #             return serialize(result), 200

        tool_data.fix_name(project_id)

        from ...utils.web_search import shared_toolkit_error
        if share_error := shared_toolkit_error(
                project_id, user_id, tool_data.type, tool_data.settings, tool_data.meta):
            return {"ok": False, "error": share_error}, 403
        if takes_mcp_flag(tool_data.type, tool_data.meta, tool_data.settings, project_id, user_id):
            tool_data.meta['mcp'] = True

        try:
            with db.get_session(project_id) as session:
                wrap_provider_hub_secret_fields(tool_data.type, tool_data.settings, project_id)
                store_secrets(tool_data.dict(), project_id)

                application_tool = EliteATool(
                    **serialize(tool_data),
                )
                session.add(application_tool)
                session.commit()
                toolkit_id = application_tool.id
                if tool_data.meta.get('shared'):
                    from ...utils.web_search import invalidate_web_search_cache
                    invalidate_web_search_cache()
                result = ToolDetails.from_orm(application_tool)
                result.fix_name(project_id)
                result.set_online(project_id)
                result.set_agent_type(project_id)
                result.set_agent_meta_and_fields(project_id)
                created = serialize(result)
        except Exception as e:
            return {"ok": False, "error": str(e)}, 400
        # Outside the handler above: a notification that fails must not answer a saved toolkit with an error
        self.module.context.event_manager.fire_event(
            ApplicationEvents.toolkit_created.value, {'id': toolkit_id, 'owner_id': project_id},
        )
        return created, 201


class API(api_tools.APIBase):
    url_params = api_tools.with_modes(
        [
            "<int:project_id>",
        ]
    )

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }