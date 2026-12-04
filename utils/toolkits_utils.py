from tools import this, context

from pylon.core.tools import log

from ..utils.application_tools import find_suggested_toolkit_name_field
from ..utils.toolkit_meta import is_local_mcp
from ..utils.toolkit_security import filter_blocked_toolkits, filter_tools_in_schema, get_toolkit_security_config


def get_mcp_schemas(project_id: int, user_id: int) -> dict:
    """
    Get tool schemas from mcp_sse module if available.
    :param project_id:
    :return: list of tool schemas
    """

    return this.module.get_tool_schemas_mcp_sse(project_id, user_id)


def get_listed_mcp_schemas(project_id: int, user_id: int) -> dict:
    """The local MCP server schemas the toolkit listing shows, without the toolkits and tools the admin blocked."""
    security_config = get_toolkit_security_config()
    mcp_schemas = filter_blocked_toolkits(get_mcp_schemas(project_id, user_id), config=security_config)
    return {
        toolkit_type: filter_tools_in_schema(schema, config=security_config)
        for toolkit_type, schema in mcp_schemas.items()
    }


def takes_mcp_flag(toolkit_type: str, meta, settings, project_id: int, user_id: int) -> bool:
    """Whether a saved toolkit is flagged ``meta.mcp``: a local MCP, or a type only a local MCP server provides
    (a provider hub toolkit carries its loader ``module`` in its settings)."""
    if is_local_mcp(meta):
        return True
    if isinstance(settings, dict) and settings.get('module'):
        return False
    return toolkit_type not in this.module.toolkit_schemas and toolkit_type in get_mcp_schemas(project_id, user_id)


def update_keeps_local_mcp(stored, payload: dict, project_id: int, user_id: int) -> bool:
    """Whether an updated toolkit is a local MCP: as its stored row says while its type is unchanged, else as on
    create, a claim on a server registered for the user."""
    if stored is not None and payload.get('type') == stored.type:
        return is_local_mcp(stored.meta)
    settings = payload.get('settings')
    if isinstance(settings, dict) and settings.get('module'):
        return False
    return is_local_mcp(payload.get('meta')) and payload.get('type') in get_mcp_schemas(project_id, user_id)


def schema_for_toolkit_row(toolkit_type: str, meta, toolkit_schemas: dict, mcp_schemas: dict) -> dict:
    """The schema a saved toolkit resolves to: its local MCP server's for a local MCP, else the listed one."""
    schemas = mcp_schemas if is_local_mcp(meta) else toolkit_schemas
    return schemas.get(toolkit_type) or {}


def get_toolkit_schemas(project_id: int, user_id: int, status: dict = None) -> dict:
    """
    Get toolkits by aggregating schemas of tools and their configurations
    from provided toolkit models and optionally extending them using provider_hub
    and mcp_sse modules. It ensures each tool's name requirement is determined by
    checking for suggested toolkit name fields.

    Blocked toolkits (configured in elitea_core.yml toolkit_security) are filtered out.

    :param toolkit_models: A dictionary containing models for tool validators and
       their configurations. It should include two keys:
       - 'validators': A dictionary of toolkit validators.
       - 'validators_configuration': A dictionary of toolkit configurations.
    :param project_id: An integer representing the project ID used to fetch
       additional tool schemas from optional modules.
    :return: A dictionary with aggregated tool schemas under the key 'tools' and
       their corresponding configurations under 'tools_configuration'.
    :param status: optional dict a caller that keeps the result passes; ``degraded`` is set to True when part of what
       the result depends on could not be read (the personal project), so the result is not to be kept.
    :rtype: Dict
    """
    # Step 1: resolve personal project ID once — reused by both provider_hub and mcp_sse
    personal_project_id = None
    try:
        personal_project_id = context.rpc_manager.timeout(15).projects_get_personal_project_id(user_id)
    except Exception:
        log.warning("Failed to resolve personal project ID for user %s", user_id)
        if status is not None:
            status["degraded"] = True

    # Step 4: read security config once for the whole request
    security_config = get_toolkit_security_config()

    # Step 2: static schemas have name_required pre-computed at startup. The
    # registry (this.module.toolkit_schemas) holds the UNFILTERED set, so apply
    # guardrails live here — this makes block/unblock take effect without a
    # restart, mirroring the dynamic branch below.
    toolkit_schemas = filter_blocked_toolkits(this.module.toolkit_schemas, config=security_config)
    if security_config.get('blocked_tools'):
        for k in list(toolkit_schemas.keys()):
            toolkit_schemas[k] = filter_tools_in_schema(toolkit_schemas[k], config=security_config)

    # Step 1: pass the already-resolved personal_project_id to avoid duplicate RPC calls
    provider_hub_schemas = this.module.get_tool_schemas_provider_hub(
        project_id, user_id, personal_project_id=personal_project_id
    )
    mcp_schemas = this.module.get_tool_schemas_mcp_sse(
        project_id, user_id, personal_project_id=personal_project_id
    )

    # Step 3: a built-in or provider hub toolkit keeps its name in this map; a local MCP server sharing it is listed
    # by ?mcp=true only (#7876)
    dynamic_schemas = {
        **{name: schema for name, schema in mcp_schemas.items()
           if name not in this.module.toolkit_schemas and name not in provider_hub_schemas},
        **provider_hub_schemas,
    }
    dynamic_schemas = filter_blocked_toolkits(dynamic_schemas, config=security_config)
    for k in list(dynamic_schemas.keys()):
        dynamic_schemas[k] = filter_tools_in_schema(dynamic_schemas[k], config=security_config)
        dynamic_schemas[k]['name_required'] = find_suggested_toolkit_name_field(k) is None

    toolkit_schemas.update(dynamic_schemas)
    return toolkit_schemas
