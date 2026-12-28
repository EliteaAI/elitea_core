"""The list of available tools on a saved MCP toolkit: what the picker shows, not which tools are selected."""
from .stored_oauth_tokens import MCP_LOGIN_KEY, canonical_resource

AVAILABLE_TOOLS_KEY = 'available_mcp_tools'


def as_available_tools(tools) -> list:
    """Discovered tools in the shape the toolkit form saves them."""
    return [{
        'label': tool['name'],
        'value': tool['name'],
        'args_schema': tool.get('inputSchema') or tool.get('args_schema'),
        'description': tool.get('description') or '',
    } for tool in tools or [] if tool.get('name')]


def connection_of(settings) -> tuple:
    """What a tool list depends on: two settings with the same connection get the same tools."""
    login = settings.get(MCP_LOGIN_KEY) or {}
    return (
        canonical_resource(settings.get('url')),
        settings.get('headers') or {},
        bool(login.get('private')),
        login.get('elitea_title'),
        login.get('configuration_uuid'),
    )


def keep_stored_available_tools(settings, stored_settings):
    """An update that does not mention the available tools keeps the stored ones while the server is the same."""
    stored = stored_settings if isinstance(stored_settings, dict) else {}
    if not isinstance(settings, dict) or AVAILABLE_TOOLS_KEY in settings or AVAILABLE_TOOLS_KEY not in stored \
            or canonical_resource(settings.get('url')) != canonical_resource(stored.get('url')):
        return settings
    return {**settings, AVAILABLE_TOOLS_KEY: stored[AVAILABLE_TOOLS_KEY]}
