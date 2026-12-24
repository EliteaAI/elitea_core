"""Stores the tools a server listed on a saved MCP toolkit."""
from pylon.core.tools import log
from tools import db

from .folder_access import TOOLKIT_ENTITY_TYPES, entity_access_error
from .mcp_tool_list import AVAILABLE_TOOLS_KEY, as_available_tools, connection_of
from .permissions import ProjectPermissionChecker
from .project_settings_access import is_own_personal_project
from .stored_oauth_tokens import MCP_LOGIN_KEY, mcp_server_url
from .web_search import shared_toolkit_error
from ..models.elitea_tools import EliteATool

TOOLKIT_UPDATE_PERMISSION = 'models.applications.tool.update'


def _is_members_own_view(settings, project_id: int, user_id: int) -> bool:
    """A private login shows what one member may see, so a team toolkit must not take its list from it unasked."""
    login = settings.get(MCP_LOGIN_KEY) or {}
    return bool(login.get('private')) and not is_own_personal_project(project_id, user_id)


def _may_edit(project_id: int, toolkit_id: int) -> bool:
    """Whether the caller could save this toolkit: the update right and write access to its folder."""
    _, status_code = ProjectPermissionChecker(project_id).check_permissions([TOOLKIT_UPDATE_PERMISSION])
    return status_code == 200 and entity_access_error(
        project_id, TOOLKIT_ENTITY_TYPES, toolkit_id, write=True) is None


def _is_same_connection(toolkit, requested: dict) -> bool:
    """The request asked this toolkit's own server; a pre-configured toolkit has its URL in the admin config."""
    stored, toolkit_type = toolkit.settings or {}, requested.get('toolkit_type')
    if toolkit_type:
        if toolkit.type != toolkit_type:
            return False
        url = mcp_server_url({'type': toolkit.type, 'settings': stored})
        stored, requested = {**stored, 'url': url}, {**requested, 'url': requested.get('url') or url}
    return connection_of(stored) == connection_of(requested)


def store_discovered_tools(project_id: int, user_id: int, toolkit_id: int, requested_settings: dict, tools) -> bool:
    """Replace a saved toolkit's available tools if it still has the requested connection; False when it was left alone."""
    available = as_available_tools(tools)
    try:
        if not available or not _may_edit(project_id, toolkit_id) \
                or _is_members_own_view(requested_settings, project_id, user_id):
            return False
        with db.with_project_schema_session(project_id) as session:
            toolkit = session.query(EliteATool).filter(EliteATool.id == toolkit_id).with_for_update().first()
            if toolkit is None or not _is_same_connection(toolkit, requested_settings):
                return False
            if shared_toolkit_error(project_id, user_id, toolkit.type, toolkit.settings, toolkit.meta):
                return False
            toolkit.settings = {**toolkit.settings, AVAILABLE_TOOLS_KEY: available}
            session.commit()
        return True
    except Exception as e:  # pylint: disable=W0703
        log.warning("Discovered MCP tools were not stored on toolkit %s: %s", toolkit_id, type(e).__name__)
        return False
