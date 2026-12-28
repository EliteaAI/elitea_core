"""
MCP Configuration Utilities

Provides functions to check MCP exposure settings.
Settings are read from the current module instance at call time.
"""

import ipaddress
from urllib.parse import urlsplit

from tools import this


def _current_module():
    # this.module resolves via a cached ModuleThis whose .descriptor is set at construction time.
    # After a hot-reload, that cached descriptor still points to the old module instance.
    # Bypass the cache by looking up the current descriptor directly from the module manager.
    try:
        descriptor = this.context.module_manager.descriptors[this.module_name]
        return descriptor.module
    except Exception:  # pylint: disable=W0703
        return None


def is_mcp_exposure_enabled() -> bool:
    """
    Check if MCP exposure is enabled at deployment level.

    Returns:
        True if MCP exposure is enabled, False otherwise
    """
    return getattr(_current_module(), 'mcp_exposure_enabled', True)


def is_mcp_modern_protocol_enabled() -> bool:
    """Whether the MCP endpoint also speaks revision 2026-07-28 (read live, so the switch needs no restart)."""
    config = getattr(getattr(_current_module(), 'descriptor', None), 'config', None) or {}
    return (config.get('mcp_exposure') or {}).get('protocol_2026_07_28', True) is not False


def get_mcp_internal_hosts() -> list:
    """Internal hosts a server-side MCP connection may reach although it is limited to public addresses (#8104)."""
    config = getattr(getattr(_current_module(), 'descriptor', None), 'config', None) or {}
    hosts = (config.get('mcp_exposure') or {}).get('internal_hosts')
    return [name for name in map(_host_name, hosts) if name] if isinstance(hosts, list) else []


def _host_name(entry) -> str | None:
    """The host of what an administrator typed: a name, an address, or a URL with a scheme and a port."""
    text = str(entry).strip()
    try:
        return str(ipaddress.ip_address(text))
    except ValueError:
        pass
    try:
        return urlsplit(text if '://' in text else f'//{text}').hostname
    except ValueError:
        return None


def is_mcp_in_menu_enabled() -> bool:
    """
    Check if MCPs menu item should be shown in sidebar.

    Returns:
        True if MCPs menu should be visible, False otherwise
    """
    return getattr(_current_module(), 'mcp_in_menu_enabled', True)


def get_mcp_category_name() -> str:
    """
    Admin-configured label for the MCP toolkit category in the toolkit picker.

    Returns:
        The configured category name, or 'MCP' by default.
    """
    return getattr(_current_module(), 'mcp_category_name', None) or 'MCP'
