"""Helpers for toolkit ``meta``."""

import re


def drop_index_schedules(meta):
    """Return ``meta`` without ``indexes_meta``, for a toolkit entering another project.

    ``indexes_meta`` holds nothing but cron schedules, each carrying the credential title
    and the ``created_by`` of whoever armed it. The index data it schedules lives in the
    source toolkit's own vector schema and cannot travel — the copy gets a new toolkit id
    and an empty one, and the Indexes list is read from that data rather than from here.
    So a carried schedule fires forever against an index that does not exist, notifying an
    author who is not a member of the destination project, with no screen anywhere that
    could list or delete it. Where the destination happens to hold a credential of the same
    title it is worse: the schedule runs, indexing in a project its author cannot open.

    Always a dict, never the falsy argument back: callers assign the result straight into a
    payload, and writing ``None`` over an absent ``meta`` turns a field pydantic would have
    defaulted to ``{}`` into an explicit ``None`` - which reaches a ``nullable=False`` column.
    """
    if not meta:
        return {}
    return {key: value for key, value in meta.items() if key != 'indexes_meta'}


def keep_stored_index_schedules(meta, stored_meta):
    """Return ``meta`` (a toolkit update's) with the stored ``indexes_meta`` in place of any the client sent (#7305,
    C9-SEC-72). Index schedules are written only by the schedule endpoints, which stamp who saved each one; a toolkit
    update carries the rest of ``meta`` only, so it can neither plant nor drop a schedule. Always a dict."""
    kept = {key: value for key, value in (meta or {}).items() if key != 'indexes_meta'}
    stored = (stored_meta or {}).get('indexes_meta') if isinstance(stored_meta, dict) else None
    if stored is not None:
        kept['indexes_meta'] = stored
    return kept


def is_local_mcp(meta) -> bool:
    """Whether a toolkit's ``meta`` marks it as a user's local MCP server (#7876), including rows saved before the
    ``local_mcp`` marker, which carry ``mcp`` with the MCP schema's ``categories``."""
    if not isinstance(meta, dict):
        return False
    if meta.get('local_mcp') is True:
        return True
    return meta.get('mcp') is True and _has_local_mcp_categories(meta)


def _has_local_mcp_categories(meta: dict) -> bool:
    categories = meta.get('categories')
    return isinstance(categories, (list, tuple)) and tuple(categories) == ('MCP',)


def with_local_mcp(meta, local_mcp: bool) -> dict:
    """Return ``meta`` claiming to be a local MCP exactly when the server decided ``local_mcp``. Always a dict."""
    decided = dict(meta) if isinstance(meta, dict) else {}
    if local_mcp:
        decided['local_mcp'] = True
        return decided
    decided.pop('local_mcp', None)
    if _has_local_mcp_categories(decided):
        decided.pop('categories')
        if decided.get('mcp') is True:
            decided.pop('mcp')
    return decided

MCP_LOGIN_KEY = 'mcp_login_configuration'
# Saved MCP toolkit settings that mean the server is signed into with OAuth (the toolkit schema's OAuth fields)
_MCP_OAUTH_FIELDS = ('client_id', 'client_secret', 'scopes')


def mcp_needs_sign_in(settings) -> bool:
    """Whether a remote MCP toolkit is set up for OAuth; fixed headers or no auth run unattended (#7986)."""
    settings = settings if isinstance(settings, dict) else {}
    # Expansion fills an empty login reference (None) into every MCP toolkit, so the value decides, not the key
    return any(settings.get(field) for field in (*_MCP_OAUTH_FIELDS, MCP_LOGIN_KEY))


# Same shape as internal_tools._INTERNAL_MCP_ENDPOINT_RE; kept here so this module stays import-free
_INTERNAL_MCP_URL_RE = re.compile(r'/app/(?:\{project_id\}|\d+)/mcp/(?P<suffix>[^?#]+)')


def mcp_runs_unattended(toolkit_type, settings) -> bool:
    """Whether an MCP toolkit can run with nobody signed in, before any saved login is considered (#7986)."""
    if is_internal_mcp(settings):
        return True
    # A prebuilt server can get OAuth from the admin config or a 401 at run time, so only a plain MCP is judged here
    return (toolkit_type or '') == 'mcp' and not mcp_needs_sign_in(settings)


def is_internal_mcp(settings) -> bool:
    """The platform's own MCP server, which gets its token from the platform at dispatch."""
    url = (settings or {}).get('url') if isinstance(settings, dict) else None
    return bool(_INTERNAL_MCP_URL_RE.search(str(url or '')))
