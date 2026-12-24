"""Risk review of a schedule's target version (EL-7011, US-17; owner CR 2026-10-21).

`scan_schedule` sorts the findings in three groups. `blocking` stops a save and a run. `sensitive`
needs a confirmation that names the `fingerprint`: a sensitive tool, or a toolkit that runs with the
owner's personal credential. `notices` never stop anything.
"""
import hashlib
import json

from pylon.core.tools import log
from tools import db

from ..models.all import ApplicationVersion
from ..models.pd.mcp_oauth import VAULT_SECRET_PATTERN
from .application_tools import ConfigurationExpandError, expand_toolkit_settings
from .pipeline_utils import validate_yaml_from_str
from .stored_oauth_tokens import LOGIN_RESOLVERS, MCP_LOGIN_KEY, STATIC_LOGIN_RESOLVERS, mcp_login_fits_tool
from .toolkit_meta import is_local_mcp, mcp_runs_unattended

CREDENTIAL_ERRORS = {'private_credential_not_found', 'credential_not_found', 'credential_type_mismatch'}
HUMAN_NODE_TYPES = {'hitl', 'printer'}
DELEGATED_CODE = 'delegated_credential'
BLOCKING_CODES = {'personal_signin_required', 'human_input_step', 'missing_credential', DELEGATED_CODE}
# The owner can fix these while the run waits, so "Pause and ask me" saves and starts with them
WAIT_FOR_OWNER_CODES = {'personal_signin_required', 'missing_credential'}
WAIT_HINT = 'Sign in or add the credentials before the run; otherwise the run waits for you.'
SENSITIVE_CODE = 'sensitive_action'
PERSONAL_CODE = 'personal_credential'
SENSITIVE_CODES = {SENSITIVE_CODE, PERSONAL_CODE}
TYPE_LABELS = {'github': 'GitHub', 'gitlab': 'GitLab', 'sharepoint': 'SharePoint', 'openapi': 'OpenAPI',
               'ms_graph': 'MS Graph'}
INCOMPLETE_CODE = 'scan_incomplete'
# Same wording as the Connections check (schedule_prerun BROWSER_ONLY_TEXT / DELEGATED_TEXT)
WEBHOOK_SIGN_IN = ('Webhooks cannot wait for a sign-in; use a toolkit with a saved login '
                   '(for MCP: a Team or Private MCP login instead of "Browser only").')
DELEGATED_TEXT = "acts with the signed-in person's Microsoft account; unattended runs cannot use it"


def _warning(code, message, **extra):
    return {'code': code, 'message': message, **extra}


def _read_interrupt_node_ids(interrupts) -> list:
    """The node ids of an `interrupt_before` / `interrupt_after` value; a text value counts as one entry."""
    if isinstance(interrupts, str):
        return [interrupts] if interrupts else []
    if not isinstance(interrupts, (list, dict, set)):
        return []
    return [step for step in interrupts if isinstance(step, str)]


def _flag_pipeline_human_steps(schema: dict) -> list:
    """The human nodes, then the nodes the run pauses at (`interrupt_before` / `interrupt_after`), each once."""
    nodes = [node for node in schema.get('nodes') or [] if isinstance(node, dict) and isinstance(node.get('id'), str)]
    step_labels = {node.get('id'): node.get('name') or node.get('id') for node in nodes}
    human_nodes = [node.get('id') for node in nodes if node.get('type') in HUMAN_NODE_TYPES]
    interrupt_nodes = [step for key in ('interrupt_before', 'interrupt_after')
                       for step in _read_interrupt_node_ids(schema.get(key))]
    return [
        _warning('human_input_step', f'Node "{step}" waits for a person', step=step, step_label=step_labels.get(step, step))
        for step in dict.fromkeys(human_nodes + interrupt_nodes)
    ]


def _human_steps(version) -> list:
    if version.agent_type == 'pipeline':
        return _flag_pipeline_human_steps(validate_yaml_from_str(version.instructions))
    if 'ask_user' in ((version.meta or {}).get('internal_tools') or []):
        return [_warning('human_input_step', 'The agent can ask the user a question')]
    return []


def _error_types(errors) -> set:
    types = set()
    for error in errors:
        try:
            types.add(json.loads(error['msg']).get('error_type'))
        except (TypeError, ValueError, AttributeError):
            continue
    return types


def _has_saved_login(credential: dict) -> bool:
    """A refresh token that is empty, or still a `{{secret.x}}` reference after expansion (its secret is gone), is no login."""
    if credential.get('saved_login') is True:
        return True  # platform-refreshed types: expansion swaps the token for this flag (#7918, #7920)
    token = credential.get('refresh_token')
    token = token.strip() if isinstance(token, str) else ''
    return bool(token) and not VAULT_SECRET_PATTERN.match(token)


def _uses_personal_token(tool, expanded: dict) -> bool:
    # A saved login lets the run sign in without a browser (inject_stored_logins), so only a delegated
    # credential without one needs the owner. The referenced credential is authoritative.
    if tool.type == 'mcp' or (tool.meta or {}).get('mcp') or tool.type.startswith('mcp_'):
        # The platform's own MCP, or a plain MCP without OAuth, needs nobody; others need a saved login (#7986)
        if mcp_runs_unattended(tool.type, tool.settings):
            return False
        # A saved MCP login (#7643) runs as its bot account, so no person needs to be signed in
        login = expanded.get(MCP_LOGIN_KEY) or {}
        usable = (MCP_LOGIN_KEY in (tool.settings or {}) and login.get('saved_login') is True
                  and bool(LOGIN_RESOLVERS[MCP_LOGIN_KEY](login))
                  and mcp_login_fits_tool({'type': tool.type, 'settings': expanded}, login.get('url')))
        return not usable
    settings_key = f'{tool.type}_configuration'
    if tool.type != 'openapi' and settings_key not in LOGIN_RESOLVERS:
        return False
    if (tool.settings or {}).get(settings_key):
        credential = expanded.get(settings_key) or {}
        if tool.type == 'openapi':
            return bool(credential.get('oauth_discovery_endpoint'))
        # An app-backed credential of a provider type is delegated by its app reference; the PAT form is not
        delegated = (bool(credential.get('oauth_discovery_endpoint')) or bool(LOGIN_RESOLVERS[settings_key](credential))
                     or (settings_key not in STATIC_LOGIN_RESOLVERS and bool(credential.get('oauth_app_id'))))
        return delegated and not _has_saved_login(credential)
    return tool.type == 'openapi' and bool(expanded.get('oauth_discovery_endpoint'))


def _uses_private_credential(tool) -> bool:
    """True when a credential reference of the toolkit is the owner's personal (private) one."""
    return any(isinstance(value, dict) and 'elitea_title' in value and value.get('private') is True
               for value in (tool.settings or {}).values())


def _personal_credential(tool, name) -> dict:
    """The owner decision 2026-10-21: a personal credential is "warn and confirm", one item per toolkit."""
    label = TYPE_LABELS.get(tool.type, tool.type.replace('_', ' ').title())
    return _warning(PERSONAL_CODE, f'Toolkit "{name}" runs with the owner\'s personal {label} credential',
                    toolkit=name, toolkit_type=tool.type, tool=None, risk_level='needs_approval',
                    badge=PERSONAL_CODE, effect=f"Runs with the owner's personal {label} credential.")


def _sensitive_text(name, tool_name, may_apply: bool) -> str:
    if may_apply:
        return f'Tool "{tool_name}" may need approval if toolkit "{name}" has it'
    return f'Tool "{tool_name}" of toolkit "{name}" needs approval'


def _sensitive_warnings(tool, name, toolkit_type: str) -> list:
    from .toolkit_security import (  # late: the policy reads the plugin descriptor
        is_tool_sensitive,
        listed_sensitive_tools,
        sensitive_tool_info,
    )
    # An empty selection exposes every tool of the toolkit at run time. The core has no tool list of the
    # toolkit here, so the listed tools stand in. A listed name may be spelled differently from the runtime
    # name, and the SDK guard compares the pair with the runtime name; such an item is approved as
    # (toolkit, '*'). A tool listed for any toolkit ('*') may not exist in this one, so it is only
    # `may_apply`: the run pauses for it if it is really called, and it leaves the fingerprint alone.
    explicit = (tool.settings or {}).get('selected_tools')
    selected = explicit or listed_sensitive_tools(toolkit_type, name)
    specific = set(listed_sensitive_tools(toolkit_type, name, wildcard=False))
    return [
        _warning(SENSITIVE_CODE, _sensitive_text(name, tool_name, not explicit and tool_name not in specific),
                 toolkit=name, toolkit_type=toolkit_type, tool=tool_name, risk_level='needs_approval',
                 **({} if explicit else {'from_list': True, 'may_apply': tool_name not in specific}),
                 **sensitive_tool_info(toolkit_type, tool_name, name))
        for tool_name in dict.fromkeys(selected) if is_tool_sensitive(toolkit_type, tool_name, name)
    ]


def _toolkit_warnings(tool, project_id, owner_id) -> list:
    name = tool.name or tool.type
    if is_local_mcp(tool.meta):
        return _sensitive_warnings(tool, name, 'mcp')
    try:
        expanded = expand_toolkit_settings(tool.type, tool.settings or {}, project_id, owner_id)
    except ConfigurationExpandError as ex:
        if _error_types(ex.errors) & CREDENTIAL_ERRORS:
            return [_warning('missing_credential', f'Toolkit "{name}" has no usable credential for the owner',
                             toolkit=name, toolkit_type=tool.type)]
        raise
    warnings = []
    if _uses_personal_token(tool, expanded):  # an interactive sign-in blocks; no personal item beside it
        warnings.append(_warning('personal_signin_required',
                                 f'Toolkit "{name}" needs a personal sign-in; a scheduled run cannot sign in',
                                 toolkit=name, toolkit_type=tool.type, reason='needs a personal sign-in'))
    elif _uses_private_credential(tool):
        warnings.append(_personal_credential(tool, name))
    return warnings + _sensitive_warnings(tool, name, tool.type)


def _content_digest(version) -> str:
    """sha256 of what a run executes: the instructions, the variables and each toolkit's raw settings.

    The settings are read before the secret expansion, so a changed credential reference or endpoint
    changes the digest and asks the owner to confirm again.
    """
    content = {
        'instructions': version.instructions,
        'variables': sorted((json.dumps([variable.name, variable.value], sort_keys=True, default=str)
                            for variable in version.variables)),
        'toolkits': sorted(json.dumps([tool.name, tool.type, tool.settings or {}], sort_keys=True, default=str)
                           for tool in version.tools),
    }
    return hashlib.sha256(json.dumps(content, sort_keys=True, default=str).encode()).hexdigest()


def _findings(project_id: int, version_id: int, owner_id: int) -> tuple[list, dict | None, str | None]:
    """Every finding of one version run by one owner, the fix link of its entity and the digest of its content.

    Never raises.
    """
    try:
        with db.get_session(project_id) as session:
            version = session.get(ApplicationVersion, version_id) if version_id else None
            if version is None:
                return [], None, None
            fix = {'entity_type': 'pipeline' if version.agent_type == 'pipeline' else 'agent',
                   'id': version.application_id, 'version_id': version_id}
            warnings = _human_steps(version)
            for tool in version.tools:
                try:
                    warnings += _toolkit_warnings(tool, project_id, owner_id)
                except Exception:  # noqa: BLE001 - one toolkit fails, the other warnings stay
                    log.exception('Schedule risk scan failed for toolkit %s of version %s', tool.name, version_id)
                    warnings.append(_warning(INCOMPLETE_CODE, f'Toolkit "{tool.name or tool.type}" could not be checked for risks',
                                             toolkit=tool.name or tool.type))
            digest = _content_digest(version)
        return warnings, fix, digest
    except Exception:  # noqa: BLE001 - any failure is a notice; the caller decides what it allows
        log.exception('Schedule risk scan failed for version %s', version_id)
        return [_warning(INCOMPLETE_CODE, 'The version could not be fully checked for risks')], None, None


def _fingerprint(version_id: int | None, sensitive: list, digest: str | None) -> str:
    """sha256 of the version id, the sorted (toolkit, tool) pairs and the content digest.

    A personal credential is (toolkit, "*").
    """
    pairs = sorted([item['toolkit'], item['tool'] or '*'] for item in sensitive)
    return hashlib.sha256(json.dumps([version_id, pairs, digest]).encode()).hexdigest()


def _delegated_warnings(project_id: int, version_id: int | None, owner_id: int) -> list:
    """One blocking item per toolkit using an Entra-delegated credential: governance refuses it unattended."""
    if not version_id:
        return []
    from .mandate_identity import consent_scope  # pylint: disable=C0415 -- late: reads the credential facts
    try:
        scope = consent_scope(project_id, version_id, owner_id)
    except Exception:  # noqa: BLE001 - the governed release refuses it anyway; the scan only says it early
        log.exception('Schedule risk scan: delegated credentials of version %s could not be read', version_id)
        return [_warning(INCOMPLETE_CODE, 'The credentials could not be checked for a person\'s sign-in')]
    names = sorted({name for item in scope for name in item.get('toolkits') or []})
    return [_warning(DELEGATED_CODE, f'Toolkit "{name}" {DELEGATED_TEXT}', toolkit=name,
                     reason='DENIED_MANDATE_DELEGATION_UNSUPPORTED') for name in names]


def scan_schedule(project_id: int, version_id: int | None, owner_id: int, approval_rule: str | None = None,
                  trigger_kind: str = 'cron') -> dict:
    """The risk review of one version run by one owner: `blocking`, `sensitive`, `notices`, `fingerprint`.

    A blocking finding carries `fix`, the agent or pipeline version to open. With the rule `pause_and_ask`,
    a missing credential or a personal sign-in is a notice with `fix` and a hint, not a block; for a webhook
    (`trigger_kind`) both always block, and so does an Entra-delegated credential. `sensitive` holds the
    `sensitive_action` tools and the `personal_credential` toolkits (`tool` null). Never raises: a
    failure is a `scan_incomplete` notice.
    """
    findings, fix, digest = _findings(project_id, version_id, owner_id)
    webhook = trigger_kind == 'webhook'
    if webhook:  # a webhook never waits for a sign-in, under either rule
        findings += _delegated_warnings(project_id, version_id, owner_id)
        findings = [{**item, 'hint': WEBHOOK_SIGN_IN} if item['code'] == 'personal_signin_required' else item
                    for item in findings]
    waits = WAIT_FOR_OWNER_CODES if approval_rule == 'pause_and_ask' and not webhook else set()
    blocking = [{**item, 'fix': fix} for item in findings if item['code'] in BLOCKING_CODES - waits]
    sensitive = [item for item in findings if item['code'] in SENSITIVE_CODES and not item.get('may_apply')]
    notices = [{**item, 'fix': fix, 'hint': WAIT_HINT} if item['code'] in waits else item
               for item in findings if item['code'] not in BLOCKING_CODES - waits | SENSITIVE_CODES
               or item.get('may_apply')]
    return {'blocking': blocking, 'sensitive': sensitive, 'notices': notices,
            'fingerprint': _fingerprint(version_id, sensitive, digest)}


def scan_complete(review: dict) -> bool:
    """False when a tool could not be checked: then "Run without asking" is refused."""
    return not any(item['code'] == INCOMPLETE_CODE for item in review['notices'])
