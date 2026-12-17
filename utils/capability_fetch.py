"""The fetch of one discovered agent, pipeline or toolkit for a model-chat run (#6748, ADR revision 4, D6, step 3).

A worker-bus handler (``restricted_fetch_discovered_capability``), never an HTTP route. The bus has no caller
authentication, so authority never comes from the caller. Under enforce the run is the one Main admitted under
``context_ref`` (a live context of a plain model chat, checked as ``validate_context`` checks it), the sender is the
person that context was admitted for, and the conversation is the one of the message the run id was derived from.
Outside enforce the run presents the ticket Main minted at its dispatch (``capability_ticket``, decision 11) with its run
id and task name; the sender, project, conversation, message and generation are read from the ticket's record only.
The only value the model supplies is the reference (``agent:42``, ``pipeline:51``, ``toolkit:135``).

An entity that would run a toolkit on the sender's personal credential at someone else's direction is served only
when the request carries the consent fingerprint the registry computes for it and for this sender now (decision 12),
so a toolkit changed after the sender approved it, or an approval another member gave, is refused with
``consent_required``. The stored rows are read again after the entity was expanded: a change between the check and
the expansion is refused the same way. A toolkit that reaches a second toolkit, or the sender's personal credential,
in a way its own stored settings do not show is ``not_available``.

Every rule of the registry is applied again for that one entity, with the sender's identity, at the moment of use. The
answer is ``{"ok": True, "kind", "entity"}`` or ``{"ok": False, "error": <one of ERROR_CODES>}``; no exception text,
response body or setting is ever in a refusal, and nothing here logs more than a code or an exception type.

A run with neither a live context nor a live ticket of its own gets ``not_available``.
"""
import hashlib
import json
import re
import uuid
from collections import namedtuple

from pylon.core.tools import log
from sqlalchemy import select
from tools import VaultClient, db, rpc_tools

from . import admission as adm
from .capability_ticket import is_row_id, keep_capability_offer, keep_capability_ticket, read_capability_ticket, ticket_ttl_s
from .credential_slots import has_free_form_secret
from .discovery_switch import is_discovery_off
from .discovery_switch_store import off_version_ids
from .folder_access import APPLICATION_ENTITY_TYPES, TOOLKIT_ENTITY_TYPES
from .governance import is_auditing, is_governed
from .internal_obo import ForeignInternalMcp, _tool_lists, has_internal_mcp, police_internal_mcp
from .project_capabilities import (
    APPLICATION_TOOLKIT_TYPE, KIND_TOOLKIT, TOOLKIT_DETAILS_PERMISSION, applications_query, attached_entity_keys,
    carries_credential, clean_text, consent_of, credentialed_version_ids, default_application, governance_admitted,
    is_attached, is_capability_discovery_enabled, is_internal_mcp_toolkit, is_internal_resource, nesting_valid_trees,
    own_toolkits_exempt, own_version_ids, personal_credential_use, platform_mcp_version_ids, read_personal_toolkits,
    read_toolkit_settings, toolkit_rows_query, version_personal_credential_uses, walk_sub_agent_trees,
)
from .project_skills import restricted_folder_ids_for_readers
from .run_id import derived_run_id
from .subagent_prefetch import (
    VERSION_DETAILS_PERMISSION, _denied_application_ids, collect_subagent_version_details, has_project_permission,
    prefetch_key,
)
from ..models.agent_identity import ExecutionSecurityContext
from ..models.all import Application
from ..models.elitea_tools import EliteATool, EntityToolMapping
from ..models.enums.all import ParticipantTypes, ToolEntityTypes
from ..models.message_group import ConversationMessageGroup
from ..models.pd.admission import ENTRY_CHAT_LLM

# pylint: disable=W0212

ERROR_CODES = (
    NOT_FOUND, NOT_ALLOWED, NOT_AVAILABLE, GOVERNANCE_REFUSED, ATTACHED, WRONG_KIND, BUILD_FAILED, CONSENT_REQUIRED,
) = (
    'not_found', 'not_allowed', 'not_available', 'governance_refused', 'attached', 'wrong_kind', 'build_failed',
    'consent_required',
)
CAPABILITY_FETCH_HANDLER = 'restricted_fetch_discovered_capability'
REQUEST_KEYS = ('project_id', 'context_ref', 'caller', 'message_id', 'execution_generation', 'ref', 'capability_ticket',
                'consent_fingerprint')
REFERENCE = re.compile(r'^(agent|pipeline|toolkit):([1-9][0-9]{0,9})$')
# Audit only: enforce would have refused this fetch, which resolved a credential for the run
AUDIT_REASON = 'DISCOVERED_CREDENTIAL'

AdmittedRun = namedtuple(
    'AdmittedRun',
    'project_id sender_id subject_ref run_id binding_label task_name message_id execution_generation conversation_id',
)


class FetchRefused(Exception):
    """A fetch refused with one of ``ERROR_CODES``."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


def refusal(code) -> dict:
    return {'ok': False, 'error': code}


def is_canonical_uuid(value) -> bool:
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError:
        return False


def is_user_id(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def parse_reference(ref) -> tuple:
    """``(kind, id)`` of a reference; anything else names nothing."""
    match = REFERENCE.match(ref) if isinstance(ref, str) else None
    if match is None:
        raise FetchRefused(NOT_FOUND)
    return match.group(1), int(match.group(2))


def read_context(project_id: int, context_ref: str):
    columns = ExecutionSecurityContext
    with db.get_session(project_id) as session:
        return session.execute(
            select(columns.entry_point, columns.application_id, columns.caller, columns.subject, columns.run_id,
                   columns.agent_binding_ref, columns.definition_digest)
            .where(columns.id == uuid.UUID(context_ref))
        ).one_or_none()


def admitted_model_chat(module, project_id, context_ref, caller, message_id, execution_generation) -> AdmittedRun:
    """The live model-chat run Main admitted under ``context_ref``; the sender is the person it was admitted for."""
    if not is_canonical_uuid(context_ref) or not isinstance(caller, dict):
        raise FetchRefused(NOT_AVAILABLE)
    if adm.validate_context(module, project_id, context_ref, caller, touch=False).get('ok') is not True:
        raise FetchRefused(NOT_AVAILABLE)
    row = read_context(project_id, context_ref)
    sender_id = (row.caller or {}).get('user_id') if row is not None else None
    if row is None or row.entry_point != ENTRY_CHAT_LLM or row.application_id is not None or not is_user_id(sender_id):
        raise FetchRefused(NOT_AVAILABLE)
    # The governance context is kept alive by its own use; the offer of its run goes with it
    keep_capability_offer(module, context_ref, ticket_ttl_s(module))
    return AdmittedRun(project_id, sender_id, (row.subject or {}).get('ref'), row.run_id,
                       adm.context_binding_label(row), caller.get('task_name'), message_id, execution_generation, None)


def ticketed_model_chat(module, capability_ticket, caller) -> AdmittedRun:
    """The run Main minted ``capability_ticket`` for at its dispatch, presented by that run id and task name."""
    record = read_capability_ticket(module, capability_ticket)
    if record is None or not isinstance(caller, dict) \
            or (caller.get('run_id'), caller.get('task_name')) != (record['run_id'], record['task_name']):
        raise FetchRefused(NOT_AVAILABLE)
    keep_capability_ticket(module, capability_ticket, record)
    return AdmittedRun(record['project_id'], record['user_id'], f"user:{record['user_id']}", record['run_id'], None,
                       record['task_name'], record['message_id'], record['execution_generation'],
                       record['conversation_id'])


def identified_run(  # pylint: disable=R0913
    module, project_id, context_ref, caller, message_id, execution_generation, capability_ticket,
) -> AdmittedRun:
    """The run by its governance context when it names one, else by its ticket."""
    if context_ref is not None:
        return admitted_model_chat(module, project_id, context_ref, caller, message_id, execution_generation)
    return ticketed_model_chat(module, capability_ticket, caller)


def run_conversation(session, run: AdmittedRun):
    """The conversation of the message the run answers, which must be the message its run id was derived from (and,
    for a ticket, the conversation Main recorded)."""
    derived = derived_run_id({'message_id': run.message_id, 'execution_generation': run.execution_generation}) \
        if is_canonical_uuid(run.message_id) else None
    if derived is None or derived != run.run_id:
        raise FetchRefused(NOT_AVAILABLE)
    group = session.query(ConversationMessageGroup).filter(ConversationMessageGroup.uuid == run.message_id).first()
    if group is None or run.conversation_id not in (None, group.conversation.id):
        raise FetchRefused(NOT_AVAILABLE)
    return group.conversation


def require_permission(run: AdmittedRun, permission: str) -> None:
    if not has_project_permission(run.project_id, run.sender_id, permission):
        raise FetchRefused(NOT_ALLOWED)


def require_not_attached(conversation, run: AdmittedRun, participant_type, entity_id: int) -> None:
    if is_attached(attached_entity_keys(conversation.participants, run.project_id), participant_type, run.project_id,
                   entity_id):
        raise FetchRefused(ATTACHED)


Checked = namedtuple('Checked', 'credentialed consent personal_toolkit_ids toolkit_ids state')


def required_consent(uses: list, run: AdmittedRun, ref: str, version_id=None, own_tree=False):
    """The consent fingerprint the registry computes for the entity and this sender now, or None when it needs no
    consent."""
    consent = consent_of(uses, run.sender_id, {}, set(), ref, version_id, own_tree)
    return consent['fingerprint'] if consent else None


def stored_state(rows) -> str:
    """A digest of stored toolkit rows, each with the version it is attached to (None for a toolkit on its own): it
    differs after any write to one of them, and when one is attached or detached."""
    return hashlib.sha256(json.dumps(sorted(
        json.dumps([getattr(row, 'entity_version_id', None), row.id, str(row.updated_at), row.type, row.settings],
                   sort_keys=True, default=str)
        for row in rows
    )).encode('utf-8')).hexdigest()


def read_toolkit_state_rows(session, toolkit_id: int) -> list:
    return session.execute(
        select(EliteATool.id, EliteATool.updated_at, EliteATool.type, EliteATool.settings)
        .where(EliteATool.id == toolkit_id)
    ).all()


def read_version_state_rows(session, version_ids) -> list:
    """Every toolkit row of these versions, sub-agent links included."""
    return session.execute(
        select(EntityToolMapping.entity_version_id, EliteATool.id, EliteATool.updated_at, EliteATool.type,
               EliteATool.settings)
        .join(EliteATool, EliteATool.id == EntityToolMapping.tool_id)
        .where(EntityToolMapping.entity_type == ToolEntityTypes.agent.value,
               EntityToolMapping.entity_version_id.in_(version_ids))
    ).all()


def check_toolkit(session, run: AdmittedRun, conversation, toolkit_id: int, governed: bool) -> Checked:
    """Every registry rule for one toolkit."""
    found = session.query(EliteATool.type, EliteATool.meta, EliteATool.settings['url'].label('url')).filter(
        EliteATool.id == toolkit_id).first()
    if found is None or is_internal_resource(found.meta) or is_discovery_off(found.meta) \
            or is_internal_mcp_toolkit(found.type, found.url, found.meta):
        raise FetchRefused(NOT_FOUND)
    if found.type == APPLICATION_TOOLKIT_TYPE:
        raise FetchRefused(WRONG_KIND)
    require_not_attached(conversation, run, ParticipantTypes.toolkit, toolkit_id)
    require_permission(run, TOOLKIT_DETAILS_PERMISSION)
    restricted = restricted_folder_ids_for_readers(run.project_id, run.sender_id, conversation, TOOLKIT_ENTITY_TYPES)
    if toolkit_rows_query(session, restricted).filter(EliteATool.id == toolkit_id).first() is None:
        raise FetchRefused(NOT_ALLOWED)
    checked = toolkit_credentials(session, run, toolkit_id)
    if governed and checked.credentialed:
        raise FetchRefused(GOVERNANCE_REFUSED)
    return checked


def toolkit_credentials(session, run: AdmittedRun, toolkit_id: int) -> Checked:
    """What one toolkit's stored row says about credentials now."""
    credentialed = any(carries_credential(row, run.project_id, run.sender_id)
                       for row in read_toolkit_settings(session, [toolkit_id]))
    uses = [use for use in (personal_credential_use(row, run.project_id, run.sender_id)
                            for row in read_personal_toolkits(session, [toolkit_id])) if use]
    own_tree = bool(uses) and own_toolkits_exempt(run.project_id, run.sender_id)
    return Checked(credentialed, required_consent(uses, run, f'{KIND_TOOLKIT}:{toolkit_id}', own_tree=own_tree),
                   {toolkit_id} if uses else set(), {toolkit_id},
                   stored_state(read_toolkit_state_rows(session, toolkit_id)))


def check_application(session, run: AdmittedRun, conversation, kind: str, application_id: int, governed: bool) -> tuple:
    """Every registry rule for one agent or pipeline; ``(application, what was checked)``."""
    found = applications_query(session, []).filter(Application.id == application_id).first()
    application = None if found is None or is_internal_resource(found.meta) else default_application(found)
    if application is None or off_version_ids(session, [application['version_id']]):
        raise FetchRefused(NOT_FOUND)
    if application['kind'] != kind:
        raise FetchRefused(WRONG_KIND)
    require_not_attached(conversation, run, ParticipantTypes.application, application_id)
    require_permission(run, VERSION_DETAILS_PERMISSION)
    restricted = restricted_folder_ids_for_readers(run.project_id, run.sender_id, conversation, APPLICATION_ENTITY_TYPES)
    if applications_query(session, restricted).filter(Application.id == application_id).first() is None \
            or application_id in _denied_application_ids(run.project_id, [application_id], run.sender_id):
        raise FetchRefused(NOT_ALLOWED)
    version_id = application['version_id']
    return application, check_version(session, run, f'{kind}:{application_id}', version_id, governed)


def check_version(session, run: AdmittedRun, ref: str, version_id: int, governed: bool) -> Checked:
    """The nesting, governance and consent rules of one default version and its sub-agents."""
    usable = nesting_valid_trees(session, run.project_id, [version_id])
    if version_id not in usable:
        raise FetchRefused(NOT_AVAILABLE)
    if governed and version_id not in governance_admitted(session, run.project_id, run.sender_id, usable):
        raise FetchRefused(GOVERNANCE_REFUSED)
    subtree = sorted({version_id, *usable[version_id]})
    uses = version_personal_credential_uses(
        session, run.project_id, run.sender_id, {version_id: usable[version_id]})[version_id]
    own_tree = bool(uses) and own_toolkits_exempt(run.project_id, run.sender_id) and version_id in own_version_ids(
        session, run.sender_id, {version_id: usable[version_id]})
    rows = read_version_state_rows(session, subtree)
    return Checked(
        bool(credentialed_version_ids(session, run.project_id, run.sender_id, subtree)),
        required_consent(uses, run, ref, version_id, own_tree),
        {int(use['ref'].partition(':')[2]) for use in uses}, {row.id for row in rows}, stored_state(rows),
    )


def expanded_toolkit(module, run: AdmittedRun, toolkit_id: int) -> dict:
    """The toolkit expanded for the sender as a participant toolkit is for a chat run (``generate_toolkit_payload``)."""
    try:
        toolkit = module.get_toolkit_by_id_expanded(
            project_id=run.project_id, toolkit_id=toolkit_id, user_id=run.sender_id, unsecret=True,
        )
    except Exception as exc:  # pylint: disable=W0718
        log.error('[Capabilities] A discovered toolkit could not be expanded (%s)', type(exc).__name__)
        raise FetchRefused(BUILD_FAILED) from None
    if not toolkit or 'error' in toolkit:
        raise FetchRefused(BUILD_FAILED)
    return toolkit


def expanded_application(run: AdmittedRun, application: dict) -> dict:
    """The application summary the SDK builds an ``Application`` tool from, with its version and subtree as the
    sub-agent prefetch expands them for the sender."""
    root = [{'type': APPLICATION_TOOLKIT_TYPE, 'project_id': run.project_id, 'settings': {
        'application_id': application['id'], 'application_version_id': application['version_id']}}]
    try:
        subtree = collect_subagent_version_details(run.project_id, root, run.sender_id)
    except Exception as exc:  # pylint: disable=W0718
        log.error('[Capabilities] A discovered agent could not be expanded (%s)', type(exc).__name__)
        raise FetchRefused(BUILD_FAILED) from None
    if prefetch_key(application['id'], application['version_id']) not in subtree:
        raise FetchRefused(BUILD_FAILED)
    return {
        'id': application['id'], 'project_id': run.project_id, 'version_id': application['version_id'],
        'name': clean_text(application['name']), 'description': clean_text(application['description']),
        'agent_type': application['kind'], 'subagent_version_details': subtree,
    }


def require_consent(needed, given) -> None:
    """Nothing is expanded for an entity whose consent the request does not carry as the registry computes it now."""
    if needed is not None and given != needed:
        raise FetchRefused(CONSENT_REQUIRED)


def require_unchanged(checked: Checked, now: Checked, entity: dict) -> None:
    """What was expanded is what was checked: the stored rows read again after the expansion say the same, and the
    entity holds no stored toolkit that was not among them. The toolkits the expansion adds at runtime (web search,
    the platform's MCP toolkits) have no row and no id."""
    served = {tool.get('id') for tool in expanded_tools(entity)} - {None}
    if (checked.consent, checked.state) != (now.consent, now.state) or not served <= checked.toolkit_ids:
        raise FetchRefused(CONSENT_REQUIRED)


def settings_tree(value):
    """Every dict inside a settings value, itself included."""
    if isinstance(value, dict):
        yield value
    for member in (value.values() if isinstance(value, dict) else value if isinstance(value, list) else ()):
        yield from settings_tree(member)


def unseen_sub_agents(scanned: dict) -> set:
    """``(application id, version id)`` of the sub-agents the prefetch left out, which the runtime would fetch itself;
    a link without both ids is ``(None, None)``."""
    prefetched, unseen = scanned['application']['subagent_version_details'], set()
    for tools in _tool_lists(scanned):
        for tool in tools if isinstance(tools, list) else ():
            if not isinstance(tool, dict) or tool.get('type') != 'application':
                continue
            settings = tool.get('settings') if isinstance(tool.get('settings'), dict) else {}
            link = (row_id_of(settings.get('application_id')), row_id_of(settings.get('application_version_id')))
            if f'{link[0]}:{link[1]}' not in prefetched:
                unseen.add(link if None not in link else (None, None))
    return unseen


def row_id_of(value):
    """The row id a stored link names, as a number or as its digits (the prefetch and the walk take both)."""
    if is_row_id(value):
        return value
    return int(value) if isinstance(value, str) and value.isascii() and value.isdigit() else None


def reaches_platform_mcp(run, scanned: dict) -> bool:
    """Outside enforce the platform's own MCP carries the sender's token, so an agent that reaches it would act on
    the platform as the sender: such an agent is attached, not discovered. A sub-agent the runtime fetches itself is
    judged by its stored tree, as the listing judges it. The builder counts only where the runtime can fetch the
    sub-agent: its toolkits come with that fetch and cannot be taken out here. One in a folder the sender cannot
    write to it never fetches (PATCH version)."""
    if has_internal_mcp(scanned):
        return True
    unseen = unseen_sub_agents(scanned)
    if (None, None) in unseen:
        return True
    if not unseen:
        return False
    denied = _denied_application_ids(run.project_id, sorted({app_id for app_id, _ in unseen}), run.sender_id)
    versions = {version_id for _, version_id in unseen}
    fetchable = {version_id for app_id, version_id in unseen if app_id not in denied}
    with db.with_project_schema_session(run.project_id) as session:
        trees = walk_sub_agent_trees(session, run.project_id, versions)
        if set(trees) != versions:
            return True
        subtree = sorted(versions.union(*trees.values()))
        fetchable_subtree = sorted(fetchable.union(*(trees[version_id] for version_id in fetchable)))
        return bool(platform_mcp_version_ids(session, subtree, with_builder=False)) or bool(
            fetchable_subtree and platform_mcp_version_ids(session, fetchable_subtree, with_builder=True))


def is_added_platform_mcp(tool) -> bool:
    """A platform MCP toolkit the expansion added (the builder's): it has no stored row."""
    return isinstance(tool, dict) and tool.get('id') is None and has_internal_mcp({'tools': [tool]})


def without_added_platform_mcp(entity: dict) -> dict:
    """Outside enforce the builder's MCP toolkits carry the sender's token, so an agent the model chose runs without
    them; the run builds the agent from these details and never asks for them again."""
    subtree = {}
    for key, details in entity['subagent_version_details'].items():
        version_details = details.get('version_details') if isinstance(details, dict) else None
        if isinstance(version_details, dict) and isinstance(version_details.get('tools'), list):
            tools = [tool for tool in version_details['tools'] if not is_added_platform_mcp(tool)]
            details = {**details, 'version_details': {**version_details, 'tools': tools}}
        subtree[key] = details
    return {**entity, 'subagent_version_details': subtree}


def expanded_tools(entity: dict) -> list:
    """The expanded toolkits an entity carries: the toolkit itself, or those of its version and sub-agents."""
    subtree = entity.get('subagent_version_details')
    if not isinstance(subtree, dict):
        return [entity]
    return [tool for details in subtree.values() for tool in ((details.get('version_details') or {}).get('tools') or [])
            if isinstance(tool, dict)]


def personal_project_id(user_id):
    return rpc_tools.RpcMixin().rpc.timeout(5).projects_get_personal_project_id(user_id)


def require_no_indirect_use(run: AdmittedRun, entity: dict, personal_toolkit_ids: set) -> None:
    """A toolkit whose expanded settings hold a second toolkit, or a credential of the sender's personal project
    that its own stored settings do not name, is not served: none of the rules above looked at either."""
    # The toolkits the expansion adds (web search) come from platform configuration, not from anyone's settings
    stored = [tool for tool in expanded_tools(entity) if tool.get('id') is not None]
    foreign = False
    for tool in stored:
        nested = [found for found in settings_tree(tool.get('settings')) if found is not tool.get('settings')]
        if any(isinstance(found.get('settings'), dict) and 'toolkit_name' in found for found in nested):
            raise FetchRefused(NOT_AVAILABLE)
        foreign = foreign or tool.get('id') not in personal_toolkit_ids and any(
            found.get('configuration_project_id') not in (None, run.project_id) for found in nested)
    if not foreign:
        return
    personal = personal_project_id(run.sender_id)
    for tool in stored:
        if tool.get('id') not in personal_toolkit_ids and any(
                found.get('configuration_project_id') == personal for found in settings_tree(tool.get('settings'))):
            raise FetchRefused(NOT_AVAILABLE)


def fetch_toolkit(module, run: AdmittedRun, toolkit_id: int, governed, consent_fingerprint) -> tuple:
    """``(toolkit, what a free-form secret is looked for in, what was checked)``."""
    with db.with_project_schema_session(run.project_id) as session:
        conversation = run_conversation(session, run)
        checked = check_toolkit(session, run, conversation, toolkit_id, governed)
    require_consent(checked.consent, consent_fingerprint)
    toolkit = expanded_toolkit(module, run, toolkit_id)
    with db.with_project_schema_session(run.project_id) as session:
        require_unchanged(checked, toolkit_credentials(session, run, toolkit_id), toolkit)
    require_no_indirect_use(run, toolkit, checked.personal_toolkit_ids)
    return toolkit, {'project_id': run.project_id, 'tools': [toolkit]}, checked


def fetch_application(run: AdmittedRun, kind: str, application_id: int, governed, consent_fingerprint) -> tuple:
    """``(application, what a free-form secret is looked for in, what was checked)``."""
    ref = f'{kind}:{application_id}'
    with db.with_project_schema_session(run.project_id) as session:
        conversation = run_conversation(session, run)
        application, checked = check_application(session, run, conversation, kind, application_id, governed)
    require_consent(checked.consent, consent_fingerprint)
    entity = expanded_application(run, application)
    if not governed:
        entity = without_added_platform_mcp(entity)
    scanned = {'project_id': run.project_id, 'application': {'subagent_version_details': entity['subagent_version_details']}}
    if not governed and reaches_platform_mcp(run, scanned):
        raise FetchRefused(NOT_AVAILABLE)
    with db.with_project_schema_session(run.project_id) as session:
        require_unchanged(checked, check_version(session, run, ref, application['version_id'], governed), entity)
    require_no_indirect_use(run, entity, checked.personal_toolkit_ids)
    return entity, scanned, checked


def with_secrets(run: AdmittedRun, entity: dict) -> dict:
    """The entity with its ``{{secret.*}}`` resolved where a toolkit or an agent reads them. Its own name and
    description are text for the model and stay as stored."""
    as_stored = {key: entity[key] for key in ('name', 'description', 'toolkit_name') if key in entity}
    return {**VaultClient(run.project_id).unsecret(entity), **as_stored}


def police_for_enforce(scanned: dict) -> None:
    """Enforce: an MCP toolkit reaches the platform with the run token only, as at dispatch (``admit_dispatch``)."""
    try:
        police_internal_mcp(scanned)
    except ForeignInternalMcp:
        raise FetchRefused(GOVERNANCE_REFUSED) from None


def record_audited_fetch(module, run: AdmittedRun, ref: str) -> None:
    """Audit only: the fetch resolved a credential that enforce would have refused (the would-deny event of admission)."""
    adm._record_deny(
        module, AUDIT_REASON, event_type='credential_acquired', would_deny=True, project_id=run.project_id,
        caller_ref=f'indexer_worker:{run.task_name}', user_ref=run.subject_ref, run_id=run.run_id,
        agent_binding_ref=run.binding_label, target_ref=ref,
    )


def fetch_capability(  # pylint: disable=R0913
    module, project_id=None, context_ref=None, caller=None, message_id=None, execution_generation=None, ref=None,
    capability_ticket=None, consent_fingerprint=None, **_ignored,
) -> dict:
    """Worker-bus handler: one discovered entity for the run's sender, or one fixed error code. Never raises."""
    try:
        kind, entity_id = parse_reference(ref)
        run = identified_run(module, project_id, context_ref, caller, message_id, execution_generation,
                             capability_ticket)
        if not is_capability_discovery_enabled(run.project_id):
            raise FetchRefused(NOT_AVAILABLE)
        governed = is_governed(module)
        if kind == KIND_TOOLKIT:
            entity, scanned, checked = fetch_toolkit(module, run, entity_id, governed, consent_fingerprint)
        else:
            entity, scanned, checked = fetch_application(run, kind, entity_id, governed, consent_fingerprint)
        free_form_secret = has_free_form_secret(module, scanned)
        if governed and free_form_secret:
            raise FetchRefused(GOVERNANCE_REFUSED)
        if governed:
            police_for_enforce(scanned)
        entity = with_secrets(run, entity)
    except FetchRefused as refused:
        log.info('[Capabilities] A discovered entity was refused: %s', refused.code)
        return refusal(refused.code)
    except Exception as exc:  # pylint: disable=W0718
        log.error('[Capabilities] A discovered entity could not be fetched (%s)', type(exc).__name__)
        return refusal(NOT_AVAILABLE)
    if (checked.credentialed or free_form_secret) and is_auditing(module):
        record_audited_fetch(module, run, ref)
    return {'ok': True, 'kind': kind, 'entity': entity,
            **({'consent_fingerprint': checked.consent} if checked.consent else {})}
