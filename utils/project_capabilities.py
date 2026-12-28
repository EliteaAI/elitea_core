"""Automatic discovery of a project's agents, pipelines and toolkits in model chats (#6748, ADR revision 4, step 1).

Per model-chat turn, core builds the registry the sender may use and passes it as ``project_capabilities``. A platform
setting makes the feature available and a per-project ``capability_discovery`` record turns it off for one project;
with either off nothing is read and the payload is unchanged. The registry holds names, descriptions and references
only: no settings, credentials or instructions. Skills are never in it; the SDK takes them from ``project_skills``.
"""
import functools
import hashlib
import json
import re
import unicodedata
from itertools import zip_longest

from pydantic import BaseModel, ConfigDict, Field, StrictBool
from pylon.core.tools import log
from sqlalchemy import Text, and_, func, or_, select
from sqlalchemy.orm import load_only, selectinload
from tools import db, rpc_tools, this

from .admission import _identity_modes
from .authors import get_authors_data
from .discovery_checks import keep_discoverable_entries
from .discovery_switch import is_discovery_off
from .discovery_switch_store import off_version_ids
from .capability_discovery_switch import (
    SETTINGS_TYPE, is_capability_discovery_enabled, is_ranked_by_embeddings, one_switch_read_per_turn,
)
from .credential_decision import _declared_uses, _is_credential_dict, toolkit_secret_fields
from .credential_slots import has_free_form_secret
from .builder_keys import is_builder_enabled
from .internal_tools import is_internal_mcp_toolkit as matches_internal_mcp
from .mcp_config import is_mcp_exposure_enabled
from .capability_vectors import entry_hashes
from .folder_access import APPLICATION_ENTITY_TYPES, TOOLKIT_ENTITY_TYPES, build_folder_ids_exclusion_clause
from .governance import is_governed
from .internal_obo import INTERNAL_MCP_ORIGIN_NOT_ALLOWED, has_internal_mcp, inspect_internal_mcp
from .project_settings_access import is_own_personal_project
from .project_skills import one_folder_lookup_per_turn, restricted_folder_ids_for_readers
from .publish_utils import MAX_SUB_AGENT_VALIDATION_DEPTH, _walk_sub_agent_tree_in_session
from .subagent_prefetch import VERSION_DETAILS_PERMISSION, _denied_application_ids, has_project_permission
from .trace_step_writer import CREDENTIAL_CONSENT_META, DISCOVERED_REF_META, KIND_TOOL_CALL
from ..models.agent_identity import AgentIdentityBinding
from ..models.all import Application, ApplicationVariable, ApplicationVersion
from ..models.elitea_tools import EliteATool, EntityToolMapping
from ..models.enums.all import AgentTypes, ParticipantTypes, ToolEntityTypes
from ..models.message_group import ConversationMessageGroup
from ..models.message_trace_step import MessageTraceStep

OWNER = 'elitea_core'
PROJECT_CAPABILITIES_KEY = '_project_capabilities'
SENDER_KEY = 'sender_id'
TEXT_HASHES_KEY = 'text_hashes'
OFFER_KEY = 'offer'
# What Main keeps of a registry and the run never receives
SERVER_SIDE_KEYS = frozenset({SENDER_KEY, TEXT_HASHES_KEY, OFFER_KEY})
KIND_AGENT, KIND_PIPELINE, KIND_TOOLKIT = 'agent', 'pipeline', 'toolkit'
KINDS = (KIND_AGENT, KIND_PIPELINE, KIND_TOOLKIT)
APPLICATION_TOOLKIT_TYPE = 'application'
RUN_AGENT_TOOL, LOAD_TOOLKIT_TOOL, INVOKE_DISCOVERED_TOOL = 'run_agent', 'load_toolkit', 'invoke_discovered_tool'
TOOLKIT_DETAILS_PERMISSION = 'models.applications.tool.details'
# The child thread of a run_agent call parked for durable dispatch: <parent>:dispatch_<epoch>:<reference>:<call id>
PARKED_DISCOVERED_CHILD = re.compile(r':dispatch_[0-9a-f]+:(?:agent|pipeline):[1-9][0-9]*:')
PARKED_DISCOVERED_REFERENCE = re.compile(r':dispatch_[0-9a-f]+:((?:agent|pipeline):[1-9][0-9]*):')
# The list bounds and run limits every discovery turn carries (ADR D3)
LIMITS = {
    'list_max_entries': 60,
    'list_max_bytes': 16384,
    'run_agent_per_turn': 3,
    'run_agent_per_conversation': 12,
    'load_toolkit_per_turn': 3,
    'load_toolkit_per_conversation': 10,
}
LINE_BREAKS = frozenset('\n\r\t\v\f\x1c\x1d\x1e\x85  ')
INVISIBLE_CATEGORIES = frozenset({'Cc', 'Cf'})


class CapabilityDiscoveryProjectSettings(BaseModel):
    """The project's choice; the configurations plugin validates each write with this model."""

    model_config = ConfigDict(extra='forbid', json_schema_extra={'metadata': {
        'label': 'Capability discovery in chat', 'section': 'project_settings', 'type': SETTINGS_TYPE,
    }})

    enabled: StrictBool | None = Field(
        default=None,
        description='Use the platform default when unset. A project cannot override the platform master switch.',
    )


def _rpc():
    return rpc_tools.RpcMixin().rpc


def register_capability_discovery_settings_type() -> None:
    """Register the record type as owned by elitea_core, so only project admins change it; a failure is logged."""
    try:
        _rpc().timeout(5).configurations_register(
            type_name=SETTINGS_TYPE, section='project_settings', model=CapabilityDiscoveryProjectSettings,
            replace=True, managed_by=OWNER,
            manage_url='/api/v2/elitea_core/capability_discovery_settings/{mode}/{project_id}',
        )
    except Exception:  # pylint: disable=W0718
        log.exception('Could not register the %s configuration type; it stays unregistered', SETTINGS_TYPE)


def save_project_choice(project_id: int, enabled) -> dict:
    """Create or replace the project's record; a store error propagates."""
    data = CapabilityDiscoveryProjectSettings(enabled=enabled).model_dump()
    rpc = _rpc().timeout(5)
    config, created = rpc.configurations_create_if_not_exists(payload={
        'project_id': project_id, 'elitea_title': SETTINGS_TYPE, 'label': 'Capability discovery in chat',
        'type': SETTINGS_TYPE, 'data': data,
    }, owner=OWNER)
    if not created:
        rpc.configurations_update(project_id=project_id, config_id=config['id'], payload={'data': data}, owner=OWNER)
    return data


def one_folder_lookup_when_discovering(build_payload):
    """While a turn's payload is built its project's switch is read once. A model chat that discovers shares one
    folder lookup between its skills and its registry; any other turn reads the skill folders as it did before."""
    @functools.wraps(build_payload)
    def build(session, msg_group, predict_payload, *args, **kwargs):
        with one_switch_read_per_turn():
            if msg_group.sent_to.entity_name == ParticipantTypes.dummy \
                    and is_capability_discovery_enabled(predict_payload.project_id):
                with one_folder_lookup_per_turn():
                    return build_payload(session, msg_group, predict_payload, *args, **kwargs)
            return build_payload(session, msg_group, predict_payload, *args, **kwargs)
    return build


def clean_text(value) -> str:
    """One line of display text: line breaks become spaces, control, bidi and zero-width characters go."""
    spaced = ''.join(' ' if char in LINE_BREAKS else char for char in str(value or ''))
    return ''.join(char for char in spaced if unicodedata.category(char) not in INVISIBLE_CATEGORIES).strip()


def is_internal_resource(meta) -> bool:  # pylint: disable=W0613
    """The hook of the internal/system flag (#6751), which does not exist yet: nothing is excluded on that ground."""
    return False


def attached_entity_keys(participants, chat_project_id: int) -> set:
    """``(entity name, project id, id)`` of every agent, pipeline and toolkit attached to the conversation."""
    return {
        (str(participant.entity_name), str((participant.entity_meta or {}).get('project_id', chat_project_id)),
         str((participant.entity_meta or {}).get('id')))
        for participant in participants
        if participant.entity_name in (ParticipantTypes.application, ParticipantTypes.toolkit)
    }


def is_attached(attached: set, entity_name, project_id: int, entity_id: int) -> bool:
    return (str(entity_name), str(project_id), str(entity_id)) in attached


def tool_names_of(selected_tools, max_names: int = 50) -> list:
    names = [clean_text(name)[:64] for name in selected_tools or [] if isinstance(name, str)] \
        if isinstance(selected_tools, list) else []
    return list(dict.fromkeys(name for name in names if name))[:max_names]


def variables_of(variables, max_variables: int = 20) -> list:
    """``[{name, has_default}]`` of ``(name, value)`` pairs, in order."""
    return [{'name': clean_text(name), 'has_default': bool(value)} for name, value in variables][:max_variables]


def application_entry(application: dict, project_id: int, variables) -> dict:
    kind = application['kind']
    return {
        'ref': f"{kind}:{application['id']}", 'kind': kind, 'id': application['id'], 'project_id': project_id,
        'version_id': application['version_id'], 'name': clean_text(application['name'])[:128],
        'description': clean_text(application['description'])[:300], 'variables': variables_of(variables),
    }


def toolkit_entry(toolkit, project_id: int) -> dict:
    toolkit_type = clean_text(toolkit.type)
    return {
        'ref': f'{KIND_TOOLKIT}:{toolkit.id}', 'kind': KIND_TOOLKIT, 'id': toolkit.id, 'project_id': project_id,
        'name': clean_text(toolkit.name)[:128] or f'(unnamed {toolkit_type})',
        'description': clean_text(toolkit.description)[:300], 'toolkit_type': toolkit_type,
        'tool_names': tool_names_of(toolkit.selected_tools),
    }


def kind_of(agent_type) -> str:
    return KIND_PIPELINE if agent_type == AgentTypes.pipeline.value else KIND_AGENT


def is_internal_mcp_toolkit(toolkit_type, url, meta) -> bool:
    """By its own URL, or, without one, by the admin's pre-built URL for its type, as the expansion decides it (a
    user's local MCP server never is)."""
    return has_internal_mcp({'tools': [{'type': toolkit_type, 'settings': {'url': url}}]}) or \
        matches_internal_mcp({'type': toolkit_type or '', 'meta': meta, 'settings': {'url': url}})


def carries_credential(toolkit, project_id: int, user_id) -> bool:
    """Decided from stored settings only: a configuration reference, or a value in a field the schema marks secret."""
    declared = _declared_uses([(None, toolkit)], project_id, lambda tool_type: toolkit_secret_fields(tool_type, project_id, user_id))
    return bool(declared.get(str(toolkit.id)))


def toolkit_payload(toolkit) -> dict:
    """One stored toolkit in the shape the dispatch checks read."""
    return {'tools': [{'type': toolkit.type, 'settings': toolkit.settings if isinstance(toolkit.settings, dict) else {}}]}


def is_foreign_internal_mcp(toolkit) -> bool:
    return INTERNAL_MCP_ORIGIN_NOT_ALLOWED in inspect_internal_mcp(toolkit_payload(toolkit))


def refused_under_enforce(toolkit, project_id: int, user_id) -> bool:
    """What the fetch refuses under enforce, decided from stored settings: a credential, a free-form ``{{secret.*}}``
    (``has_free_form_secret``) or an internal-shaped MCP toolkit on another origin (``police_internal_mcp``)."""
    return (carries_credential(toolkit, project_id, user_id) or is_foreign_internal_mcp(toolkit)
            or has_free_form_secret(this.module, toolkit_payload(toolkit)))


def personal_credential_titles(settings: dict) -> list:
    """Titles of the credential references that resolve in the personal project of whoever runs the toolkit."""
    return [clean_text(value.get('elitea_title'))[:128] or '(untitled)' for _field, value in sorted(settings.items())
            if _is_credential_dict(value) and value.get('private')]


def punycode(host: str) -> str:
    """A host in ASCII, so that a look-alike letter cannot pass for another host."""
    if host.isascii():
        return host
    try:
        return host.encode('idna').decode('ascii')
    except UnicodeError:
        return host.encode('ascii', 'backslashreplace').decode('ascii')


def shortened(text: str, limit: int) -> str:
    return text if len(text) <= limit else f'{text[:limit]}… (+{len(text) - limit})'


def shown_query(query: str) -> str:
    """A query string with the values of secret-looking names hidden; every other value is where the toolkit points."""
    return re.sub(r'(?i)((?:^|[&;])[^=&;#]*(?:token|key|secret|password|passwd|pwd|sig|auth|code)[^=&;#]*=)[^&;#]*',
                  r'\1…', query)


def is_address(value) -> bool:
    """Whether a setting value reads as a URL, a dotted host name or an IP address, whatever its key is called."""
    return isinstance(value, str) and re.fullmatch(
        r'\s*(?:[a-z][a-z0-9+.-]*://\S+|(?:[^\s./:@]+\.)+[^\s./:@]+(?::\d+)?(?:[/?#]\S*)?)\s*', value, re.IGNORECASE,
    ) is not None


def shown_destination(value) -> str:
    """A setting value as the consent card shows it. An address keeps its scheme, host and port in full, with the
    host in ASCII and no user info, and only what follows the host is shortened; any other text is cut at 200."""
    text = re.sub(r'(?<=://)[^/@\s]*@', '', clean_text(value))
    if not is_address(text):
        return shortened(text, 200)
    scheme = re.match(r'(?:[a-z][a-z0-9+.-]*://)?', text, re.IGNORECASE).group(0)
    rest = text[len(scheme):]
    authority = re.match(r'[^/?#]*', rest).group(0)
    host, colon, port = authority.rpartition(':')
    if not colon or not port.isdigit():
        host, colon, port = authority, '', ''
    path, question_mark, query = rest[len(authority):].partition('?')
    return (scheme + shortened(punycode(host), 253) + colon + port
            + shortened(path + question_mark + shown_query(query), 120))


def toolkit_destinations(settings: dict, secret_fields) -> tuple:
    """``([{key, value}], how many there are)`` of the toolkit's own address-like settings: those named like an
    address and those whose value reads as one. A value is shown as stored, a whole ``{{secret.name}}`` as the
    secret's name, a structured value without its content. A secret field and a credential are never shown."""
    destinations = []
    for key, value in sorted(settings.items()):
        if key in secret_fields or isinstance(value, bool) or value in (None, '', [], {}) or _is_credential_dict(value):
            continue
        named_like_an_address = any(part in key.lower() for part in (
            'url', 'uri', 'host', 'server', 'endpoint', 'site', 'domain', 'organization', 'database', 'port', 'tenant',
            'region', 'spec', 'schema', 'address', 'instance', 'workspace', 'bucket', 'api_base', 'base_path', 'header'))
        if not named_like_an_address and not is_address(value):
            continue
        project_secret = re.fullmatch(r'\{\{\s*secret\.([^{}\s]+)\s*\}\}', value.strip()) if isinstance(value, str) else None
        if project_secret:
            shown = f'(from project secret {clean_text(project_secret.group(1))[:64]})'
        else:
            shown = shown_destination(value) if isinstance(value, (str, int, float)) else '(set on the toolkit)'
        destinations.append({'key': clean_text(key)[:64], 'value': shown})
    return destinations[:10], len(destinations)


def settings_fingerprint(toolkit_type, settings: dict, secret_fields) -> str:
    """sha256 over the toolkit's type and stored settings; the value of a secret field is left out, so the digest
    cannot be used to guess it."""
    hashed = {key: None if key in secret_fields else value for key, value in settings.items()}
    return hashlib.sha256(
        json.dumps([toolkit_type, hashed], sort_keys=True, ensure_ascii=False, default=str).encode('utf-8')
    ).hexdigest()


def personal_credential_use(toolkit, project_id: int, user_id):
    """What a toolkit's stored settings say about running it on the runner's own credential: its author, the
    credential titles, where its own settings point and a fingerprint of those settings. None without a personal
    credential reference."""
    settings = toolkit.settings if isinstance(toolkit.settings, dict) else {}
    titles = personal_credential_titles(settings)
    if not titles:
        return None
    secret_fields = frozenset(toolkit_secret_fields(toolkit.type, project_id, user_id))
    toolkit_type = clean_text(toolkit.type)
    destinations, destinations_total = toolkit_destinations(settings, secret_fields)
    return {
        'ref': f'{KIND_TOOLKIT}:{toolkit.id}', 'name': clean_text(toolkit.name)[:128] or f'(unnamed {toolkit_type})',
        'toolkit_type': toolkit_type, 'author_id': toolkit.author_id, 'credentials': titles,
        'destinations': destinations, 'destinations_total': destinations_total,
        'fingerprint': settings_fingerprint(toolkit.type, settings, secret_fields),
    }


def author_names(author_ids) -> dict:
    """``{user id: display name}``; a failed lookup names nobody."""
    try:
        authors = get_authors_data(sorted(author_ids)) if author_ids else []
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] Toolkit authors could not be read (%s)', type(exc).__name__)
        return {}
    return {author.get('id'): clean_text(author.get('name') or author.get('email'))[:128] for author in authors}


def own_toolkits_exempt(project_id: int, sender_id) -> bool:
    """Whether the sender's own toolkits run without consent here: only in their personal project, where no one else
    can edit them. Elitea records no last editor, so in any other project another member may have changed one."""
    return is_own_personal_project(project_id, sender_id)


def consent_of(uses: list, sender_id, names: dict, approved: set, ref: str, version_id=None, own_tree=False):  # pylint: disable=R0913
    """The ``consent`` of one entry: the toolkits that would run on the sender's personal credential, one fingerprint
    over them and the sender, and whether that sender already approved exactly that in this conversation. The
    sender's own toolkits are left out only when ``own_tree`` is on. None when there is none to ask about."""
    asked = sorted((use for use in uses if not own_tree or use['author_id'] != sender_id), key=lambda use: use['ref'])
    if not asked:
        return None
    fingerprint = hashlib.sha256(json.dumps(
        [sender_id, version_id, [[use['ref'], use['fingerprint']] for use in asked]]).encode('utf-8')).hexdigest()
    return {
        'fingerprint': fingerprint, 'approved': (ref, fingerprint) in approved,
        'toolkits': [{
            'ref': use['ref'], 'name': use['name'], 'toolkit_type': use['toolkit_type'],
            'author': names.get(use['author_id']) or 'another member', 'own': use['author_id'] == sender_id,
            'credentials': use['credentials'],
            'destinations': use['destinations'], 'destinations_total': use['destinations_total'],
        } for use in asked][:10],
        'toolkits_total': len(asked),
    }


def with_personal_credentials(  # pylint: disable=R0913
    entry: dict, uses: list, sender_id, names: dict, approved: set, version_id=None, own_tree=False,
) -> dict:
    """The entry marked as running on the sender's personal credential, with the consent it needs first."""
    if not uses:
        return entry
    consent = consent_of(uses, sender_id, names, approved, entry['ref'], version_id, own_tree)
    return {**entry, 'personal_credential': True, **({'consent': consent} if consent else {})}


def read_version_authors(session, version_ids) -> dict:
    """``{version id: author id}``."""
    return dict(session.execute(
        select(ApplicationVersion.id, ApplicationVersion.author_id).where(ApplicationVersion.id.in_(version_ids))
    ).all())


def own_version_ids(session, sender_id, trees: dict) -> set:
    """The versions whose whole tree, themselves included, the sender wrote."""
    authors = read_version_authors(session, sorted(set(trees).union(*trees.values()))) if trees else {}
    return {version_id for version_id, tree in trees.items()
            if all(authors.get(member) == sender_id for member in {version_id, *tree})}


def version_personal_credential_uses(session, project_id: int, user_id, trees: dict) -> dict:
    """``{version id: uses}`` of the toolkits of each version and of its sub-agents."""
    by_version = {}
    for row in read_version_personal_toolkits(session, sorted(set(trees).union(*trees.values()))) if trees else []:
        use = personal_credential_use(row, project_id, user_id)
        if use:
            by_version.setdefault(row.entity_version_id, {})[use['ref']] = use
    return {version_id: list({ref: use for member in sorted({version_id, *tree})
                              for ref, use in by_version.get(member, {}).items()}.values())
            for version_id, tree in trees.items()}


def approved_consents(steps) -> set:
    """``(reference, fingerprint)`` of every consent given in this conversation: the SDK stamps the fingerprint on a
    discovery call it ran after the person the run was dispatched for approved it. A fingerprint names its sender,
    so one member's approval is never another's."""
    return {
        (reference_of(step), step.credential_consent) for step in steps
        if step.kind == KIND_TOOL_CALL and step.parent_agent_name is None and not step.child_thread_id
        and step.tool_name in (RUN_AGENT_TOOL, LOAD_TOOLKIT_TOOL, INVOKE_DISCOVERED_TOOL) and step.credential_consent
    }


def subtree_version_ids(walked) -> set:
    return {version_id for node in walked for version_id in (node.version_id, *subtree_version_ids(node.children))}


def drop_order(entries: list) -> list:
    """Entries in the order they are dropped: the highest id of each kind in turn (round-robin by kind)."""
    by_kind = {kind: sorted((e for e in entries if e['kind'] == kind), key=lambda e: e['id'], reverse=True) for kind in KINDS}
    return [entry for group in zip_longest(*by_kind.values()) for entry in group if entry is not None]


def serialised_size(value) -> int:
    return len(json.dumps(value, ensure_ascii=False).encode('utf-8'))


def without_dropped(entries: list, dropped: list) -> list:
    dropped_refs = {entry['ref'] for entry in dropped}
    return [entry for entry in entries if entry['ref'] not in dropped_refs]


def fit_registry(capabilities: dict, project_id: int, max_entries: int = 2000, max_bytes: int = 256 * 1024) -> dict:
    """Apply the entry cap, then the payload cap: 10 tool names, then 160-character descriptions, then drop entries."""
    entries = capabilities['entries']
    over_cap = drop_order(entries)[:max(len(entries) - max_entries, 0)]
    entries = without_dropped(entries, over_cap)
    fitted = {**capabilities, 'entries': entries}
    shortened_tools = shortened_descriptions = 0
    if serialised_size(fitted) > max_bytes:
        shortened_tools = sum(len(entry.get('tool_names') or []) > 10 for entry in entries)
        entries = [{**entry, 'tool_names': entry['tool_names'][:10]} if 'tool_names' in entry else entry for entry in entries]
        fitted = {**capabilities, 'entries': entries}
    if serialised_size(fitted) > max_bytes:
        shortened_descriptions = sum(len(entry['description']) > 160 for entry in entries)
        entries = [{**entry, 'description': entry['description'][:160]} for entry in entries]
        fitted = {**capabilities, 'entries': entries}
    over_size, size = [], serialised_size(fitted)
    for entry in drop_order(entries):
        if size <= max_bytes:
            break
        over_size.append(entry)
        size -= serialised_size(entry) + len(', ')
    entries = without_dropped(entries, over_size)
    truncated = bool(over_cap or shortened_tools or shortened_descriptions or over_size)
    if truncated:
        log.info('[Capabilities] Registry of project %s cut: %d entries over the entry cap, %d toolkits to 10 tool '
                 'names, %d descriptions to 160 characters, %d entries over %d bytes; %d entries kept',
                 project_id, len(over_cap), shortened_tools, shortened_descriptions, len(over_size), max_bytes, len(entries))
    return {**capabilities, 'entries': entries, 'truncated': truncated or capabilities['truncated']}


def folder_filter(entity_types, id_column, restricted_folder_ids):
    clause = build_folder_ids_exclusion_clause(entity_types, id_column, restricted_folder_ids)
    if restricted_folder_ids and clause is None:
        raise RuntimeError('No folder filter for restricted folders; the social model lookup failed')
    return clause


def applications_query(session, restricted_folder_ids):
    """The project's agents and pipelines outside restricted folders, with their versions."""
    query = session.query(Application).options(
        load_only(Application.id, Application.name, Application.description, Application.meta),
        selectinload(Application.versions).load_only(
            ApplicationVersion.id, ApplicationVersion.application_id, ApplicationVersion.name, ApplicationVersion.agent_type,
        ),
    )
    clause = folder_filter(APPLICATION_ENTITY_TYPES, Application.id, restricted_folder_ids)
    return query if clause is None else query.filter(clause)


def default_application(application):
    """The application with its default version, or None when it has none."""
    version = application.get_default_version()
    return None if version is None else {
        'id': application.id, 'name': application.name, 'description': application.description,
        'version_id': version.id, 'kind': kind_of(version.agent_type),
    }


def fully_accessible(applications: dict, project_id: int, user_id) -> dict:
    """The applications whose folder the sender reaches with full access: the sub-agent prefetch, which ``run_agent``
    is fetched through, skips a read-only one as it skips a hidden one."""
    denied = _denied_application_ids(project_id, sorted({application['id'] for application in applications.values()}), user_id)
    return {version_id: application for version_id, application in applications.items() if application['id'] not in denied}


def read_default_applications(session, project_id: int, restricted_folder_ids, attached: set) -> dict:
    """``{default version id: application}`` of the project's agents and pipelines that are not attached and whose
    default version is not held back."""
    applications = {}
    for application in applications_query(session, restricted_folder_ids).order_by(Application.id).all():
        if is_attached(attached, ParticipantTypes.application, project_id, application.id) or is_internal_resource(application.meta):
            continue
        found = default_application(application)
        if found is not None:
            applications[found['version_id']] = found
    held_back = off_version_ids(session, list(applications))
    return {version_id: application for version_id, application in applications.items() if version_id not in held_back}


def container_version_ids(session, version_ids) -> set:
    """The versions among these that have an application-type tool (only those have a sub-agent tree to walk)."""
    return set(session.execute(
        select(EntityToolMapping.entity_version_id)
        .join(EliteATool, EliteATool.id == EntityToolMapping.tool_id)
        .where(EntityToolMapping.entity_type == ToolEntityTypes.agent.value,
               EntityToolMapping.entity_version_id.in_(version_ids),
               EliteATool.type == APPLICATION_TOOLKIT_TYPE)
        .distinct()
    ).scalars().all())


def walk_sub_agent_trees(session, project_id: int, version_ids) -> dict:
    """``{version id: sub-agent version ids}`` of the versions whose tree is valid at tier 2; any error leaves one out."""
    cache, trees = {}, {}
    for version_id in sorted(version_ids):
        try:
            _, walked = _walk_sub_agent_tree_in_session(
                project_id, version_id, session, max_depth=MAX_SUB_AGENT_VALIDATION_DEPTH, start_depth=2,
                enforce_constraints=True, cache=cache,
            )
        except Exception as exc:  # pylint: disable=W0718
            log.info('[Capabilities] Agent version %s left out of the registry: %s', version_id, type(exc).__name__)
            session.rollback()
            cache.clear()
            continue
        trees[version_id] = subtree_version_ids(walked)
    return trees


def bound_version_ids(session, project_id: int, version_ids) -> set:
    """The versions with an active identity binding in a mode that admits runs."""
    return set(session.execute(
        select(AgentIdentityBinding.version_id).where(
            AgentIdentityBinding.project_id == project_id,
            AgentIdentityBinding.version_id.in_(version_ids),
            AgentIdentityBinding.state == 'active',
            AgentIdentityBinding.identity_mode.in_(_identity_modes(this.module.admission_settings)),
        )
    ).scalars().all())


def read_version_toolkits(session, version_ids) -> list:
    """``(entity_version_id, id, type, settings)`` of the toolkits of these versions, sub-agent links left out."""
    return session.execute(
        select(EntityToolMapping.entity_version_id, EliteATool.id, EliteATool.type, EliteATool.settings)
        .join(EliteATool, EliteATool.id == EntityToolMapping.tool_id)
        .where(EntityToolMapping.entity_type == ToolEntityTypes.agent.value,
               EntityToolMapping.entity_version_id.in_(version_ids),
               EliteATool.type != APPLICATION_TOOLKIT_TYPE)
    ).all()


def mentions_private_credential():
    """A cheap SQL test for settings that can hold a personal credential reference; the rows are decided in Python."""
    return EliteATool.settings.cast(Text).contains('"private":')


def read_version_personal_toolkits(session, version_ids) -> list:
    """``(entity_version_id, id, type, name, author_id, settings)`` of the toolkits of these versions whose settings
    mention a private credential."""
    return session.execute(
        select(EntityToolMapping.entity_version_id, EliteATool.id, EliteATool.type, EliteATool.name,
               EliteATool.author_id, EliteATool.settings)
        .join(EliteATool, EliteATool.id == EntityToolMapping.tool_id)
        .where(EntityToolMapping.entity_type == ToolEntityTypes.agent.value,
               EntityToolMapping.entity_version_id.in_(version_ids),
               EliteATool.type != APPLICATION_TOOLKIT_TYPE, mentions_private_credential())
    ).all()


def read_personal_toolkits(session, toolkit_ids) -> list:
    """``(id, type, name, author_id, settings)`` of these toolkits whose settings mention a private credential."""
    return session.execute(
        select(EliteATool.id, EliteATool.type, EliteATool.name, EliteATool.author_id, EliteATool.settings)
        .where(EliteATool.id.in_(toolkit_ids), mentions_private_credential())
    ).all()


def credentialed_version_ids(session, project_id: int, user_id, version_ids) -> set:
    """The versions that have a toolkit carrying a credential."""
    return {row.entity_version_id for row in read_version_toolkits(session, version_ids)
            if carries_credential(row, project_id, user_id)}


def refused_version_ids(session, project_id: int, user_id, version_ids) -> set:
    """The versions that have a toolkit enforce mode refuses."""
    return {row.entity_version_id for row in read_version_toolkits(session, version_ids)
            if refused_under_enforce(row, project_id, user_id)}


def read_version_variables(session, version_ids) -> dict:
    """``{version id: [(name, value)]}`` in creation order."""
    variables = {}
    for version_id, name, value in session.execute(
        select(ApplicationVariable.application_version_id, ApplicationVariable.name, ApplicationVariable.value)
        .where(ApplicationVariable.application_version_id.in_(version_ids))
        .order_by(ApplicationVariable.id)
    ).all():
        variables.setdefault(version_id, []).append((name, value))
    return variables


def nesting_valid_trees(session, project_id: int, version_ids) -> dict:
    """``{version id: sub-agent version ids}`` of these versions that pass the nesting rule at tier 2."""
    containers = container_version_ids(session, list(version_ids)) if version_ids else set()
    trees = walk_sub_agent_trees(session, project_id, containers)
    return {version_id: trees.get(version_id, set()) for version_id in version_ids
            if version_id not in containers or version_id in trees}


def governance_admitted(session, project_id: int, user_id, usable: dict) -> dict:
    """The versions enforce mode keeps: bound, and no toolkit it refuses in the version or any of its sub-agents."""
    bound = bound_version_ids(session, project_id, list(usable))
    refused = refused_version_ids(session, project_id, user_id, sorted(set(usable).union(*usable.values())))
    return {version_id: tree for version_id, tree in usable.items()
            if version_id in bound and not ({version_id} | tree) & refused}


def builder_version_ids(session, version_ids) -> set:
    """The versions with the builder on."""
    return {version_id for version_id, internal_tools in session.execute(
        select(ApplicationVersion.id, ApplicationVersion.meta['internal_tools'])
        .where(ApplicationVersion.id.in_(version_ids))
    ).all() if is_builder_enabled(internal_tools)}


def read_version_mcp_urls(session, version_ids) -> list:
    """``(entity_version_id, type, url, meta)`` of the MCP toolkits of these versions."""
    return session.execute(
        select(EntityToolMapping.entity_version_id, EliteATool.type, EliteATool.settings['url'].label('url'),
               EliteATool.meta)
        .join(EliteATool, EliteATool.id == EntityToolMapping.tool_id)
        .where(EntityToolMapping.entity_type == ToolEntityTypes.agent.value,
               EntityToolMapping.entity_version_id.in_(version_ids), EliteATool.type.like('mcp%'))
    ).all()


def platform_mcp_version_ids(session, version_ids, with_builder: bool) -> set:
    """The versions that reach the platform's own MCP: a stored internal MCP toolkit, and, ``with_builder``, the
    builder while the deployment exposes MCP (the expansion adds the builder's toolkits only then)."""
    stored = {row.entity_version_id for row in read_version_mcp_urls(session, version_ids)
              if is_internal_mcp_toolkit(row.type, row.url, row.meta)}
    if not with_builder or not is_mcp_exposure_enabled():
        return stored
    return stored | builder_version_ids(session, version_ids)


def without_platform_mcp(session, usable: dict) -> dict:
    """Outside enforce the platform's own MCP carries the sender's token, so an agent that reaches it anywhere in its
    tree is attached, not discovered (the fetch refuses it too). The builder does not count: the fetch serves such an
    agent without the toolkits the builder adds."""
    reaching = platform_mcp_version_ids(session, sorted(set(usable).union(*usable.values())), with_builder=False)
    return {version_id: tree for version_id, tree in usable.items() if not ({version_id} | tree) & reaching}


def read_application_entries(  # pylint: disable=R0913
    session, project_id: int, user_id, restricted_folder_ids, attached: set, governed: bool, approved: set,
    own_exempt: bool,
) -> list:
    if not has_project_permission(project_id, user_id, VERSION_DETAILS_PERMISSION):
        return []
    applications = fully_accessible(
        read_default_applications(session, project_id, restricted_folder_ids, attached), project_id, user_id)
    usable = nesting_valid_trees(session, project_id, list(applications))
    if governed and usable:
        usable = governance_admitted(session, project_id, user_id, usable)
    elif usable:
        usable = without_platform_mcp(session, usable)
    variables = read_version_variables(session, list(usable)) if usable else {}
    uses = version_personal_credential_uses(session, project_id, user_id, usable)
    own = own_version_ids(session, user_id, {
        version_id: usable[version_id] for version_id in uses if uses[version_id]}) if own_exempt else set()
    names = author_names({use['author_id'] for found in uses.values() for use in found})
    return [with_personal_credentials(
        application_entry(applications[version_id], project_id, variables.get(version_id, [])),
        uses.get(version_id, []), user_id, names, approved, version_id, version_id in own,
    ) for version_id in sorted(usable, key=lambda vid: applications[vid]['id'])]


def toolkit_rows_query(session, restricted_folder_ids):
    """The project's toolkits outside restricted folders, with the two settings paths the registry reads."""
    query = session.query(
        EliteATool.id, EliteATool.type, EliteATool.name, EliteATool.description, EliteATool.meta,
        EliteATool.settings['selected_tools'].label('selected_tools'), EliteATool.settings['url'].label('url'),
    ).filter(EliteATool.type != APPLICATION_TOOLKIT_TYPE)
    clause = folder_filter(TOOLKIT_ENTITY_TYPES, EliteATool.id, restricted_folder_ids)
    return query if clause is None else query.filter(clause)


def read_toolkit_rows(session, restricted_folder_ids) -> list:
    return toolkit_rows_query(session, restricted_folder_ids).order_by(EliteATool.id).all()


def read_toolkit_settings(session, toolkit_ids) -> list:
    """``(id, type, settings)`` of these toolkits."""
    return session.execute(
        select(EliteATool.id, EliteATool.type, EliteATool.settings).where(EliteATool.id.in_(toolkit_ids))
    ).all()


def read_toolkit_entries(  # pylint: disable=R0913
    session, project_id: int, user_id, restricted_folder_ids, attached: set, governed: bool, approved: set,
    own_exempt: bool,
) -> list:
    if not has_project_permission(project_id, user_id, TOOLKIT_DETAILS_PERMISSION):
        return []
    toolkits = [
        toolkit for toolkit in read_toolkit_rows(session, restricted_folder_ids)
        if not is_attached(attached, ParticipantTypes.toolkit, project_id, toolkit.id)
        and not is_internal_resource(toolkit.meta) and not is_discovery_off(toolkit.meta)
        and not is_internal_mcp_toolkit(toolkit.type, toolkit.url, toolkit.meta)
    ]
    if governed and toolkits:
        refused = {
            row.id for row in read_toolkit_settings(session, [toolkit.id for toolkit in toolkits])
            if refused_under_enforce(row, project_id, user_id)
        }
        toolkits = [toolkit for toolkit in toolkits if toolkit.id not in refused]
    uses = {row.id: personal_credential_use(row, project_id, user_id)
            for row in read_personal_toolkits(session, [toolkit.id for toolkit in toolkits])} if toolkits else {}
    names = author_names({use['author_id'] for use in uses.values() if use} - {user_id})
    return [with_personal_credentials(
        toolkit_entry(toolkit, project_id), [use for use in [uses.get(toolkit.id)] if use], user_id, names, approved,
        own_tree=own_exempt,
    ) for toolkit in toolkits]


def loaded_toolkit_header(ref: str) -> str:
    """The leading words of the SDK's ``LOAD_TOOLKIT_SUCCESS_HEADER`` for a reference."""
    # Mirrored, not imported: the plugin's CI has no SDK. The SDK pins these words in a test of its own
    return f'Toolkit {ref} is loaded.'


def is_parked_discovered_child(child_thread_id) -> bool:
    return isinstance(child_thread_id, str) and PARKED_DISCOVERED_CHILD.search(child_thread_id) is not None


def read_capability_call_steps(session, conversation_id: int) -> list:
    """The conversation's stored steps that can record a ``run_agent`` or ``load_toolkit`` call of the chat's own model,
    each with the question its answer replies to: top-level calls of the two tools, and the steps of parked children
    (a parked call runs as a child task, so the parent stores no step of its own for it)."""
    step = MessageTraceStep
    child_thread_id = func.coalesce(step.attrs['child_thread_id'].astext,
                                    step.attrs[('metadata', 'child_thread_id')].astext)
    top_level_call = and_(step.kind == KIND_TOOL_CALL, step.parent_agent_name.is_(None),
                          step.tool_name.in_([RUN_AGENT_TOOL, LOAD_TOOLKIT_TOOL, INVOKE_DISCOVERED_TOOL]))
    return session.execute(
        select(
            ConversationMessageGroup.reply_to_id.label('question_id'), step.kind, step.tool_name,
            step.parent_agent_name, step.is_error, step.tool_inputs['ref'].astext.label('inputs_ref'),
            step.attrs[('metadata', DISCOVERED_REF_META)].astext.label('discovered_ref'),
            step.attrs[('metadata', 'toolkit_type')].astext.label('toolkit_type'),
            # The header is all the count reads of a result; a long tool listing need not leave the database
            func.left(step.tool_output, 128).label('output_head'), child_thread_id.label('child_thread_id'),
            step.attrs[('metadata', CREDENTIAL_CONSENT_META)].astext.label('credential_consent'),
        )
        .join(ConversationMessageGroup, step.message_group_id == ConversationMessageGroup.id)
        .where(ConversationMessageGroup.conversation_id == conversation_id,
               or_(top_level_call, child_thread_id.contains(':dispatch_')))
    ).all()


def reference_of(step) -> str:
    """The reference a discovery call was made for. An accepted ``run_agent`` call runs the agent with the agent's
    own arguments, so the SDK stamps its reference on the step; the other calls carry it as their ``ref`` argument."""
    return (step.discovered_ref or step.inputs_ref or '').strip()


def started_an_agent(step) -> bool:
    """Whether a ``run_agent`` step ran an agent, failed or not: a call refused before anything started is recorded
    under the SDK's refusing tool."""
    # Mirrored, not imported: the SDK's RunAgentTool, which only refuses, is of toolkit type ``internal``; an agent
    # that ran is recorded as ``application``. The SDK sets both, never the agent's author
    return step.tool_name == RUN_AGENT_TOOL and step.toolkit_type != 'internal'


def count_capability_calls(steps, question_id) -> dict:
    """Conversation totals before the turn answering ``question_id`` (a resumed turn's own calls are the SDK's to
    count): ``run_agent`` calls that started an agent, in-process or parked, whether or not it failed, and the
    distinct references whose ``load_toolkit`` result starts with the SDK's success header. A parked child's steps
    can lack a parent agent name, so only steps outside any child thread are the chat model's own calls."""
    earlier = [step for step in steps if step.question_id != question_id]
    calls = [step for step in earlier if step.kind == KIND_TOOL_CALL and step.parent_agent_name is None
             and not step.child_thread_id]
    loaded = {
        reference_of(step) for step in calls if step.tool_name == LOAD_TOOLKIT_TOOL and not step.is_error
        and (step.output_head or '').startswith(loaded_toolkit_header(reference_of(step)))
    }
    parked = {step.child_thread_id for step in earlier if is_parked_discovered_child(step.child_thread_id)}
    return {'run_agent': sum(started_an_agent(step) for step in calls) + len(parked),
            'loaded_toolkits': len(loaded)}


def read_used_references(steps) -> set:
    """The references the conversation's own model already ran or loaded: those of its top-level discovery calls, and
    the agents and pipelines of its parked calls, which are recorded only in their child's thread id."""
    used = {reference_of(step) for step in steps
            if step.kind == KIND_TOOL_CALL and step.parent_agent_name is None and not step.child_thread_id}
    for step in steps:
        parked = PARKED_DISCOVERED_REFERENCE.search(step.child_thread_id or '') if isinstance(step.child_thread_id, str) else None
        if parked:
            used.add(parked.group(1))
    return used - {''}


def build_project_capabilities(project_id: int, sender_id, conversation, question_id) -> dict:
    """The ``project_capabilities`` of a model-chat turn; a registry that cannot be read is empty (fail closed)."""
    capabilities = {
        'entries': [], 'settings': dict(LIMITS),
        'counts': {'run_agent': 0, 'loaded_toolkits': 0}, 'truncated': False, SENDER_KEY: sender_id,
    }
    try:
        restricted_folder_ids = restricted_folder_ids_for_readers(
            project_id, sender_id, conversation, [*APPLICATION_ENTITY_TYPES, *TOOLKIT_ENTITY_TYPES],
        )
        attached = attached_entity_keys(conversation.participants, project_id)
        governed = is_governed(this.module)
        with db.with_project_schema_session(project_id) as session:
            steps = read_capability_call_steps(session, conversation.id)
            counts = count_capability_calls(steps, question_id)
            approved = approved_consents(steps)
            own_exempt = own_toolkits_exempt(project_id, sender_id)
            entries = [
                *read_application_entries(session, project_id, sender_id, restricted_folder_ids, attached, governed,
                                          approved, own_exempt),
                *read_toolkit_entries(session, project_id, sender_id, restricted_folder_ids, attached, governed,
                                      approved, own_exempt),
            ]
    except Exception:  # pylint: disable=W0718
        log.exception('[Capabilities] Registry of project %s unavailable this turn', project_id)
        return capabilities
    # Before the registry is cut to size, so an entry the check leaves out never takes a kept one's place
    entries = keep_discoverable_entries(project_id, entries, read_used_references(steps))
    fitted = fit_registry({**capabilities, 'entries': entries, 'counts': counts}, project_id)
    if is_ranked_by_embeddings():
        # Hashed before the registry is shortened to fit, so a large project's vectors match their entities
        offered = {entry['ref'] for entry in fitted['entries']}
        fitted[TEXT_HASHES_KEY] = {ref: hashed for ref, hashed in entry_hashes(entries).items() if ref in offered}
    return fitted


def add_project_capabilities(result: dict, project_id: int, sender_id, conversation, question_id) -> None:
    """Put the registry of the turn answering ``question_id`` on its payload when discovery is on; nothing at all
    when it is off. ``sender_id`` is the person the run is dispatched for."""
    if is_capability_discovery_enabled(project_id):
        result[PROJECT_CAPABILITIES_KEY] = build_project_capabilities(project_id, sender_id, conversation, question_id)


def pop_project_capabilities(payload: dict) -> dict:
    return {'project_capabilities': payload.pop(PROJECT_CAPABILITIES_KEY)} if PROJECT_CAPABILITIES_KEY in payload else {}


def is_built_for(project_capabilities: dict, run_user_id) -> bool:
    return run_user_id is not None and project_capabilities.get(SENDER_KEY) == run_user_id


def registry_of(project_capabilities: dict, run_user_id) -> dict:
    """The registry as the run receives it: without the sender it was built for, and with no entries when that is
    not the person the run is dispatched for (their approvals and access are not this person's)."""
    registry = {key: value for key, value in project_capabilities.items() if key not in SERVER_SIDE_KEYS}
    if is_built_for(project_capabilities, run_user_id):
        return registry
    log.warning('[Capabilities] A registry built for another sender was emptied')
    return {**registry, 'entries': [], 'truncated': False}


def ranking_offer_of(project_capabilities: dict, run_user_id):
    """The ranking offer of a registry, for the sender it was built for only."""
    return project_capabilities.get(OFFER_KEY) if is_built_for(project_capabilities, run_user_id) else None
