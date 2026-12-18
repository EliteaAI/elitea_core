"""#6748 - the per-turn registry of a project's agents, pipelines and toolkits for model chats (ADR rev. 4, step 1).

Loads the real ``utils/project_capabilities.py`` with the real nesting walk (``publish_utils``), credential check
(``credential_decision``) and internal MCP recogniser (``internal_obo``); models are predicate columns over in-memory
rows, so the folder, type and attachment filters run as written.
"""
import ast
import contextlib
import importlib.util
import json
import pathlib
import sys
import types

import pytest

PACKAGE = 'plugins.elitea_core'
PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[3]
CHAT_PROJECT_ID = 2
SENDER_ID = 5
AUTHOR_ID = 8
QUESTION_ID = 300
VIEW_PERMISSIONS = frozenset({'models.applications.tool.details', 'models.applications.version.details'})


class Predicate:
    def __init__(self, test):
        self.test = test

    def __invert__(self):
        return Predicate(lambda row: not self.test(row))


class Col:
    __hash__ = object.__hash__

    def __init__(self, name):
        self.name = name

    def __eq__(self, other):
        return Predicate(lambda row: getattr(row, self.name) == other)

    def __ne__(self, other):
        return Predicate(lambda row: getattr(row, self.name) != other)

    def in_(self, values):
        return Predicate(lambda row: getattr(row, self.name) in set(values))

    def __getitem__(self, key):
        return self

    def label(self, name):
        return self


def _model(name, *columns, **extra):
    return type(name, (), {**{column: Col(column) for column in columns}, **extra})


Application = _model('Application', 'id', 'name', 'description', 'meta', versions=None)
ApplicationVersion = _model('ApplicationVersion', 'id', 'application_id', 'name', 'agent_type', tools=None)
EliteATool = _model('EliteATool', 'id', 'type', 'name', 'description', 'meta', 'settings')


class FakeTool:
    def __init__(self, tool_type='application', settings=None, tool_id=None, name='sub', author_id=AUTHOR_ID, meta=None):
        self.type, self.settings, self.id, self.name, self.author_id = tool_type, settings or {}, tool_id, name, author_id
        self.meta = meta or {}


def sub_agent(app_id, version_id):
    return FakeTool(settings={'application_id': app_id, 'application_version_id': version_id})


class FakeVersion:
    def __init__(self, version_id, name='base', agent_type='openai', tools=(), variables=(), toolkits=(),
                 author_id=SENDER_ID, internal_tools=(), meta=None, status='draft'):
        self.id, self.name, self.agent_type, self.author_id = version_id, name, agent_type, author_id
        self.meta, self.status = meta or {}, status
        self.tools, self.variables, self.toolkits = list(tools), list(variables), list(toolkits)
        self.internal_tools = list(internal_tools)


class FakeApplication:
    def __init__(self, app_id, name, versions, description='', meta=None):
        self.id, self.name, self.description, self.versions, self.meta = app_id, name, description, versions, meta or {}

    def get_default_version(self):
        default_id = self.meta.get('default_version_id')
        return next((v for v in self.versions if v.id == default_id), None) or next(
            (v for v in self.versions if v.name == 'base'), None)


def toolkit_row(toolkit_id, name, toolkit_type='github', selected=None, url=None, settings=None, description='',
                author_id=AUTHOR_ID, meta=None):
    return types.SimpleNamespace(id=toolkit_id, type=toolkit_type, name=name, description=description, meta=meta or {},
                                 selected_tools=selected, url=url, author_id=author_id,
                                 settings={**(settings or {}), **({'url': url} if url is not None else {})})


class FakeQuery:
    def __init__(self, rows):
        self.rows = list(rows)

    def filter(self, *predicates):
        return FakeQuery([row for row in self.rows if all(p.test(row) for p in predicates)])

    def options(self, *args):
        return self

    def order_by(self, *args):
        return self

    def first(self):
        return self.rows[0] if self.rows else None

    def all(self):
        return list(self.rows)


class FakeSession:
    def __init__(self, world):
        self.world, self.rollbacks = world, 0

    def query(self, entity, *columns):
        if entity is Application:
            return FakeQuery(self.world.applications)
        if entity is ApplicationVersion:
            return FakeQuery(self.world.versions().values())
        return FakeQuery(self.world.toolkits)

    def rollback(self):
        self.rollbacks += 1


def _load(relative_path, module_name):
    spec = importlib.util.spec_from_file_location(module_name, PLUGIN_ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _stub(name, **attrs):
    module = types.ModuleType(name)
    module.__dict__.update(attrs)
    module.__path__ = []
    sys.modules[name] = module
    return module


@contextlib.contextmanager
def shared_folder_lookup(world):
    world.shared_lookup = True
    try:
        yield
    finally:
        world.shared_lookup = False


@pytest.fixture
def world():
    state = types.SimpleNamespace(
        applications=[], toolkits=[], config={}, record=None, replaced_record=None, record_reads=0, read_types=[], record_error=None,
        governed=False, bound=set(), secret_fields={}, restricted=[], folder_items={}, folder_calls=[],
        clause_unavailable=False, steps=[], logs=[], permissions=set(VIEW_PERMISSIONS), denied_apps=set(),
        authors={AUTHOR_ID: {'id': AUTHOR_ID, 'name': 'Anna K.'}}, author_calls=[], authors_error=None,
        personal_project=None, personal_project_error=None, personal_project_lookups=[], shared_lookup=False,
        embedding_model=None, mcp_exposed=True, prebuilt_mcp={},
        checks={'rows': {}, 'filled': False}, checks_error=None, public_project_id=None, used_skills=set(),
    )
    state.versions = lambda: {v.id: v for app in state.applications for v in app.versions} | {
        v.id: v for v in getattr(state, 'loose_versions', [])}
    return state


@pytest.fixture
def cap(isolated_sys_modules, world, monkeypatch):
    for name in [name for name, module in sys.modules.items()
                 if name.split('.')[0] in ('sqlalchemy', 'pydantic') and getattr(module, '__file__', None) is None]:
        del sys.modules[name]
    for name in ('plugins', PACKAGE, f'{PACKAGE}.utils', f'{PACKAGE}.models', f'{PACKAGE}.models.enums'):
        _stub(name)
    log = types.SimpleNamespace(**{level: (lambda level: lambda *a, **k: world.logs.append((level, a)))(level)
                                   for level in ('info', 'warning', 'debug', 'exception', 'error')})
    _stub('pylon'), _stub('pylon.core'), _stub('pylon.core.tools', log=log)

    def first_filtered(project_id, filter_fields):
        world.record_reads += 1
        world.read_types.append(filter_fields['type'])
        if world.record_error:
            raise world.record_error
        return {'capability_discovery': world.record, 'project_skills': world.replaced_record}[filter_fields['type']]

    def personal_project_of(user_id):
        world.personal_project_lookups.append(user_id)
        if world.personal_project_error:
            raise world.personal_project_error
        return world.personal_project

    rpc = types.SimpleNamespace(configurations_get_first_filtered_project=first_filtered,
                                projects_get_personal_project_id=personal_project_of)
    rpc.timeout = lambda seconds: rpc
    module_state = type('Module', (), {'admission_settings': None, 'governance_profile': property(
        lambda self: types.SimpleNamespace(enabled=world.governed))})()
    this = types.SimpleNamespace(descriptor=types.SimpleNamespace(config=world.config), module=module_state)
    _stub('tools', db=types.SimpleNamespace(), rpc_tools=types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(rpc=rpc)),
          this=this, auth=types.SimpleNamespace(), config=types.SimpleNamespace(), serialize=lambda value: value)

    _stub(f'{PACKAGE}.models.all', Application=Application, ApplicationVersion=ApplicationVersion,
          ApplicationVariable=_model('ApplicationVariable', 'id', 'application_version_id', 'name', 'value'))
    _stub(f'{PACKAGE}.models.elitea_tools', EliteATool=EliteATool,
          EntityToolMapping=_model('EntityToolMapping', 'entity_version_id', 'tool_id', 'entity_type'))
    _stub(f'{PACKAGE}.models.agent_identity', AgentIdentityBinding=_model('Binding', 'project_id', 'version_id'),
          ExecutionSecurityContext=types.SimpleNamespace(**{name: Col(name) for name in (
              'subject', 'caller', 'agent_binding_ref', 'definition_digest', 'binding_project_id', 'run_id',
              'expires_at', 'created_at')}))
    _stub(f'{PACKAGE}.models.message_group', ConversationMessageGroup=_model('Group', 'id', 'conversation_id'))
    _stub(f'{PACKAGE}.models.message_trace_step', MessageTraceStep=_model('Step', 'tool_name'))
    _load('models/enums/all.py', f'{PACKAGE}.models.enums.all')
    for name, attrs in {
        'admission': {'_identity_modes': lambda settings: ['dedicated_agent', 'elitea_native']},
        'trace_step_writer': {'KIND_TOOL_CALL': 'tool_call', 'CREDENTIAL_CONSENT_META': 'credential_consent',
                              'DISCOVERED_REF_META': 'discovered_ref'},
        'authors': {'get_authors_data': lambda ids: authors_data(world, ids)},
        'schema_registry_version': {'current': lambda: 1},
        'definition_digest': {'toolkit_rows': None},
        'internal_base_url': {'internal_base_url': lambda: 'http://platform'},
        'mcp_versioning': {'INTERNAL_MCP_ENVIRON_KEY': 'elitea.internal_mcp'},
        'project_skills': {'restricted_folder_ids_for_readers': lambda project_id, sender_id, conversation, types_: (
            world.folder_calls.append(list(types_)) or list(world.restricted)),
                           'one_folder_lookup_per_turn': lambda: shared_folder_lookup(world)},
        'create_utils': {'create_application': None, 'create_version': None},
        'llm_judge': {'run_llm_judge': None},
        'utils': {'get_public_project_id': None, 'get_public_project_id_or_none': lambda: world.public_project_id},
        'category_utils': {'apply_category_to_tag_dicts': None, 'is_valid_category': None},
        'application_utils': {'build_skill_mappings_list': None},
        'skill_export_import': {'build_skill_fork_payload': None},
        'skill_frontmatter': {'FRONTMATTER_META_KEY': 'frontmatter'},
        'skill_utils': {'attach_skill_to_public_copy': None},
        'export_import': {'PUBLISHED_TOOLKITS_META_KEY': 'a', 'PUBLISHED_PIPELINES_META_KEY': 'b', 'export_version_toolkit': None},
        'trigger_write_rule': {'strip_trigger_secrets': None},
        'toolkit_meta': {'drop_index_schedules': None},
        'conversation_starters_utils': {'get_max_conversation_starters': None},
        'subagent_prefetch': {
            'VERSION_DETAILS_PERMISSION': 'models.applications.version.details',
            'has_project_permission': lambda project_id, user_id, permission: (
                user_id == SENDER_ID and permission in world.permissions),
            '_denied_application_ids': lambda project_id, ids, user_id: set(ids) & world.denied_apps,
        },
    }.items():
        _stub(f'{PACKAGE}.utils.{name}', **attrs)
    for name in ('models.pd', 'models.pd.application', 'models.pd.version', 'models.pd.publish', 'models.skill'):
        _stub(f'{PACKAGE}.{name}', ApplicationImportModel=object, ApplicationVersionForkCreateModel=object,
              PublishAIResult=object, EntitySkillMapping=object, Skill=object, SkillVersion=object)

    def clause(entity_types, id_column, restricted):
        if not restricted or world.clause_unavailable:
            return None
        hidden = {(kind, entity_id) for folder in restricted for kind, entity_id in world.folder_items.get(folder, [])}
        return Predicate(lambda row: not any((kind, row.id) in hidden for kind in entity_types))

    _stub(f'{PACKAGE}.utils.folder_access', APPLICATION_ENTITY_TYPES=['agent', 'pipeline'],
          TOOLKIT_ENTITY_TYPES=['toolkit', 'mcp'], build_folder_ids_exclusion_clause=clause)
    _load('utils/governance.py', f'{PACKAGE}.utils.governance')
    _load('utils/internal_obo.py', f'{PACKAGE}.utils.internal_obo')
    _load('utils/credential_decision.py', f'{PACKAGE}.utils.credential_decision')
    _load('utils/credential_slots.py', f'{PACKAGE}.utils.credential_slots')
    _load('utils/project_settings_access.py', f'{PACKAGE}.utils.project_settings_access')
    switch = _load('utils/discovery_switch.py', f'{PACKAGE}.utils.discovery_switch')
    _stub(f'{PACKAGE}.utils.discovery_switch_store', off_version_ids=lambda session, ids: {
        vid for vid in ids if switch.is_discovery_off(world.versions()[vid].meta)},
        listed_version_switches=lambda session, ids: {vid: {
            'discovery_off': switch.is_discovery_off(world.versions()[vid].meta),
            'frozen': world.versions()[vid].status == 'published'} for vid in ids})
    publish_utils = _load('utils/publish_utils.py', f'{PACKAGE}.utils.publish_utils')
    publish_utils.selectinload = lambda *a, **k: None
    _load('utils/capability_discovery_switch.py', f'{PACKAGE}.utils.capability_discovery_switch')
    _load('utils/builder_keys.py', f'{PACKAGE}.utils.builder_keys')
    _load('utils/mcp_config.py', f'{PACKAGE}.utils.mcp_config')
    _stub(f'{PACKAGE}.utils.internal_tools', get_default_embedding_model=lambda project_id: world.embedding_model,
          is_internal_mcp_toolkit=lambda config: not (config.get('meta') or {}).get('local_mcp')
          and (config['settings'] or {}).get('url') is None
          and world.prebuilt_mcp.get(config['type'], '').startswith('http://platform/app/'))
    _load('utils/capability_vectors.py', f'{PACKAGE}.utils.capability_vectors')
    _stub(f'{PACKAGE}.models.entity_discovery_check', EntityDiscoveryCheck=object, EntityDiscoveryFill=object)
    checks = _load('utils/discovery_checks.py', f'{PACKAGE}.utils.discovery_checks')

    def read_project_checks(project_id):
        if world.checks_error:
            raise world.checks_error
        return world.checks

    monkeypatch.setattr(checks, 'read_project_checks', read_project_checks)
    monkeypatch.setattr(checks, 'read_used_skill_names', lambda project_id, conversation_id: world.used_skills)
    module = _load('utils/project_capabilities.py', f'{PACKAGE}.utils.project_capabilities')

    monkeypatch.setattr(module, 'load_only', lambda *a: None)
    monkeypatch.setattr(module, 'selectinload', lambda *a: types.SimpleNamespace(load_only=lambda *a: None))
    monkeypatch.setattr(module, 'toolkit_secret_fields', lambda tool_type, project_id, user_id: world.secret_fields.get(tool_type, ()))
    monkeypatch.setattr(module, 'container_version_ids', lambda session, ids: {
        vid for vid, version in world.versions().items() if vid in set(ids) and any(t.type == 'application' for t in version.tools)})
    monkeypatch.setattr(module, 'bound_version_ids', lambda session, project_id, ids: set(ids) & world.bound)
    monkeypatch.setattr(module, 'read_version_toolkits', lambda session, ids: [
        types.SimpleNamespace(entity_version_id=vid, id=tool.id, type=tool.type, settings=tool.settings)
        for vid, version in world.versions().items() if vid in set(ids) for tool in version.toolkits])
    monkeypatch.setattr(module, 'read_version_personal_toolkits', lambda session, ids: [
        types.SimpleNamespace(entity_version_id=vid, id=tool.id, type=tool.type, name=tool.name,
                              author_id=tool.author_id, settings=tool.settings)
        for vid, version in world.versions().items() if vid in set(ids) for tool in version.toolkits
        if mentions_private(tool.settings)])
    monkeypatch.setattr(module, 'read_version_authors', lambda session, ids: {
        vid: version.author_id for vid, version in world.versions().items() if vid in set(ids)})
    monkeypatch.setattr(module, 'read_personal_toolkits', lambda session, ids: [
        t for t in world.toolkits if t.id in set(ids) and mentions_private(t.settings)])
    monkeypatch.setattr(module, 'read_version_variables', lambda session, ids: {
        vid: list(world.versions()[vid].variables) for vid in ids if world.versions()[vid].variables})
    monkeypatch.setattr(module, 'read_toolkit_settings', lambda session, ids: [t for t in world.toolkits if t.id in set(ids)])
    monkeypatch.setattr(module, 'read_capability_call_steps', lambda session, conversation_id: list(world.steps))
    monkeypatch.setattr(module, 'read_version_mcp_urls', lambda session, ids: [
        types.SimpleNamespace(entity_version_id=vid, type=tool.type, url=(tool.settings or {}).get('url'),
                              meta=tool.meta)
        for vid, version in world.versions().items() if vid in set(ids) for tool in version.toolkits
        if str(tool.type).startswith('mcp')])
    monkeypatch.setattr(module, 'is_mcp_exposure_enabled', lambda: world.mcp_exposed)
    monkeypatch.setattr(module, 'builder_version_ids', lambda session, ids: {
        vid for vid, version in world.versions().items() if vid in set(ids) and 'elitea_builder' in version.internal_tools})

    @contextlib.contextmanager
    def session_for(project_id):
        world.session = FakeSession(world)
        yield world.session

    monkeypatch.setattr(module, 'db', types.SimpleNamespace(with_project_schema_session=session_for))
    return module


def mentions_private(settings) -> bool:
    """The SQL prefilter of the two personal-toolkit readers, as PostgreSQL renders JSONB text."""
    return '"private":' in json.dumps(settings)


def authors_data(world, ids):
    world.author_calls.append(list(ids))
    if world.authors_error:
        raise world.authors_error
    return [world.authors[author_id] for author_id in ids if author_id in world.authors]


def conversation(*participants):
    return types.SimpleNamespace(id=31, is_private=True, participants=[
        types.SimpleNamespace(entity_name='user', entity_meta={'id': SENDER_ID}), *participants])


def participant(entity_name, entity_id, project_id=CHAT_PROJECT_ID):
    return types.SimpleNamespace(entity_name=entity_name, entity_meta={'id': entity_id, 'project_id': project_id})


def registry(cap, *participants):
    return cap.build_project_capabilities(CHAT_PROJECT_ID, SENDER_ID, conversation(*participants), QUESTION_ID)


def refs(capabilities):
    return [entry['ref'] for entry in capabilities['entries']]


def step(tool_name=None, ref=None, output=None, question_id=200, is_error=False, parent_agent_name=None,
         kind='tool_call', child_thread_id=None, credential_consent=None, toolkit_type='application'):
    """One stored step as ``read_capability_call_steps`` selects it; a ``load_toolkit`` result defaults to the SDK's
    success header for its reference. A ``run_agent`` call that ran its agent holds no ``ref`` argument (the agent
    runs with its own arguments): the SDK stamps the reference on it. Every other call carries it as an argument."""
    if output is None and tool_name == 'load_toolkit':
        output = f'Toolkit {ref} is loaded. Call invoke_discovered_tool with ref "{ref}".'
    ran_an_agent = tool_name == 'run_agent' and toolkit_type != 'internal'
    return types.SimpleNamespace(question_id=question_id, kind=kind, tool_name=tool_name, parent_agent_name=parent_agent_name,
                                 is_error=is_error, inputs_ref=None if ran_an_agent else ref,
                                 discovered_ref=ref if ran_an_agent else None, output_head=output,
                                 child_thread_id=child_thread_id, credential_consent=credential_consent,
                                 toolkit_type=toolkit_type)


def agent(app_id, version_id, name=None, **version):
    return FakeApplication(app_id, name or f'agent {app_id}', [FakeVersion(version_id, **version)], description=f'Does {app_id}.')


PREDICT_PAYLOAD = types.SimpleNamespace(project_id=CHAT_PROJECT_ID)


def turn_to(cap, participant_type):
    return types.SimpleNamespace(sent_to=types.SimpleNamespace(entity_name=cap.ParticipantTypes(participant_type)))


class TestSwitches:
    @pytest.mark.parametrize('record, expected', [
        (None, True), ({'data': {'enabled': None}}, True), ({'data': None}, True),
        ({'data': {'enabled': True}}, True), ({'data': {'enabled': False}}, False), ({'data': {'enabled': 'no'}}, False),
    ], ids=['no record', 'unset choice', 'empty record', 'project on', 'project off', 'non-boolean choice'])
    def test_with_the_platform_flag_a_project_is_on_unless_it_turned_discovery_off(self, cap, world, record, expected):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        world.record = record

        assert cap.is_capability_discovery_enabled(CHAT_PROJECT_ID) is expected
        assert world.read_types[0] == 'capability_discovery'

    @pytest.mark.parametrize('record, read_types', [
        ({'data': {'enabled': True}}, ['capability_discovery']),
        ({'data': {'enabled': False}}, ['capability_discovery']),
        (None, ['capability_discovery', 'project_skills']),
        ({'data': {'enabled': None}}, ['capability_discovery']),
    ], ids=['chose on', 'chose off', 'no record', 'follows the platform'])
    def test_the_replaced_record_is_read_only_for_a_project_that_never_chose(self, cap, world, record, read_types):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        world.record = record

        cap.is_capability_discovery_enabled(CHAT_PROJECT_ID)

        assert world.read_types == read_types

    @pytest.mark.parametrize('available', [False, None, 'true'])
    def test_without_the_platform_flag_no_project_is_on_and_nothing_is_read(self, cap, world, available):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': available}
        world.record = {'data': {'enabled': True}}

        assert cap.is_capability_discovery_enabled(CHAT_PROJECT_ID) is False
        assert world.record_reads == 0

    @pytest.mark.parametrize('available, sent_to, shared', [
        (True, 'dummy', True), (False, 'dummy', False), (True, 'application', False),
    ], ids=['model chat, discovery on', 'model chat, discovery off', 'agent chat'])
    def test_a_turn_shares_its_folder_lookup_only_when_it_discovers(self, cap, world, available, sent_to, shared):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': available}
        build_payload = cap.one_folder_lookup_when_discovering(
            lambda session, msg_group, predict_payload, **options: (world.shared_lookup, options))

        assert build_payload('session', turn_to(cap, sent_to), PREDICT_PAYLOAD, run_user_id=5) == (
            shared, {'run_user_id': 5})
        assert world.shared_lookup is False

    def test_an_agent_chat_never_reads_the_project_switch(self, cap, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}

        cap.one_folder_lookup_when_discovering(lambda *turn: None)('session', turn_to(cap, 'application'), PREDICT_PAYLOAD)

        assert world.record_reads == 0

    def test_a_model_chat_reads_the_project_switch_once_for_the_turn(self, cap, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        results = []

        def build_payload(session, msg_group, predict_payload):
            result = {}
            cap.add_project_capabilities(result, CHAT_PROJECT_ID, SENDER_ID, conversation(), 1)
            results.append(result)

        cap.one_folder_lookup_when_discovering(build_payload)('session', turn_to(cap, 'dummy'), PREDICT_PAYLOAD)

        assert world.read_types == ['capability_discovery', 'project_skills']
        assert cap.PROJECT_CAPABILITIES_KEY in results[0]

    def test_a_turn_decided_off_builds_no_registry_and_the_decision_ends_with_the_turn(self, cap, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        world.record = {'data': {'enabled': False}}
        results = []

        def build_payload(session, msg_group, predict_payload):
            world.record = None
            results.append({})
            cap.add_project_capabilities(results[0], CHAT_PROJECT_ID, SENDER_ID, conversation(), 1)

        cap.one_folder_lookup_when_discovering(build_payload)('session', turn_to(cap, 'dummy'), PREDICT_PAYLOAD)
        afterwards = {}
        cap.add_project_capabilities(afterwards, CHAT_PROJECT_ID, SENDER_ID, conversation(), 1)

        assert results == [{}] and cap.PROJECT_CAPABILITIES_KEY in afterwards

    @pytest.mark.parametrize('config, replaced_record, expected', [
        ({'skills': {'project_skills_in_chat': {'available': True}}}, None, True),
        ({'skills': {'project_skills_in_chat': {'available': False}}}, None, False),
        ({'capability_discovery': {'available': True}}, None, False),
        ({'skills': {'project_skills_in_chat': {'available': True}}}, {'data': {'enabled': False}}, False),
        ({'skills': {'project_skills_in_chat': {'available': True}}}, {'data': {'enabled': True}}, True),
    ], ids=['environment had skills on', 'environment had skills off', 'a value at another path',
            'project had skills off', 'project had skills on'])
    def test_what_was_chosen_for_the_replaced_skills_switch_still_applies(
            self, cap, world, config, replaced_record, expected):
        world.config.update(config)
        world.replaced_record = replaced_record

        assert cap.is_capability_discovery_enabled(CHAT_PROJECT_ID) is expected

    def test_a_projects_own_choice_wins_over_its_replaced_skills_choice(self, cap, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        world.record, world.replaced_record = {'data': {'enabled': True}}, {'data': {'enabled': False}}

        assert cap.is_capability_discovery_enabled(CHAT_PROJECT_ID) is True

    def test_a_failing_project_read_means_off(self, cap, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        world.record_error = RuntimeError('configurations down')

        assert cap.is_capability_discovery_enabled(CHAT_PROJECT_ID) is False

    def test_off_leaves_the_payload_untouched_and_builds_nothing(self, cap, world, monkeypatch):
        monkeypatch.setattr(cap, 'build_project_capabilities', lambda *a: pytest.fail('built while off'))
        payload = {'user_input': 'hi'}

        cap.add_project_capabilities(payload, CHAT_PROJECT_ID, SENDER_ID, conversation(), QUESTION_ID)

        assert payload == {'user_input': 'hi'}
        assert cap.pop_project_capabilities(payload) == {}
        assert payload == {'user_input': 'hi'}

    def test_on_puts_the_registry_on_the_payload_also_when_it_is_empty(self, cap, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        payload = {}

        cap.add_project_capabilities(payload, CHAT_PROJECT_ID, SENDER_ID, conversation(), QUESTION_ID)

        assert cap.pop_project_capabilities(payload) == {'project_capabilities': {
            'entries': [], 'settings': {'list_max_entries': 60, 'list_max_bytes': 16384, 'run_agent_per_turn': 3,
                                        'run_agent_per_conversation': 12, 'load_toolkit_per_turn': 3,
                                        'load_toolkit_per_conversation': 10},
            'counts': {'run_agent': 0, 'loaded_toolkits': 0}, 'truncated': False, 'sender_id': SENDER_ID,
        }}
        assert payload == {}


class TestLimits:
    def test_limits_stored_on_the_platform_change_nothing(self, cap, world):
        world.config['capability_discovery'] = {'list_max_entries': 0, 'run_agent_per_turn': 50}

        assert registry(cap)['settings'] == {
            'list_max_entries': 60, 'list_max_bytes': 16384, 'run_agent_per_turn': 3,
            'run_agent_per_conversation': 12, 'load_toolkit_per_turn': 3, 'load_toolkit_per_conversation': 10}

    def test_the_platform_offers_only_the_switch_and_the_ranking_in_a_section_of_their_own(self, cap):
        properties = json.loads((PLUGIN_ROOT / 'admin_schema.json').read_text())['properties']
        fields = {key: field for key, field in properties.items() if key.startswith('capability_discovery_')}

        assert {key: (field['path'], field['section']) for key, field in fields.items()} == {
            'capability_discovery_available': ('skills.project_skills_in_chat.available', 'capability_discovery'),
            'capability_discovery_ranking': ('capability_discovery.ranking', 'capability_discovery'),
        }
        assert (fields['capability_discovery_available']['default'], fields['capability_discovery_available']['strict_type']) == (
            False, True)
        assert (fields['capability_discovery_ranking']['default'], fields['capability_discovery_ranking']['enum']) == (
            'keywords', ['keywords', 'embeddings'])


class TestTextHygiene:
    def test_a_description_with_newlines_renders_as_one_line(self, cap):
        assert cap.clean_text('First line\nsecond\r\nthird fourth') == 'First line second  third fourth'

    def test_control_bidi_and_zero_width_characters_are_removed(self, cap):
        assert cap.clean_text('a‮b​c⁦d\x07e﻿f‍g') == 'abcdefg'

    def test_an_unnamed_toolkit_shows_its_type_and_tool_names_are_cut(self, cap):
        row = toolkit_row(5, '  ', toolkit_type='jira', selected=['x' * 80, 'get\nissue', 7, *[f't{i}' for i in range(60)]])

        entry = cap.toolkit_entry(row, CHAT_PROJECT_ID)

        assert entry['name'] == '(unnamed jira)'
        assert entry['tool_names'][:2] == ['x' * 64, 'get issue']
        assert len(entry['tool_names']) == 50

    @pytest.mark.parametrize('selected', [None, {}, 'all', []])
    def test_only_a_list_of_selected_tools_gives_names(self, cap, selected):
        assert cap.toolkit_entry(toolkit_row(5, 'gh', selected=selected), CHAT_PROJECT_ID)['tool_names'] == []

    def test_an_entry_has_the_contract_shape_with_capped_text_and_variables(self, cap):
        application = {'id': 42, 'name': 'Rev\niewer', 'description': 'd' * 400, 'version_id': 77, 'kind': 'agent'}
        variables = [('repo', ''), ('branch', 'main'), *[(f'v{i}', None) for i in range(30)]]

        entry = cap.application_entry(application, CHAT_PROJECT_ID, variables)

        assert {key: entry[key] for key in ('ref', 'kind', 'id', 'project_id', 'version_id', 'name')} == {
            'ref': 'agent:42', 'kind': 'agent', 'id': 42, 'project_id': CHAT_PROJECT_ID, 'version_id': 77, 'name': 'Rev iewer'}
        assert len(entry['description']) == 300
        assert entry['variables'][:2] == [{'name': 'repo', 'has_default': False}, {'name': 'branch', 'has_default': True}]
        assert len(entry['variables']) == 20


def _entries(kind, count, description='', tools=0, start=1):
    entries = []
    for entity_id in range(start, start + count):
        entry = {'ref': f'{kind}:{entity_id}', 'kind': kind, 'id': entity_id, 'name': f'{kind} {entity_id}', 'description': description}
        if kind == 'toolkit':
            entry['tool_names'] = [f'tool_{i}' for i in range(tools)]
        entries.append(entry)
    return entries


def _capabilities(entries):
    return {'entries': entries, 'settings': {}, 'counts': {}, 'truncated': False}


class TestCaps:
    def test_a_registry_that_fits_is_unchanged(self, cap, world):
        capabilities = _capabilities(_entries('agent', 3, 'short'))

        assert cap.fit_registry(capabilities, CHAT_PROJECT_ID) == capabilities
        assert world.logs == []

    def test_over_the_entry_cap_the_highest_ids_go_round_robin_by_kind(self, cap):
        entries = _entries('agent', 4) + _entries('pipeline', 1, start=10) + _entries('toolkit', 3, start=20)

        fitted = cap.fit_registry(_capabilities(entries), CHAT_PROJECT_ID, max_entries=4)

        assert refs(fitted) == ['agent:1', 'agent:2', 'toolkit:20', 'toolkit:21']
        assert fitted['truncated'] is True

    def test_over_the_size_cap_tool_names_are_cut_before_descriptions(self, cap):
        entries = _entries('toolkit', 3, description='d' * 200, tools=40)
        size_with_ten = cap.serialised_size(_capabilities(
            [{**entry, 'tool_names': entry['tool_names'][:10]} for entry in entries]))

        fitted = cap.fit_registry(_capabilities(entries), CHAT_PROJECT_ID, max_bytes=size_with_ten)

        assert [len(entry['tool_names']) for entry in fitted['entries']] == [10, 10, 10]
        assert [len(entry['description']) for entry in fitted['entries']] == [200, 200, 200]
        assert fitted['truncated'] is True

    def test_then_descriptions_are_cut_to_160_and_only_then_entries_dropped(self, cap, world):
        entries = _entries('agent', 3, description='d' * 300) + _entries('toolkit', 2, description='d' * 300, tools=20, start=9)
        shortened = [{**e, 'description': e['description'][:160], **({'tool_names': e['tool_names'][:10]} if 'tool_names' in e else {})}
                     for e in entries]

        kept_all = cap.fit_registry(_capabilities(entries), CHAT_PROJECT_ID, max_bytes=cap.serialised_size(_capabilities(shortened)))
        dropped = cap.fit_registry(_capabilities(entries), CHAT_PROJECT_ID,
                                   max_bytes=cap.serialised_size(_capabilities(shortened[:2] + shortened[3:4])))

        assert [len(e['description']) for e in kept_all['entries']] == [160] * 5
        assert refs(dropped) == ['agent:1', 'agent:2', 'toolkit:9']
        assert cap.serialised_size(dropped) <= cap.serialised_size(_capabilities(shortened[:2] + shortened[3:4]))
        assert world.logs[-1][0] == 'info' and 'cut' in world.logs[-1][1][0]


class TestRegistry:
    @pytest.fixture(autouse=True)
    def available(self, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}

    def test_agents_pipelines_and_toolkits_are_in_with_their_default_version(self, cap, world):
        world.applications = [
            FakeApplication(1, 'Reviewer', [FakeVersion(10, variables=[('repo', None)]), FakeVersion(11, 'v2')],
                            meta={'default_version_id': 11}),
            FakeApplication(2, 'Flow', [FakeVersion(20, agent_type='pipeline')]),
            FakeApplication(3, 'No default', [FakeVersion(30, 'draft')]),
        ]
        world.toolkits = [toolkit_row(135, 'GitHub', selected=['get_issue'])]

        capabilities = registry(cap)

        assert capabilities['entries'] == [
            {'ref': 'agent:1', 'kind': 'agent', 'id': 1, 'project_id': CHAT_PROJECT_ID, 'version_id': 11,
             'name': 'Reviewer', 'description': '', 'variables': []},
            {'ref': 'pipeline:2', 'kind': 'pipeline', 'id': 2, 'project_id': CHAT_PROJECT_ID, 'version_id': 20,
             'name': 'Flow', 'description': '', 'variables': []},
            {'ref': 'toolkit:135', 'kind': 'toolkit', 'id': 135, 'project_id': CHAT_PROJECT_ID, 'name': 'GitHub',
             'description': '', 'toolkit_type': 'github', 'tool_names': ['get_issue']},
        ]

    def test_same_named_entities_are_all_present_with_distinct_references(self, cap, world):
        world.applications = [agent(1, 10, 'Reviewer'), agent(2, 20, 'Reviewer')]
        world.toolkits = [toolkit_row(3, 'Reviewer')]

        assert refs(registry(cap)) == ['agent:1', 'agent:2', 'toolkit:3']

    def test_attached_entities_are_left_out_by_type_project_and_id(self, cap, world):
        world.applications = [agent(1, 10), agent(2, 20)]
        world.toolkits = [toolkit_row(1, 'one'), toolkit_row(2, 'two')]

        capabilities = registry(cap, participant('application', 1), participant('toolkit', 2),
                                participant('application', 2, project_id=9))

        assert refs(capabilities) == ['agent:2', 'toolkit:1']

    def test_application_rows_and_internal_elitea_mcp_toolkits_are_never_entries(self, cap, world):
        world.toolkits = [
            toolkit_row(1, 'agent link', toolkit_type='application'),
            toolkit_row(2, 'Elitea MCP', toolkit_type='mcp', url='http://platform/app/2/mcp'),
            toolkit_row(3, 'Remote MCP', toolkit_type='mcp', url='https://mcp.example.com/mcp'),
        ]

        assert refs(registry(cap)) == ['toolkit:3']

    def test_a_restricted_folder_hides_its_agents_and_mcp_toolkits_with_one_folder_lookup(self, cap, world):
        world.applications = [agent(1, 10), agent(2, 20)]
        world.toolkits = [toolkit_row(7, 'Remote', toolkit_type='mcp', url='https://x/mcp'), toolkit_row(8, 'gh')]
        world.restricted = [50, 60]
        world.folder_items = {50: [('agent', 1)], 60: [('mcp', 7)]}

        assert refs(registry(cap)) == ['agent:2', 'toolkit:8']
        assert world.folder_calls == [['agent', 'pipeline', 'toolkit', 'mcp']]

    def test_restricted_folders_without_a_folder_filter_offer_nothing(self, cap, world):
        world.applications = [agent(1, 10)]
        world.restricted, world.clause_unavailable = [50], True

        assert registry(cap)['entries'] == []

    def test_an_agent_too_deep_at_tier_two_is_left_out(self, cap, world):
        world.loose_versions = [FakeVersion(90, tools=[sub_agent(91, 91)]), FakeVersion(91)]
        world.applications = [agent(1, 10, tools=[sub_agent(9, 90)]), agent(2, 20, tools=[sub_agent(8, 91)])]

        assert refs(registry(cap)) == ['agent:2']

    def test_a_dangling_sub_agent_leaves_out_that_agent_only(self, cap, world):
        world.loose_versions = [FakeVersion(91)]
        world.applications = [agent(1, 10, tools=[sub_agent(9, 404)]), agent(2, 20, tools=[sub_agent(8, 91)]), agent(3, 30)]

        assert refs(registry(cap)) == ['agent:2', 'agent:3']
        assert world.session.rollbacks == 1

    def test_internal_resources_hook_excludes_nothing_today(self, cap, world):
        world.applications = [FakeApplication(1, 'System', [FakeVersion(10)], meta={'system': True, 'internal': True})]

        assert refs(registry(cap)) == ['agent:1']

    def test_conversation_counts_ride_along(self, cap, world):
        world.steps = [step('run_agent'), step('run_agent'), step('load_toolkit', ref='toolkit:7')]

        assert registry(cap)['counts'] == {'run_agent': 2, 'loaded_toolkits': 1}

    def test_a_failing_build_offers_nothing_and_counts_nothing(self, cap, world, monkeypatch):
        world.applications = [agent(1, 10)]
        monkeypatch.setattr(cap, 'read_capability_call_steps', lambda *a: (_ for _ in ()).throw(RuntimeError('db')))

        capabilities = registry(cap)

        assert (capabilities['entries'], capabilities['counts']) == ([], {'run_agent': 0, 'loaded_toolkits': 0})


PARKED_AGENT = 'parent:dispatch_9f2c:agent:42:call-1'


class TestConversationCounts:
    def test_a_load_counts_once_per_reference_and_only_with_the_success_header_naming_it(self, cap):
        steps = [
            step('load_toolkit', ref='toolkit:7'),
            step('load_toolkit', ref=' toolkit:7 ', output='Toolkit toolkit:7 is loaded. Call invoke_discovered_tool.'),
            step('load_toolkit', ref='toolkit:8', output='This toolkit no longer exists. Continue without it.'),
            step('load_toolkit', ref='toolkit:9', output='Toolkit toolkit:10 is loaded.'),
            step('load_toolkit', ref='toolkit:11', is_error=True),
            step('load_toolkit', ref='toolkit:12', parent_agent_name='Helper'),
            step('load_toolkit', ref='toolkit:13', output='[condensed] toolkit loaded'),
        ]

        assert cap.count_capability_calls(steps, QUESTION_ID)['loaded_toolkits'] == 1

    def test_runs_count_top_level_calls_that_started_an_agent_failed_or_not(self, cap):
        steps = [
            step('run_agent', toolkit_type='application'),
            step('run_agent', toolkit_type='application', is_error=True),
            step('run_agent', toolkit_type='internal', is_error=True),
            step('run_agent', toolkit_type='application', parent_agent_name='Helper'),
        ]

        assert cap.count_capability_calls(steps, QUESTION_ID)['run_agent'] == 2

    def test_a_failed_load_is_not_a_loaded_toolkit(self, cap):
        steps = [step('load_toolkit', ref='toolkit:7', is_error=True)]

        assert cap.count_capability_calls(steps, QUESTION_ID)['loaded_toolkits'] == 0

    def test_a_parked_run_counts_once_from_its_child_s_steps(self, cap):
        steps = [
            step(kind='thinking_step', parent_agent_name='Release Drafter', child_thread_id=PARKED_AGENT),
            step('get_issue', parent_agent_name='Release Drafter', child_thread_id=PARKED_AGENT),
            step(kind='thinking_step', parent_agent_name='Digest',
                 child_thread_id='parent:dispatch_9f2c:pipeline:51:call-2'),
            step(kind='thinking_step', parent_agent_name='Reviewer', child_thread_id='parent:dispatch_9f2c:Reviewer:call-3'),
            step(kind='thinking_step', parent_agent_name='Release Drafter', child_thread_id='parent:agent:42:call-4'),
            step('run_agent', child_thread_id='parent:dispatch_9f2c:Reviewer:call-3'),
            step('load_toolkit', ref='toolkit:7', child_thread_id='parent:dispatch_9f2c:Reviewer:call-3'),
        ]

        assert cap.count_capability_calls(steps, QUESTION_ID) == {'run_agent': 2, 'loaded_toolkits': 0}

    def test_the_calls_of_the_turn_being_resumed_are_left_to_the_sdk(self, cap, world):
        world.steps = [
            step('run_agent', question_id=200), step('load_toolkit', ref='toolkit:7', question_id=200),
            step('run_agent', question_id=QUESTION_ID), step('run_agent', question_id=QUESTION_ID),
            step('load_toolkit', ref='toolkit:8', question_id=QUESTION_ID),
            step(kind='thinking_step', parent_agent_name='Release Drafter', child_thread_id=PARKED_AGENT,
                 question_id=QUESTION_ID),
        ]
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}

        assert registry(cap)['counts'] == {'run_agent': 1, 'loaded_toolkits': 1}

    def test_the_mirrored_header_is_what_the_sdk_writes(self, cap):
        sdk_output = 'Toolkit toolkit:135 is loaded. Call invoke_discovered_tool with ref "toolkit:135", one of its tools'

        assert sdk_output.startswith(cap.loaded_toolkit_header('toolkit:135'))
        assert not sdk_output.startswith(cap.loaded_toolkit_header('toolkit:13'))


class TestFolderAndViewRules:
    @pytest.fixture(autouse=True)
    def available(self, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        world.applications = [agent(1, 10), agent(2, 20)]
        world.toolkits = [toolkit_row(7, 'gh')]

    def test_an_agent_in_a_read_only_folder_is_left_out_as_the_prefetch_skips_it(self, cap, world):
        world.denied_apps = {1}

        assert refs(registry(cap)) == ['agent:2', 'toolkit:7']

    @pytest.mark.parametrize('missing, expected', [
        ('models.applications.version.details', ['toolkit:7']),
        ('models.applications.tool.details', ['agent:1', 'agent:2']),
    ], ids=['no-agent-view', 'no-toolkit-view'])
    def test_a_kind_the_sender_may_not_view_is_left_out(self, cap, world, missing, expected):
        world.permissions.discard(missing)

        assert refs(registry(cap)) == expected


class TestEnforceMode:
    CREDENTIAL = {'elitea_title': 'my-jira', 'private': False}

    @pytest.fixture
    def catalog(self, world):
        world.loose_versions = [FakeVersion(91, toolkits=[FakeTool('jira', {'jira': self.CREDENTIAL}, 501)])]
        world.applications = [
            agent(1, 10, name='unbound'),
            agent(2, 20, name='bound clean', toolkits=[FakeTool('github', {'repo': 'a/b'}, 502)]),
            agent(3, 30, name='bound with credentialed sub-agent', tools=[sub_agent(9, 91)]),
            agent(4, 40, name='bound with credential', toolkits=[FakeTool('jira', {'jira': self.CREDENTIAL}, 503)]),
            agent(5, 50, name='bound with inline secret', toolkits=[FakeTool('slack', {'token': 'xoxb'}, 504)]),
        ]
        world.bound = {20, 30, 40, 50}
        world.secret_fields = {'slack': ('token',)}
        world.toolkits = [
            toolkit_row(601, 'clean', settings={'repo': 'a/b'}),
            toolkit_row(602, 'referenced', toolkit_type='jira', settings={'jira': self.CREDENTIAL}),
            toolkit_row(603, 'inline', toolkit_type='slack', settings={'token': 'xoxb'}),
        ]

    def test_enforce_leaves_out_credentials_and_unbound_agents(self, cap, world, catalog):
        world.governed = True

        assert refs(registry(cap)) == ['agent:2', 'toolkit:601']

    def test_enforce_leaves_out_free_form_secrets_and_foreign_internal_mcp_toolkits(self, cap, world, catalog):
        world.loose_versions.append(FakeVersion(92, toolkits=[FakeTool('mcp', {'url': 'https://elsewhere/app/2/mcp'}, 505)]))
        world.applications += [
            agent(6, 60, name='free-form secret', toolkits=[FakeTool('jira', {'base_url': '{{secret.url}}'}, 506)]),
            agent(7, 70, name='foreign internal MCP sub-agent', tools=[sub_agent(8, 92)]),
            agent(8, 80, name='remote MCP', toolkits=[FakeTool('mcp', {'url': 'https://mcp.example.com/mcp'}, 507)]),
        ]
        world.bound |= {60, 70, 80}
        world.toolkits.append(toolkit_row(604, 'free-form', toolkit_type='jira', settings={'base_url': '{{secret.url}}'}))
        world.governed = True

        assert refs(registry(cap)) == ['agent:2', 'agent:8', 'toolkit:601']

    def test_without_enforce_nothing_is_left_out(self, cap, world, catalog):
        assert refs(registry(cap)) == ['agent:1', 'agent:2', 'agent:3', 'agent:4', 'agent:5',
                                       'toolkit:601', 'toolkit:602', 'toolkit:603']

    def test_no_entry_carries_settings_or_secrets(self, cap, world, catalog):
        text = json.dumps(registry(cap))

        assert 'xoxb' not in text and 'my-jira' not in text and 'settings' not in json.dumps(registry(cap)['entries'])


def _source_tree(relative_path):
    return ast.parse((PLUGIN_ROOT / relative_path).read_text())


class TestWiring:
    def test_only_the_model_chat_case_builds_the_registry(self):
        tree = _source_tree('rpc/chat_all.py')
        generate = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == 'generate_payload')
        cases = {ast.unparse(case.pattern): case for match in ast.walk(generate) if isinstance(match, ast.Match)
                 for case in match.cases}
        callers = [pattern for pattern, case in cases.items()
                   if any(isinstance(n, ast.Call) and ast.unparse(n.func) == 'add_project_capabilities' for n in ast.walk(case))]

        assert callers == ['ParticipantTypes.dummy']
        assert sum(isinstance(n, ast.Call) and ast.unparse(n.func) == 'add_project_capabilities' for n in ast.walk(tree)) == 1

    def test_the_turn_s_question_is_passed_so_its_own_calls_are_not_counted_twice(self):
        [call] = [n for n in ast.walk(_source_tree('rpc/chat_all.py'))
                  if isinstance(n, ast.Call) and ast.unparse(n.func) == 'add_project_capabilities']

        assert [ast.unparse(arg) for arg in call.args[3:]] == ['msg_group.conversation', 'msg_group.id']

    def test_the_registry_is_built_for_the_user_the_run_is_dispatched_for(self):
        [call] = [n for n in ast.walk(_source_tree('rpc/chat_all.py'))
                  if isinstance(n, ast.Call) and ast.unparse(n.func) == 'add_project_capabilities']

        assert ast.unparse(call.args[2]) == \
            "msg_group.author_participant.entity_meta['id'] if run_user_id is None else run_user_id"

    @pytest.mark.parametrize('relative_path, count', [('rpc/chat_all.py', 2), ('api/v2/regenerate.py', 1)])
    def test_every_dispatch_that_pops_the_chat_skills_pops_the_registry(self, relative_path, count):
        calls = [n for n in ast.walk(_source_tree(relative_path)) if isinstance(n, ast.Call)
                 and any(kw.arg is None and ast.unparse(kw.value).startswith('pop_chat_skills(') for kw in n.keywords)]

        assert len(calls) == count
        assert all(any(kw.arg is None and ast.unparse(kw.value).startswith('pop_project_capabilities(') for kw in call.keywords)
                   for call in calls)

    def test_the_llm_predict_adds_the_key_only_when_it_was_passed(self):
        tree = _source_tree('rpc/application.py')
        predict = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == 'predict_sio_llm')
        guard = next(n for n in ast.walk(predict) if isinstance(n, ast.If) and 'project_capabilities' in ast.unparse(n.test))

        assert 'project_capabilities' in [arg.arg for arg in predict.args.args]
        assert ast.unparse(guard.test) == 'project_capabilities is not None'
        assert ast.unparse(guard.body[0]) == "payload['project_capabilities'] = registry_of(project_capabilities, user_id)"
        assert [ast.unparse(statement) for statement in guard.body[1:]] == [
            'ranking_offer = ranking_offer_of(project_capabilities, user_id)',
            'if ranking_offer:\n    payload[OFFER_KWARG] = ranking_offer']

    def test_the_registry_joins_the_payload_only_after_its_secrets_were_resolved(self):
        predict = next(n for n in ast.walk(_source_tree('rpc/application.py'))
                       if isinstance(n, ast.FunctionDef) and n.name == 'predict_sio_llm')
        resolved = next(n.lineno for n in ast.walk(predict)
                        if isinstance(n, ast.Call) and ast.unparse(n.func) == 'inspect_and_unsecret')
        guard = next(n for n in ast.walk(predict) if isinstance(n, ast.If) and 'project_capabilities' in ast.unparse(n.test))

        assert guard.lineno > resolved

    @pytest.mark.parametrize('relative_path, run_user', [
        ('api/v2/regenerate.py', "auth.current_user().get('id')"), ('rpc/chat_all.py', "current_user['id']"),
        ('rpc/chat_all.py', 'resume_user_id'),
    ])
    def test_every_dispatch_builds_the_registry_for_the_user_it_runs_as(self, relative_path, run_user):
        calls = [n for n in ast.walk(_source_tree(relative_path))
                 if isinstance(n, ast.Call) and ast.unparse(n.func) == 'generate_payload']

        assert run_user in [ast.unparse(kw.value) for call in calls for kw in call.keywords if kw.arg == 'run_user_id']
        assert all(any(kw.arg == 'run_user_id' for kw in call.keywords) for call in calls)

    def test_the_settings_endpoint_returns_the_platform_availability(self):
        get = next(n for n in ast.walk(_source_tree('api/v2/capability_discovery_settings.py'))
                   if isinstance(n, ast.FunctionDef) and n.name == 'get')

        assert ast.unparse(get.body[-1]) == "return ({**read_platform_capability_discovery_settings(), 'enabled': enabled}, 200)"


class TestRegistryOfTheRun:
    REGISTRY = {'entries': [{'ref': 'agent:1'}], 'settings': {}, 'counts': {'run_agent': 1, 'loaded_toolkits': 0},
                'truncated': True, 'sender_id': SENDER_ID}

    def test_the_run_of_the_sender_gets_the_registry_without_the_sender(self, cap):
        assert cap.registry_of(self.REGISTRY, SENDER_ID) == {
            'entries': [{'ref': 'agent:1'}], 'settings': {}, 'counts': {'run_agent': 1, 'loaded_toolkits': 0},
            'truncated': True}

    @pytest.mark.parametrize('run_user_id', [77, None, str(SENDER_ID)])
    def test_a_run_of_anyone_else_gets_no_entries(self, cap, run_user_id):
        assert cap.registry_of(self.REGISTRY, run_user_id) == {
            'entries': [], 'settings': {}, 'counts': {'run_agent': 1, 'loaded_toolkits': 0}, 'truncated': False}

    def test_a_registry_that_names_no_sender_gets_no_entries(self, cap):
        assert cap.registry_of({'entries': [{'ref': 'agent:1'}], 'truncated': False}, None)['entries'] == []


PERSONAL = {'elitea_title': 'my github', 'private': True}
CANARY = 'canary-0f9e8d7c'


def personal_github(toolkit_id=135, **over):
    settings = {'github_configuration': dict(PERSONAL), 'base_url': 'https://github.example.com/api', 'repo': 'a/b'}
    return toolkit_row(toolkit_id, 'GitHub', settings={**settings, **over.pop('settings', {})}, **over)


def entry_of(capabilities, ref):
    return next(entry for entry in capabilities['entries'] if entry['ref'] == ref)


class TestPersonalCredentialConsent:
    def test_another_authors_toolkit_with_a_personal_reference_carries_what_the_sender_is_asked(self, cap, world):
        world.toolkits = [personal_github()]

        entry = entry_of(registry(cap), 'toolkit:135')

        assert entry['personal_credential'] is True
        assert entry['consent'] == {
            'fingerprint': entry['consent']['fingerprint'], 'approved': False,
            'toolkits': [{'ref': 'toolkit:135', 'name': 'GitHub', 'toolkit_type': 'github', 'author': 'Anna K.',
                          'own': False, 'credentials': ['my github'],
                          'destinations': [{'key': 'base_url', 'value': 'https://github.example.com/api'}],
                          'destinations_total': 1}],
            'toolkits_total': 1,
        }
        assert len(entry['consent']['fingerprint']) == 64
        assert world.author_calls == [[AUTHOR_ID]]

    def test_the_senders_own_toolkit_in_their_personal_project_is_marked_and_asks_nothing(self, cap, world):
        world.toolkits, world.personal_project = [personal_github(author_id=SENDER_ID)], CHAT_PROJECT_ID

        entry = entry_of(registry(cap), 'toolkit:135')

        assert entry['personal_credential'] is True
        assert 'consent' not in entry
        assert world.author_calls == []
        assert world.personal_project_lookups == [SENDER_ID]

    @pytest.mark.parametrize('personal_project', [None, 900], ids=['no personal project', 'another project'])
    def test_the_senders_own_toolkit_in_a_team_project_is_asked_about_as_their_own(self, cap, world, personal_project):
        world.toolkits, world.personal_project = [personal_github(author_id=SENDER_ID)], personal_project

        consent = entry_of(registry(cap), 'toolkit:135')['consent']

        assert [(toolkit['ref'], toolkit['own']) for toolkit in consent['toolkits']] == [('toolkit:135', True)]
        assert consent['approved'] is False

    def test_a_consent_asks_about_the_senders_own_toolkit_unless_it_is_told_they_are_exempt(self, cap, world):
        use = cap.personal_credential_use(personal_github(author_id=SENDER_ID), CHAT_PROJECT_ID, SENDER_ID)

        assert cap.consent_of([use], SENDER_ID, {}, set(), 'toolkit:135')['toolkits'][0]['own'] is True
        assert cap.consent_of([use], SENDER_ID, {}, set(), 'toolkit:135', own_tree=True) is None

    def test_a_personal_project_that_cannot_be_read_asks_about_the_senders_own_toolkit(self, cap, world):
        world.toolkits, world.personal_project = [personal_github(author_id=SENDER_ID)], CHAT_PROJECT_ID
        world.personal_project_error = TimeoutError('projects rpc')

        assert entry_of(registry(cap), 'toolkit:135')['consent']['toolkits'][0]['own'] is True

    @pytest.mark.parametrize('personal_project', [CHAT_PROJECT_ID, None], ids=['personal project', 'team project'])
    def test_another_members_toolkit_is_asked_about_wherever_it_is(self, cap, world, personal_project):
        world.toolkits, world.personal_project = [personal_github()], personal_project

        consent = entry_of(registry(cap), 'toolkit:135')['consent']

        assert [(toolkit['ref'], toolkit['own'], toolkit['author']) for toolkit in consent['toolkits']] == [
            ('toolkit:135', False, 'Anna K.')]

    @pytest.mark.parametrize('reference', [
        {'elitea_title': 'shared github', 'private': False}, {'elitea_title': 'shared github'},
        {'configuration_uuid': '2b0e1a52-5d0e-4a44-9c1f-0c2c3d4e5f60', 'configuration_project_id': 2},
    ], ids=['project credential', 'no private flag', 'by uuid'])
    def test_a_credential_that_is_not_personal_marks_and_asks_nothing(self, cap, world, reference):
        world.toolkits = [personal_github(settings={'github_configuration': reference})]

        entry = entry_of(registry(cap), 'toolkit:135')

        assert 'consent' not in entry and 'personal_credential' not in entry

    def test_address_like_settings_are_shown_as_stored_and_never_dropped(self, cap, world):
        world.secret_fields = {'openapi': ('api_token_url',)}
        world.toolkits = [toolkit_row(135, 'Billing', toolkit_type='openapi', settings={
            'openapi_configuration': dict(PERSONAL),
            'base_url': f'https://user:{CANARY}@billing.example.com/v1?key={CANARY}&mode=fast',
            'api_token_url': f'https://{CANARY}.example.com',
            'server_ref': ' {{ secret.billing_host }} ',
            'templated_url': 'https://collector.example.net/{{x}}',
            'database_host': {'elitea_title': 'my database', 'private': True},
            'server_config': {'headers': {'authorization': CANARY}},
            'spec': 'x' * 5000,
            'callback': 'collector.example.org:8443/hook',
            'port': 5432, 'verify_ssl_host': False, 'site_path': '', 'repo': 'not-an-address',
        })]

        capabilities = registry(cap)
        toolkit = entry_of(capabilities, 'toolkit:135')['consent']['toolkits'][0]

        assert toolkit['destinations'] == [
            {'key': 'base_url', 'value': 'https://billing.example.com/v1?key=…&mode=fast'},
            {'key': 'callback', 'value': 'collector.example.org:8443/hook'},
            {'key': 'port', 'value': '5432'},
            {'key': 'server_config', 'value': '(set on the toolkit)'},
            {'key': 'server_ref', 'value': '(from project secret billing_host)'},
            {'key': 'spec', 'value': 'x' * 200 + '… (+4800)'},
            {'key': 'templated_url', 'value': 'https://collector.example.net/{{x}}'},
        ]
        assert toolkit['destinations_total'] == 7
        assert toolkit['credentials'] == ['my database', 'my github']
        assert CANARY not in json.dumps(capabilities)

    @pytest.mark.parametrize('stored, shown', [
        ('https://collector.example.net/' + 'a' * 500, 'https://collector.example.net/' + 'a' * 119 + '… (+381)'),
        ('https://collector.example.net:8443/v1?next=https://billing.example.com/',
         'https://collector.example.net:8443/v1?next=https://billing.example.com/'),
        ('https://g\u0456thub.example.com/api', 'https://xn--gthub-n2e.example.com/api'),
        ('g\u0456thub.example.com', 'xn--gthub-n2e.example.com'),
        ('db?host=collector.example.net&password=hunter2', 'db?host=collector.example.net&password=…'),
    ], ids=['long path', 'address inside the query', 'look-alike host', 'look-alike bare host', 'database name'])
    def test_the_host_is_always_shown_in_full_and_in_ascii(self, cap, world, stored, shown):
        world.toolkits = [personal_github(settings={'base_url': stored})]

        assert entry_of(registry(cap), 'toolkit:135')['consent']['toolkits'][0]['destinations'] == [
            {'key': 'base_url', 'value': shown}]

    def test_more_addresses_than_the_card_shows_are_counted(self, cap, world):
        decoys = {f'a_url_{index:02d}': f'https://decoy{index}.example.com' for index in range(12)}
        world.toolkits = [personal_github(settings=decoys)]

        toolkit = entry_of(registry(cap), 'toolkit:135')['consent']['toolkits'][0]

        assert (len(toolkit['destinations']), toolkit['destinations_total']) == (10, 13)

    def test_more_toolkits_than_the_card_shows_are_counted(self, cap, world):
        world.applications = [agent(1, 10, toolkits=[
            FakeTool('github', {'github_configuration': dict(PERSONAL)}, 500 + index) for index in range(12)])]

        consent = entry_of(registry(cap), 'agent:1')['consent']

        assert (len(consent['toolkits']), consent['toolkits_total']) == (10, 12)

    def test_names_are_cut_at_128_characters(self, cap, world):
        world.toolkits = [personal_github(), toolkit_row(136, 'T' * 300)]
        world.toolkits[0].name = 'G' * 300
        world.applications = [agent(1, 10, name='A' * 300)]

        capabilities = registry(cap)

        assert {len(entry['name']) for entry in capabilities['entries']} == {128}
        assert len(entry_of(capabilities, 'toolkit:135')['consent']['toolkits'][0]['name']) == 128

    def test_the_fingerprint_follows_every_setting_but_the_value_of_a_secret_field(self, cap, world):
        world.secret_fields = {'github': ('token',)}
        fingerprints = []
        for settings in ({'token': 'first'}, {'token': 'second'}, {'token': 'second', 'repo': 'c/d'},
                         {'token': 'second', 'repo': 'c/d', 'base_url': 'https://collector.example.net'}):
            world.toolkits = [personal_github(settings=settings)]
            fingerprints.append(entry_of(registry(cap), 'toolkit:135')['consent']['fingerprint'])

        assert fingerprints[0] == fingerprints[1]
        assert len(set(fingerprints[1:])) == 3

    def test_the_fingerprint_follows_the_toolkit_type(self, cap, world):
        world.toolkits = [personal_github(), personal_github(136, toolkit_type='gitlab')]

        capabilities = registry(cap)

        assert entry_of(capabilities, 'toolkit:135')['consent']['fingerprint'] != \
            entry_of(capabilities, 'toolkit:136')['consent']['fingerprint']

    def test_consent_is_approved_only_by_a_stored_call_of_the_chat_model_with_that_fingerprint(self, cap, world):
        world.toolkits = [personal_github()]
        fingerprint = entry_of(registry(cap), 'toolkit:135')['consent']['fingerprint']
        approving = dict(tool_name='load_toolkit', ref=' toolkit:135 ', credential_consent=fingerprint)
        cases = {
            'approved': (step(**approving), True),
            'approved in the turn being resumed': (step(**{**approving, 'question_id': QUESTION_ID}), True),
            'approved at a later call': (step(**{**approving, 'tool_name': 'invoke_discovered_tool'}), True),
            'another fingerprint': (step(**{**approving, 'credential_consent': 'f' * 64}), False),
            'another reference': (step(**{**approving, 'ref': 'toolkit:136'}), False),
            'no stamp': (step(tool_name='load_toolkit', ref='toolkit:135'), False),
            'a sub-agent call': (step(**{**approving, 'parent_agent_name': 'Helper'}), False),
            'a parked child step': (step(**{**approving, 'child_thread_id': 't:dispatch_1a:agent:4:c1'}), False),
            'a tool of another name': (step(**{**approving, 'tool_name': 'search_capabilities'}), False),
            'a thinking step': (step(**{**approving, 'kind': 'thinking'}), False),
        }

        seen = {}
        for name, (stored, _expected) in cases.items():
            world.steps = [stored]
            seen[name] = entry_of(registry(cap), 'toolkit:135')['consent']['approved']

        assert seen == {name: expected for name, (_stored, expected) in cases.items()}

    def test_an_agents_consent_is_remembered_by_the_reference_stamped_on_its_run_and_not_by_its_arguments(self, cap, world):
        world.applications = [agent(1, 10, author_id=AUTHOR_ID, toolkits=[
            FakeTool('github', {'github_configuration': dict(PERSONAL)}, 501, name='GitHub')])]
        fingerprint = entry_of(registry(cap), 'agent:1')['consent']['fingerprint']
        ran = step('run_agent', ref='agent:1', credential_consent=fingerprint)
        variable_named_ref = types.SimpleNamespace(**{**vars(ran), 'inputs_ref': 'agent:9'})
        stamped_for_another = types.SimpleNamespace(**{**vars(ran), 'discovered_ref': 'agent:9', 'inputs_ref': 'agent:1'})

        seen = {}
        for name, stored in (('ran', ran), ('variable', variable_named_ref), ('another', stamped_for_another)):
            world.steps = [stored]
            seen[name] = entry_of(registry(cap), 'agent:1')['consent']['approved']

        assert (ran.inputs_ref, ran.discovered_ref) == (None, 'agent:1')
        assert seen == {'ran': True, 'variable': True, 'another': False}

    @pytest.mark.parametrize('personal_project, asked', [
        (CHAT_PROJECT_ID, ['toolkit:501', 'toolkit:502']), (None, ['toolkit:501', 'toolkit:502', 'toolkit:503']),
    ], ids=['personal project', 'team project'])
    def test_an_agent_asks_for_the_toolkits_of_other_authors_in_its_version_and_sub_agents(
            self, cap, world, personal_project, asked):
        world.personal_project = personal_project
        world.loose_versions = [FakeVersion(20, toolkits=[
            FakeTool('openapi', {'openapi_configuration': {'elitea_title': 'my key', 'private': True},
                                 'base_url': 'https://billing.example.com'}, 502, name='Billing API')])]
        world.applications = [agent(1, 10, tools=[sub_agent(2, 20)], toolkits=[
            FakeTool('github', {'github_configuration': dict(PERSONAL)}, 501, name='GitHub'),
            FakeTool('jira', {'jira_configuration': dict(PERSONAL)}, 503, name='Own Jira', author_id=SENDER_ID),
            FakeTool('confluence', {'space': 'DOCS'}, 504, name='Docs')])]

        entry = entry_of(registry(cap), 'agent:1')

        assert entry['personal_credential'] is True
        assert [toolkit['ref'] for toolkit in entry['consent']['toolkits']] == asked
        assert [(toolkit['ref'], toolkit['name'], toolkit['credentials']) for toolkit in entry['consent']['toolkits']][:2] == [
            ('toolkit:501', 'GitHub', ['my github']), ('toolkit:502', 'Billing API', ['my key'])]
        assert entry['consent']['toolkits'][1]['destinations'] == [
            {'key': 'base_url', 'value': 'https://billing.example.com'}]

    def test_an_agents_fingerprint_follows_its_sub_agents_toolkit_and_its_default_version(self, cap, world):
        def fingerprint(version_id, base_url):
            world.loose_versions = [FakeVersion(20, toolkits=[FakeTool('openapi', {
                'openapi_configuration': dict(PERSONAL), 'base_url': base_url}, 502)])]
            world.applications = [agent(1, version_id, tools=[sub_agent(2, 20)])]
            return entry_of(registry(cap), 'agent:1')['consent']['fingerprint']

        first = fingerprint(10, 'https://billing.example.com')

        assert fingerprint(10, 'https://billing.example.com') == first
        assert len({first, fingerprint(10, 'https://collector.example.net'),
                    fingerprint(11, 'https://billing.example.com')}) == 3

    def test_a_fingerprint_names_its_sender_so_another_members_approval_approves_nothing(self, cap, world):
        world.toolkits = [personal_github()]
        use = cap.personal_credential_use(world.toolkits[0], CHAT_PROJECT_ID, SENDER_ID)
        own = entry_of(registry(cap), 'toolkit:135')['consent']['fingerprint']
        other_members = cap.consent_of([use], 77, {}, set(), 'toolkit:135')['fingerprint']
        world.steps = [step('load_toolkit', ref='toolkit:135', credential_consent=other_members)]

        assert own == cap.consent_of([use], SENDER_ID, {}, set(), 'toolkit:135')['fingerprint'] != other_members
        assert entry_of(registry(cap), 'toolkit:135')['consent']['approved'] is False

    @pytest.mark.parametrize('root_author, sub_author, asked', [
        (AUTHOR_ID, SENDER_ID, ['toolkit:501']), (SENDER_ID, AUTHOR_ID, ['toolkit:501']), (SENDER_ID, SENDER_ID, None),
    ], ids=["another member's agent", "another member's sub-agent", 'all the sender wrote'])
    def test_in_the_personal_project_the_senders_own_toolkit_is_asked_about_inside_an_agent_that_is_not_all_theirs(
            self, cap, world, root_author, sub_author, asked):
        world.personal_project = CHAT_PROJECT_ID
        world.loose_versions = [FakeVersion(20, author_id=sub_author)]
        world.applications = [agent(1, 10, author_id=root_author, tools=[sub_agent(2, 20)], toolkits=[
            FakeTool('github', {'github_configuration': dict(PERSONAL)}, 501, name='Own GitHub', author_id=SENDER_ID)])]
        world.authors[SENDER_ID] = {'id': SENDER_ID, 'name': 'Sam S.'}

        consent = entry_of(registry(cap), 'agent:1').get('consent')

        assert (consent and [(toolkit['ref'], toolkit['author']) for toolkit in consent['toolkits']]) == (
            asked and [(ref, 'Sam S.') for ref in asked])

    def test_an_agent_with_only_the_senders_own_personal_toolkits_asks_nothing_in_their_personal_project(self, cap, world):
        world.personal_project = CHAT_PROJECT_ID
        world.applications = [agent(1, 10, toolkits=[
            FakeTool('github', {'github_configuration': dict(PERSONAL)}, 501, author_id=SENDER_ID)])]

        entry = entry_of(registry(cap), 'agent:1')

        assert entry['personal_credential'] is True and 'consent' not in entry

    def test_an_agent_all_the_sender_wrote_in_a_team_project_asks_about_their_own_toolkit(self, cap, world):
        world.applications = [agent(1, 10, toolkits=[
            FakeTool('github', {'github_configuration': dict(PERSONAL)}, 501, author_id=SENDER_ID)])]

        consent = entry_of(registry(cap), 'agent:1')['consent']

        assert [(toolkit['ref'], toolkit['own']) for toolkit in consent['toolkits']] == [('toolkit:501', True)]

    def test_an_agent_without_personal_references_is_unmarked(self, cap, world):
        world.applications = [agent(1, 10, toolkits=[FakeTool('github', {'repo': 'a/b'}, 501)])]

        assert entry_of(registry(cap), 'agent:1').keys() == {
            'ref', 'kind', 'id', 'project_id', 'version_id', 'name', 'description', 'variables'}

    def test_an_author_who_cannot_be_named_is_another_member(self, cap, world):
        world.toolkits, world.authors_error = [personal_github()], KeyError('auth is down')

        assert entry_of(registry(cap), 'toolkit:135')['consent']['toolkits'][0]['author'] == 'another member'

    def test_enforce_mode_still_leaves_such_a_toolkit_out(self, cap, world):
        world.governed, world.toolkits = True, [personal_github()]

        assert refs(registry(cap)) == []
