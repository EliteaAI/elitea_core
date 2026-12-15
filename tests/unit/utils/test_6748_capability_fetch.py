"""#6748 - the restricted worker-bus fetch of one discovered agent, pipeline or toolkit (ADR rev. 4, D6, step 3).

Loads the real ``utils/capability_fetch.py`` on top of the real registry module of step 1 (its fixtures are reused, so
the folder, type, attachment, nesting and credential rules run as written). Around it, fakes stand for what Main
already tests elsewhere: the live-context check (``validate_context``), the context row, the sender's permissions, the
sub-agent prefetch, the toolkit expansion and the audit trail.

Outside enforce the run is named by the ticket of decision 11 (``utils/capability_ticket.py``), minted by the real
``start_task`` wrapper of ``module.py`` into an in-memory Redis.
"""
import ast
import contextlib
import importlib.util
import json
import re
import pathlib
import sys
import textwrap
import types
import time
import uuid

import pytest

STEP_ONE = pathlib.Path(__file__).with_name('test_6748_capability_discovery.py')
_spec = importlib.util.spec_from_file_location('capability_discovery_step_one', STEP_ONE)
step_one = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(step_one)

world, cap = step_one.world, step_one.cap
PACKAGE, PLUGIN_ROOT = step_one.PACKAGE, step_one.PLUGIN_ROOT
CHAT_PROJECT_ID, SENDER_ID = step_one.CHAT_PROJECT_ID, step_one.SENDER_ID
agent, sub_agent, participant, toolkit_row = step_one.agent, step_one.sub_agent, step_one.participant, step_one.toolkit_row
FakeTool, FakeVersion = step_one.FakeTool, step_one.FakeVersion

_run_id_spec = importlib.util.spec_from_file_location('capability_fetch_run_id', PLUGIN_ROOT / 'utils/run_id.py')
run_ids = importlib.util.module_from_spec(_run_id_spec)
_run_id_spec.loader.exec_module(run_ids)

CONTEXT_REF = str(uuid.uuid4())
MESSAGE_ID = str(uuid.uuid4())
GENERATION = str(uuid.uuid4())
RUN_ID = run_ids.derived_run_id({'message_id': MESSAGE_ID, 'execution_generation': GENERATION})
OTHER_USER_ID = 77
CALLER = {'kind': 'indexer_worker', 'task_name': 'indexer_predict_agent', 'run_id': RUN_ID}
SECRET = 'canary-' + uuid.uuid4().hex
CREDENTIAL = {'elitea_title': 'my-jira', 'private': False}
PERSONAL_OPENAPI = {'openapi_configuration': {'elitea_title': 'my-billing-key', 'private': True},
                    'base_url': 'https://billing.example.com/v1'}
TICKET_KWARG = 'capability_ticket'
TASK_ID = 'task-1'
CONTEXT_TTL_S = 600
ConversationMessageGroup = step_one._model('ConversationMessageGroup', 'uuid', 'conversation_id')


class FakeRedis:
    """Redis as the ticket uses it: values with their expiry, unavailable on demand."""

    def __init__(self):
        self.values, self.ttls, self.down = {}, {}, False

    def _reach(self):
        if self.down:
            raise ConnectionError('redis is down')

    def set(self, key, value, ex=None, nx=False):
        self._reach()
        if nx and key in self.values:
            return None
        self.values[key], self.ttls[key] = value, ex
        return True

    def exists(self, key):
        self._reach()
        return int(key in self.values)

    def incr(self, key):
        self._reach()
        self.values[key] = int(self.values.get(key, 0)) + 1
        return self.values[key]

    def expire(self, key, seconds):
        self._reach()
        if key in self.values:
            self.ttls[key] = seconds

    def get(self, key):
        self._reach()
        return self.values.get(key)

    def delete(self, *keys):
        self._reach()
        for key in keys:
            self.values.pop(key, None)

    def pipeline(self, transaction=False):
        return FakePipeline(self)


class FakePipeline:
    def __init__(self, redis):
        self.redis, self.queued = redis, []

    def get(self, key):
        self.queued.append(lambda: self.redis.get(key))

    def delete(self, key):
        self.queued.append(lambda: self.redis.delete(key))

    def expire(self, key, seconds):
        self.queued.append(lambda: self.redis.expire(key, seconds))

    def execute(self):
        return [operation() for operation in self.queued]


class FetchSession(step_one.FakeSession):
    def query(self, entity, *columns):
        if entity is ConversationMessageGroup:
            return step_one.FakeQuery(self.world.groups)
        return super().query(entity, *columns)


@pytest.fixture
def fetch(cap, world, monkeypatch):
    step_one._load('utils/run_id.py', f'{PACKAGE}.utils.run_id')
    world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
    world.auditing, world.verdicts, world.audits, world.unsecreted = False, [], [], []
    world.permissions = {'models.applications.tool.details', 'models.applications.version.details'}
    world.denied_apps, world.prefetched, world.prefetch_calls, world.free_form = set(), None, [], False
    world.context = types.SimpleNamespace(entry_point='chat_sio_llm', application_id=None, run_id=RUN_ID,
                                          caller={'kind': 'user', 'user_id': SENDER_ID}, subject={'ref': 'idp:t:o'},
                                          agent_binding_ref=None, definition_digest='d')
    world.chat = step_one.conversation()
    world.groups = [types.SimpleNamespace(uuid=MESSAGE_ID, conversation=world.chat)]
    world.expanded = {}
    world.redis, world.sessions, world.projects = FakeRedis(), [], {}

    admission = sys.modules[f'{PACKAGE}.utils.admission']
    admission.validate_context = lambda module, project_id, context_ref, caller, touch=True: (
        world.verdicts.append((project_id, context_ref, dict(caller), touch))
        or {'ok': project_id == CHAT_PROJECT_ID and caller.get('run_id') == RUN_ID})
    admission.context_binding_label = lambda row: 'development:d'
    admission._record_deny = lambda module, code, **fields: world.audits.append({'reason_code': code, **fields})
    step_one._stub(f'{PACKAGE}.models.pd.admission', ENTRY_CHAT_LLM='chat_sio_llm')
    step_one._stub(f'{PACKAGE}.models.message_group', ConversationMessageGroup=ConversationMessageGroup)
    step_one._stub(f'{PACKAGE}.utils.credential_slots', has_free_form_secret=lambda module, payload: world.free_form)

    def prefetch(project_id, root_tools, user_id):
        world.prefetch_calls.append((project_id, root_tools, user_id))
        if isinstance(world.prefetched, Exception):
            raise world.prefetched
        return world.prefetched or {}

    step_one._stub(
        f'{PACKAGE}.utils.subagent_prefetch', VERSION_DETAILS_PERMISSION='models.applications.version.details',
        has_project_permission=lambda project_id, user_id, permission: user_id == SENDER_ID and permission in world.permissions,
        _denied_application_ids=lambda project_id, ids, user_id: set(ids) & world.denied_apps,
        collect_subagent_version_details=prefetch, prefetch_key=lambda app_id, version_id: f'{app_id}:{version_id}')
    tools = sys.modules['tools']

    class Vault:
        def __init__(self, project_id):
            self.project_id = project_id

        def unsecret(self, value):
            world.unsecreted.append(self.project_id)
            return value

    tools.VaultClient = Vault
    tickets = step_one._load('utils/capability_ticket.py', f'{PACKAGE}.utils.capability_ticket')
    monkeypatch.setattr(tickets, 'message_conversation_id', lambda project_id, message_id: next(
        (group.conversation.id for group in world.groups if group.uuid == message_id and project_id == CHAT_PROJECT_ID),
        None))
    module = step_one._load('utils/capability_fetch.py', f'{PACKAGE}.utils.capability_fetch')
    monkeypatch.setattr(module, 'read_context', lambda project_id, context_ref: world.context)
    monkeypatch.setattr(module, 'read_toolkit_state_rows', lambda session, toolkit_id: [
        state_row(None, toolkit) for toolkit in session.world.toolkits if toolkit.id == toolkit_id])
    monkeypatch.setattr(module, 'read_version_state_rows', lambda session, ids: [
        state_row(version_id, tool) for version_id, version in session.world.versions().items() if version_id in set(ids)
        for tool in [*version.tools, *version.toolkits]])
    world.personal_project_id, world.personal_project_calls = 900, []
    monkeypatch.setattr(module, 'personal_project_id', lambda user_id: (
        world.personal_project_calls.append(user_id) or world.personal_project_id))

    @contextlib.contextmanager
    def session_for(project_id):
        world.sessions.append(project_id)
        world.session = FetchSession(world.projects.get(project_id, world))
        yield world.session

    monkeypatch.setattr(module, 'db', types.SimpleNamespace(with_project_schema_session=session_for))
    return module


def state_row(version_id, tool):
    """One stored toolkit row as the two state readers select it."""
    return types.SimpleNamespace(entity_version_id=version_id, id=tool.id, updated_at=getattr(tool, 'updated_at', None),
                                 type=tool.type, settings=tool.settings)


def main_module(world):
    def expand(project_id, toolkit_id, user_id, **kwargs):
        world.expand_call = (project_id, toolkit_id, user_id, kwargs)
        if isinstance(world.expanded, Exception):
            raise world.expanded
        return {**world.expanded, 'id': toolkit_id} if 'id' in world.expanded else world.expanded

    profile = types.SimpleNamespace(enabled=world.governed)
    return types.SimpleNamespace(
        get_toolkit_by_id_expanded=expand,
        governance_profile=profile,
        governance_effective=types.SimpleNamespace(
            mode='audit_only' if world.auditing else 'enforce' if world.governed else 'off', profile=profile),
        governance_state=types.SimpleNamespace(context_ttl_s=CONTEXT_TTL_S),
        get_redis_client=lambda: world.redis,
        descriptor=types.SimpleNamespace(config=world.config),
        worker_capabilities=types.SimpleNamespace(has_capable_worker=lambda required: True),
    )


def fetched(fetch, world, ref, **over):
    request = dict(project_id=CHAT_PROJECT_ID, context_ref=CONTEXT_REF, caller=dict(CALLER), message_id=MESSAGE_ID,
                   execution_generation=GENERATION, ref=ref)
    request.update(over)
    return fetch.fetch_capability(main_module(world), **request)


@pytest.fixture
def tickets(fetch):
    return sys.modules[f'{PACKAGE}.utils.capability_ticket']


class Dispatcher:
    """The real ``_maintenance_gated_start_task`` of module.py: its gates are inert, admission is a stand-in that
    admits under enforce only, and the arbiter ``start_task`` records what it is given."""

    def __init__(self, world, tickets, task_id=TASK_ID):
        self.world, self.task_id, self.calls = world, task_id, []
        source = (PLUGIN_ROOT / 'module.py').read_text()
        text = source[source.index('def _maintenance_gated_start_task'):
                      source.index('self.task_node.start_task = _maintenance_gated_start_task')]
        text = textwrap.dedent('        ' + text).replace('from .utils.', f'from {PACKAGE}.utils.')
        step_one._stub(f'{PACKAGE}.utils.maintenance_gate', is_maintenance_active=lambda: False)
        step_one._stub(f'{PACKAGE}.utils.budget_door', closed_budget_scope=lambda *a: None,
                       dispatch_may_use_llm=lambda kwargs: False, dispatch_owner=lambda kwargs: (None, None),
                       dispatch_uses_own_model=lambda *a: False)
        step_one._stub(f'{PACKAGE}.utils.exceptions', BudgetDoorClosedError=Exception, MaintenanceInProgressError=Exception)
        step_one._stub(f'{PACKAGE}.utils.input_guardrail', apply_input_guardrail=lambda kwargs: None)
        namespace = {
            'self': main_module(world), 'log': sys.modules['pylon.core.tools'].log, '_original_start_task': self.start,
            'apply_envelope_gate': lambda *a: None,
            'stamp_predict_run_id': sys.modules[f'{PACKAGE}.utils.run_id'].stamp_predict_run_id,
            'admit_dispatch': self.admit, 'track_context': lambda *a, **k: None,
            'mint_capability_ticket': tickets.mint_capability_ticket,
            'track_capability_ticket': tickets.track_capability_ticket,
            'store_capability_offer': tickets.store_capability_offer,
            'drop_capability_offer': tickets.drop_capability_offer,
        }
        exec(compile(text, 'module.py', 'exec'), namespace)  # pylint: disable=W0122
        self.start_task = namespace['_maintenance_gated_start_task']

    def admit(self, module, name, call_kwargs, admission, effective, deferred):
        if not self.world.governed:
            return None
        call_kwargs['kwargs']['envelope'] = {'security_profile': 'governed', 'context_ref': CONTEXT_REF}
        return CONTEXT_REF

    def start(self, *args, **kwargs):
        self.calls.append(json.loads(json.dumps(kwargs)))
        if isinstance(self.task_id, BaseException):
            raise self.task_id
        return self.task_id

    def delivered(self):
        return self.calls[-1]['kwargs'].get(TICKET_KWARG)


def chat_dispatch(message_id=MESSAGE_ID, generation=GENERATION, **payload):
    """A model-chat dispatch as ``predict_sio_llm`` makes it (first message, continue, resume, regenerate)."""
    return ('indexer_predict_agent',), {
        'args': ['stream-1', message_id], 'pool': 'agents',
        'kwargs': {'project_id': CHAT_PROJECT_ID, 'message_id': message_id, 'execution_generation': generation,
                   'project_capabilities': {'entries': []}, **payload},
        'meta': {'task_name': 'indexer_predict_agent', 'project_id': CHAT_PROJECT_ID, 'message_id': message_id,
                 'execution_generation': generation, 'chat_project_id': CHAT_PROJECT_ID,
                 'user_context': {'user_id': SENDER_ID, 'project_id': CHAT_PROJECT_ID}},
    }


def chat_dispatch_without_registry():
    """A model chat whose project has discovery off: core puts no registry on it."""
    args, call = chat_dispatch()
    del call['kwargs']['project_capabilities']
    return args, call


def reconcile_dispatch():
    """The re-invoke of a parked parent as ``_parallel_reinvoke_parent`` makes it: the worker's reconcile payload, the
    stash's meta (no message id there), the parent's stream and message as positional arguments."""
    return ('indexer_predict_agent',), {
        'args': ['stream-1', MESSAGE_ID], 'pool': 'agents',
        'kwargs': {'execution_generation': GENERATION, 'project_capabilities': {'entries': []},
                   '_elitea_predict_run_id': RUN_ID, 'parallel_reconcile': 'epoch-1', 'thread_id': 't1'},
        'meta': {'task_name': 'indexer_predict_agent', 'project_id': CHAT_PROJECT_ID, 'chat_project_id': CHAT_PROJECT_ID,
                 'user_context': {'user_id': SENDER_ID, 'project_id': CHAT_PROJECT_ID}, 'sio_event': 'chat_predict'},
    }


def child_dispatch(task_name='indexer_agent', epoch='epoch-1'):
    """A fan-out child as ``_parallel_launch_children`` starts it, here even with a registry on its payload."""
    return (task_name,), {
        'args': ['stream-1', MESSAGE_ID], 'pool': 'agents',
        'kwargs': {'user_input': 'delegated', 'thread_id': 'child-1', '_elitea_predict_run_id': RUN_ID,
                   'execution_generation': GENERATION, 'project_capabilities': {'entries': []}},
        'meta': {'task_name': task_name, 'project_id': CHAT_PROJECT_ID, 'reconcile_epoch': epoch,
                 'user_context': {'user_id': SENDER_ID, 'project_id': CHAT_PROJECT_ID}},
    }


def minted(world, tickets, dispatch=chat_dispatch, task_id=TASK_ID):
    dispatcher = Dispatcher(world, tickets, task_id)
    args, call = dispatch()
    dispatcher.start_task(*args, **call)
    return dispatcher.delivered()


def ticketed(fetch, world, ref, ticket, **over):
    """A fetch as the worker asks for it outside enforce: no context, the ticket, its own run id and task name."""
    return fetched(fetch, world, ref, context_ref=None, capability_ticket=ticket, **over)


def github(toolkit_id=135, **over):
    return toolkit_row(toolkit_id, 'GitHub', selected=['get_issue'], settings={'repo': 'a/b'}, **over)


def expanded_github(toolkit_id=135):
    return {'id': toolkit_id, 'type': 'github', 'name': 'GitHub', 'settings': {'repo': 'a/b', 'token': SECRET}}


class TestSuccess:
    def test_a_toolkit_comes_back_expanded_for_the_sender_from_the_chat_project(self, fetch, world):
        world.toolkits = [github()]
        world.expanded = expanded_github()

        reply = fetched(fetch, world, 'toolkit:135')

        assert reply == {'ok': True, 'kind': 'toolkit', 'entity': expanded_github()}
        assert world.expand_call == (CHAT_PROJECT_ID, 135, SENDER_ID, {'unsecret': True})
        assert world.unsecreted == [CHAT_PROJECT_ID]

    def test_an_agent_comes_back_with_its_subtree_rooted_at_its_default_version(self, fetch, world):
        world.loose_versions = [FakeVersion(20)]
        world.applications = [
            step_one.FakeApplication(1, 'Reviewer\nbot', [FakeVersion(10), FakeVersion(11, 'v2', tools=[sub_agent(2, 20)])],
                                     description='Reviews.', meta={'default_version_id': 11}),
        ]
        subtree = {'1:11': {'name': 'Reviewer', 'description': 'Reviews.', 'version_details': {'id': 11, 'tools': []}},
                   '2:20': {'name': 'Helper', 'description': '', 'version_details': {'id': 20, 'tools': []}}}
        world.prefetched = subtree

        reply = fetched(fetch, world, 'agent:1')

        assert reply == {'ok': True, 'kind': 'agent', 'entity': {
            'id': 1, 'project_id': CHAT_PROJECT_ID, 'version_id': 11, 'name': 'Reviewer bot', 'description': 'Reviews.',
            'agent_type': 'agent', 'subagent_version_details': subtree}}
        assert world.prefetch_calls == [(CHAT_PROJECT_ID, [{'type': 'application', 'project_id': CHAT_PROJECT_ID, 'settings': {
            'application_id': 1, 'application_version_id': 11}}], SENDER_ID)]

    def test_a_pipeline_is_fetched_by_a_pipeline_reference(self, fetch, world):
        world.applications = [agent(5, 50, agent_type='pipeline')]
        world.prefetched = {'5:50': {'name': 'agent 5', 'description': '', 'version_details': {'id': 50}}}

        assert fetched(fetch, world, 'pipeline:5')['entity']['agent_type'] == 'pipeline'


class TestRunIdentity:
    def test_the_live_context_is_checked_without_moving_its_state(self, fetch, world):
        world.toolkits, world.expanded = [github()], expanded_github()

        fetched(fetch, world, 'toolkit:135')

        assert world.verdicts == [(CHAT_PROJECT_ID, CONTEXT_REF, CALLER, False)]

    @pytest.mark.parametrize('over', [
        {'context_ref': None}, {'context_ref': CONTEXT_REF.upper()},
        {'project_id': 9}, {'caller': {**CALLER, 'run_id': 'another-run'}},
    ], ids=['no-context-governance-off', 'non-canonical-context', 'forged-project', 'other-run'])
    def test_without_the_admitted_run_nothing_is_fetched(self, fetch, world, over):
        world.toolkits, world.expanded = [github()], expanded_github()

        assert fetched(fetch, world, 'toolkit:135', **over) == {'ok': False, 'error': 'not_available'}
        assert not hasattr(world, 'expand_call')

    @pytest.mark.parametrize('context', [
        {'entry_point': 'chat_sio'}, {'application_id': 4}, {'caller': {'kind': 'trigger'}},
    ], ids=['agent-chat', 'agent-run', 'no-person'])
    def test_only_a_plain_model_chat_of_a_person_may_fetch(self, fetch, world, context):
        world.toolkits, world.expanded = [github()], expanded_github()
        world.context = types.SimpleNamespace(**{**vars(world.context), **context})

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_available'}

    @pytest.mark.parametrize('over', [
        {'message_id': str(uuid.uuid4())}, {'execution_generation': 'g2'}, {'message_id': 'not-a-uuid'},
    ], ids=['another-message', 'another-generation', 'malformed-message'])
    def test_the_conversation_is_the_one_of_the_message_the_run_id_was_derived_from(self, fetch, world, over):
        world.toolkits, world.expanded = [github()], expanded_github()
        world.groups.append(types.SimpleNamespace(uuid=over.get('message_id'), conversation=step_one.conversation()))

        assert fetched(fetch, world, 'toolkit:135', **over) == {'ok': False, 'error': 'not_available'}

    def test_the_sender_is_the_person_of_the_context_whatever_else_the_request_says(self, fetch, world):
        world.toolkits, world.expanded = [github()], expanded_github()

        reply = fetched(fetch, world, 'toolkit:135', user_id=OTHER_USER_ID, sender_id=OTHER_USER_ID, conversation_id=1)

        assert reply['ok'] is True
        assert world.expand_call[2] == SENDER_ID

    def test_the_bus_method_reads_only_the_request_keys(self, fetch):
        method = next(n for n in ast.walk(ast.parse((PLUGIN_ROOT / 'methods/capability_fetch.py').read_text()))
                      if isinstance(n, ast.FunctionDef) and n.name == 'fetch_discovered_capability')
        seen = []
        namespace = {'REQUEST_KEYS': fetch.REQUEST_KEYS, 'fetch_capability': lambda module, **kwargs: seen.append(kwargs)}
        method.decorator_list = []
        exec(compile(ast.Module(body=[method], type_ignores=[]), 'methods', 'exec'), namespace)  # pylint: disable=W0122

        namespace['fetch_discovered_capability'](object(), ref='toolkit:1', user_id=OTHER_USER_ID, project=9)

        assert seen == [{key: ('toolkit:1' if key == 'ref' else None) for key in fetch.REQUEST_KEYS}]
        assert fetch.REQUEST_KEYS == ('project_id', 'context_ref', 'caller', 'message_id', 'execution_generation', 'ref',
                                      'capability_ticket', 'consent_fingerprint')


class TestRefusals:
    @pytest.mark.parametrize('ref', ['toolkit:135 ', 'toolkit:0135', 'toolkit:135:2', 'toolkit:+135', None, 135],
                             ids=['trailing-space', 'leading-zero', 'suffix', 'sign', 'none', 'int'])
    def test_a_malformed_reference_names_nothing(self, fetch, world, ref):
        world.toolkits, world.expanded = [github()], expanded_github()

        assert fetched(fetch, world, ref) == {'ok': False, 'error': 'not_found'}

    def test_an_unknown_entity_is_not_found(self, fetch, world):
        assert fetched(fetch, world, 'toolkit:404') == {'ok': False, 'error': 'not_found'}
        assert fetched(fetch, world, 'agent:404') == {'ok': False, 'error': 'not_found'}

    def test_discovery_switched_off_for_the_project_refuses(self, fetch, world):
        world.toolkits = [github()]
        world.record = {'data': {'enabled': False}}

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_available'}

    def test_discovery_without_the_platform_flag_refuses(self, fetch, world):
        world.toolkits = [github()]
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': False}

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_available'}

    def test_an_attached_toolkit_or_agent_is_refused(self, fetch, world):
        world.toolkits, world.applications = [github()], [agent(1, 10)]
        world.chat.participants += [participant('toolkit', 135), participant('application', 1)]

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'attached'}
        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'attached'}

    def test_an_application_type_toolkit_row_is_the_wrong_kind(self, fetch, world):
        world.toolkits = [toolkit_row(9, 'agent link', toolkit_type='application')]

        assert fetched(fetch, world, 'toolkit:9') == {'ok': False, 'error': 'wrong_kind'}

    def test_an_agent_reference_to_a_pipeline_is_the_wrong_kind(self, fetch, world):
        world.applications = [agent(5, 50, agent_type='pipeline')]

        assert fetched(fetch, world, 'agent:5') == {'ok': False, 'error': 'wrong_kind'}

    def test_an_internal_elitea_mcp_toolkit_is_never_fetched(self, fetch, world):
        world.toolkits = [toolkit_row(2, 'Elitea MCP', toolkit_type='mcp', url='http://platform/app/2/mcp')]

        assert fetched(fetch, world, 'toolkit:2') == {'ok': False, 'error': 'not_found'}

    def test_the_internal_resource_hook_is_applied(self, fetch, world, monkeypatch):
        world.toolkits, world.applications = [github()], [agent(1, 10)]
        monkeypatch.setattr(fetch, 'is_internal_resource', lambda meta: True)

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_found'}
        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'not_found'}

    @pytest.mark.parametrize('ref, permission', [
        ('toolkit:135', 'models.applications.tool.details'), ('agent:1', 'models.applications.version.details')])
    def test_a_sender_without_the_view_permission_is_refused(self, fetch, world, ref, permission):
        world.toolkits, world.applications = [github()], [agent(1, 10)]
        world.permissions.discard(permission)

        assert fetched(fetch, world, ref) == {'ok': False, 'error': 'not_allowed'}

    @pytest.mark.parametrize('ref, item', [
        ('toolkit:135', ('toolkit', 135)), ('toolkit:7', ('mcp', 7)), ('agent:1', ('agent', 1))],
        ids=['toolkit', 'mcp-toolkit', 'agent'])
    def test_an_entity_in_a_folder_closed_to_a_reader_is_refused(self, fetch, world, ref, item):
        world.toolkits = [github(), toolkit_row(7, 'Remote', toolkit_type='mcp', url='https://mcp.example.com/mcp')]
        world.applications = [agent(1, 10)]
        world.restricted, world.folder_items = [50], {50: [item]}

        assert fetched(fetch, world, ref) == {'ok': False, 'error': 'not_allowed'}
        assert world.folder_calls[-1] in (['toolkit', 'mcp'], ['agent', 'pipeline'])

    def test_an_agent_the_sender_reaches_read_only_is_refused_as_the_prefetch_would(self, fetch, world):
        world.applications = [agent(1, 10)]
        world.denied_apps = {1}

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'not_allowed'}

    def test_an_agent_too_deep_at_tier_two_is_refused(self, fetch, world):
        world.loose_versions = [FakeVersion(90, tools=[sub_agent(91, 91)]), FakeVersion(91)]
        world.applications = [agent(1, 10, tools=[sub_agent(9, 90)])]

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'not_available'}
        assert world.prefetch_calls == []


class TestGovernance:
    @pytest.fixture
    def catalog(self, world):
        world.loose_versions = [FakeVersion(91, toolkits=[FakeTool('jira', {'jira': CREDENTIAL}, 501)])]
        world.applications = [
            agent(1, 10, name='unbound'),
            agent(2, 20, name='bound clean'),
            agent(3, 30, name='bound with credentialed sub-agent', tools=[sub_agent(9, 91)]),
            agent(4, 40, name='bound with credential', toolkits=[FakeTool('jira', {'jira': CREDENTIAL}, 503)]),
        ]
        world.bound = {20, 30, 40}
        world.secret_fields = {'slack': ('token',)}
        world.toolkits = [
            toolkit_row(601, 'clean', settings={'repo': 'a/b'}),
            toolkit_row(602, 'referenced', toolkit_type='jira', settings={'jira': CREDENTIAL}),
            toolkit_row(603, 'inline', toolkit_type='slack', settings={'token': 'xoxb'}),
        ]
        world.expanded = expanded_github(601)
        world.prefetched = {f'{a}:{v}': {'name': 'n', 'description': '', 'version_details': {}}
                            for a, v in ((1, 10), (2, 20), (3, 30), (4, 40), (9, 91))}

    @pytest.mark.parametrize('ref', ['toolkit:602', 'toolkit:603', 'agent:1', 'agent:3', 'agent:4'])
    def test_enforce_refuses_credentials_and_unbound_agents(self, fetch, world, catalog, ref):
        world.governed = True

        assert fetched(fetch, world, ref) == {'ok': False, 'error': 'governance_refused'}
        assert not hasattr(world, 'expand_call') and world.prefetch_calls == []

    @pytest.mark.parametrize('ref', ['toolkit:601', 'agent:2'])
    def test_enforce_serves_what_carries_no_credential_and_is_bound(self, fetch, world, catalog, ref):
        world.governed = True

        assert fetched(fetch, world, ref)['ok'] is True
        assert world.audits == []

    def test_enforce_refuses_a_free_form_secret_found_in_the_expansion(self, fetch, world, catalog):
        world.governed, world.free_form = True, True

        assert fetched(fetch, world, 'toolkit:601') == {'ok': False, 'error': 'governance_refused'}
        assert world.unsecreted == []

    @pytest.mark.parametrize('ref', ['toolkit:602', 'toolkit:603', 'agent:1', 'agent:3', 'agent:4'])
    def test_off_refuses_nothing_and_audits_nothing(self, fetch, tickets, world, catalog, ref):
        assert ticketed(fetch, world, ref, minted(world, tickets))['ok'] is True
        assert world.audits == []

    @pytest.mark.parametrize('ref, credentialed', [
        ('toolkit:602', True), ('agent:3', True), ('toolkit:601', False), ('agent:1', False)])
    def test_audit_only_records_each_fetch_that_resolves_a_credential(
            self, fetch, tickets, world, catalog, ref, credentialed):
        world.auditing = True

        assert ticketed(fetch, world, ref, minted(world, tickets))['ok'] is True
        assert world.audits == ([{
            'reason_code': 'DISCOVERED_CREDENTIAL', 'event_type': 'credential_acquired', 'would_deny': True,
            'project_id': CHAT_PROJECT_ID, 'caller_ref': 'indexer_worker:indexer_predict_agent',
            'user_ref': f'user:{SENDER_ID}', 'run_id': RUN_ID, 'agent_binding_ref': None, 'target_ref': ref,
        }] if credentialed else [])

    @staticmethod
    def with_mcp(world, url):
        world.versions()[20].toolkits = [FakeTool('mcp', {'url': url}, 520)]
        world.prefetched['2:20']['version_details'] = {'tools': [{'id': 520, 'type': 'mcp', 'name': 'Elitea', 'settings': {
            'url': url, 'headers': {'Authorization': f'Bearer {SECRET}', 'X-Trace': '1'}}}]}

    def test_enforce_strips_platform_auth_from_the_mcp_toolkits_of_an_agent_as_dispatch_does(self, fetch, world, catalog):
        world.governed = True
        self.with_mcp(world, 'http://platform/app/2/mcp')

        reply = fetched(fetch, world, 'agent:2')

        [tool] = reply['entity']['subagent_version_details']['2:20']['version_details']['tools']
        assert tool['settings']['headers'] == {'X-Trace': '1'}
        assert SECRET not in repr(reply)

    def test_enforce_refuses_an_internal_shaped_mcp_toolkit_on_another_origin(self, fetch, world, catalog):
        world.governed = True
        self.with_mcp(world, 'https://elsewhere.example.com/app/2/mcp')

        assert fetched(fetch, world, 'agent:2') == {'ok': False, 'error': 'governance_refused'}

    def test_off_refuses_an_agent_that_would_reach_the_platform_with_the_senders_token(
            self, fetch, tickets, world, catalog):
        """Outside enforce the platform's own MCP carries the sender's token; such an agent is attached, not
        discovered (#6748, decided by the user)."""
        self.with_mcp(world, 'http://platform/app/2/mcp')

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets)) == {'ok': False, 'error': 'not_available'}

    def test_off_serves_an_agent_whose_left_out_sub_agent_the_sender_cannot_write_to(
            self, fetch, tickets, world, catalog):
        """The runtime fetches a left-out sub-agent through PATCH version, which needs write access to its folder."""
        world.loose_versions = [*getattr(world, 'loose_versions', []), FakeVersion(96)]
        world.denied_apps = {*getattr(world, 'denied_apps', set()), 11}
        world.versions()[20].tools = [sub_agent(11, 96)]
        world.prefetched['2:20']['version_details'] = {'tools': stored_tools(world.versions()[20])}

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets))['ok'] is True

    @staticmethod
    def with_left_out_sub_agent(world, sub_agent_version):
        world.loose_versions = [*getattr(world, 'loose_versions', []), sub_agent_version]
        world.versions()[20].tools = [sub_agent(11, sub_agent_version.id)]
        world.prefetched['2:20']['version_details'] = {'tools': stored_tools(world.versions()[20])}

    def test_off_refuses_an_agent_whose_left_out_sub_agent_reaches_the_platform(self, fetch, tickets, world, catalog):
        self.with_left_out_sub_agent(world, FakeVersion(96, toolkits=[FakeTool('mcp', {'url': 'http://platform/app/2/mcp'}, 521)]))

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets)) == {'ok': False, 'error': 'not_available'}

    def test_off_refuses_an_agent_whose_only_platform_mcp_is_in_a_sub_agent_the_sender_cannot_write_to(
            self, fetch, tickets, world, catalog):
        """The listing judges every stored node and hides this agent, so the fetch refuses it too."""
        self.with_left_out_sub_agent(world, FakeVersion(96, toolkits=[FakeTool('mcp', {'url': 'http://platform/app/2/mcp'}, 521)]))
        world.denied_apps = {*getattr(world, 'denied_apps', set()), 11}

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets)) == {'ok': False, 'error': 'not_available'}

    def test_off_serves_an_agent_whose_builder_on_sub_agent_the_sender_cannot_write_to(self, fetch, tickets, world, catalog):
        """The runtime never fetches that sub-agent, so the builder never adds its toolkits there."""
        self.with_left_out_sub_agent(world, FakeVersion(96, internal_tools=['elitea_builder']))
        world.denied_apps = {*getattr(world, 'denied_apps', set()), 11}

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets))['ok'] is True

    def test_off_judges_a_left_out_sub_agent_linked_by_digit_strings(self, fetch, tickets, world, catalog):
        world.loose_versions = [*getattr(world, 'loose_versions', []), FakeVersion(96)]
        world.prefetched['2:20']['version_details'] = {'tools': [
            {'id': None, 'type': 'application', 'settings': {'application_id': '11', 'application_version_id': '96'}}]}

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets))['ok'] is True

    def test_off_refuses_an_agent_whose_left_out_sub_agent_has_the_builder_on(self, fetch, tickets, world, catalog):
        self.with_left_out_sub_agent(world, FakeVersion(96, internal_tools=['elitea_builder']))

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets)) == {'ok': False, 'error': 'not_available'}

    def test_off_serves_an_agent_whose_left_out_sub_agent_does_not_reach_the_platform(self, fetch, tickets, world, catalog):
        """The prefetch also leaves out a sub-agent whose expansion failed (a credential problem, the caps)."""
        self.with_left_out_sub_agent(world, FakeVersion(96, toolkits=[FakeTool('github', {'repo': 'a/b'}, 522)]))

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets))['ok'] is True

    def test_off_refuses_an_agent_whose_left_out_sub_agent_tree_cannot_be_walked(self, fetch, tickets, world, catalog):
        self.with_left_out_sub_agent(world, FakeVersion(96, tools=[sub_agent(12, 999)]))

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets)) == {'ok': False, 'error': 'not_available'}

    def test_off_refuses_an_agent_with_a_sub_agent_link_without_ids(self, fetch, tickets, world, catalog):
        world.prefetched['2:20']['version_details'] = {'tools': [{'id': None, 'type': 'application', 'settings': {}}]}

        assert ticketed(fetch, world, 'agent:2', minted(world, tickets)) == {'ok': False, 'error': 'not_available'}

    def test_audit_only_records_a_free_form_secret_too(self, fetch, tickets, world, catalog):
        world.auditing, world.free_form = True, True

        assert ticketed(fetch, world, 'toolkit:601', minted(world, tickets))['ok'] is True
        assert [audit['target_ref'] for audit in world.audits] == ['toolkit:601']


class TestErrorText:
    def test_an_expansion_that_raises_is_a_fixed_code_with_nothing_of_the_exception(self, fetch, world):
        world.toolkits = [github()]
        world.expanded = RuntimeError(f'cannot reach https://user:{SECRET}@example.com')

        reply = fetched(fetch, world, 'toolkit:135')

        assert reply == {'ok': False, 'error': 'build_failed'}
        assert SECRET not in repr(world.logs)

    def test_an_expansion_that_answers_an_error_is_a_fixed_code(self, fetch, world):
        world.toolkits = [github()]
        world.expanded = {'error': f'settings {SECRET} invalid'}

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'build_failed'}
        assert SECRET not in repr(world.logs)

    def test_a_prefetch_that_raises_or_misses_the_root_is_a_fixed_code(self, fetch, world):
        world.applications = [agent(1, 10)]
        world.prefetched = RuntimeError(SECRET)

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'build_failed'}
        world.prefetched = {'2:20': {}}
        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'build_failed'}
        assert SECRET not in repr(world.logs)

    def test_any_other_failure_is_not_available_and_logs_its_type_only(self, fetch, world, monkeypatch):
        world.toolkits = [github()]
        monkeypatch.setattr(fetch, 'read_context', lambda *a: (_ for _ in ()).throw(RuntimeError(SECRET)))

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_available'}
        assert ('error', ('[Capabilities] A discovered entity could not be fetched (%s)', 'RuntimeError')) in world.logs
        assert SECRET not in repr(world.logs)

    def test_a_successful_fetch_logs_nothing_of_the_entity(self, fetch, world):
        world.toolkits, world.expanded = [github()], expanded_github()

        assert fetched(fetch, world, 'toolkit:135')['ok'] is True
        assert SECRET not in repr(world.logs)

    def test_every_refusal_is_one_of_the_fixed_codes(self, fetch):
        source = (PLUGIN_ROOT / 'utils/capability_fetch.py').read_text()
        raised = {ast.unparse(node.exc.args[0]) for node in ast.walk(ast.parse(source))
                  if isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call)
                  and ast.unparse(node.exc.func) == 'FetchRefused'}

        assert {getattr(fetch, name) for name in raised} <= set(fetch.ERROR_CODES)
        assert set(fetch.ERROR_CODES) == {'not_found', 'not_allowed', 'not_available', 'governance_refused', 'attached',
                                          'wrong_kind', 'build_failed', 'consent_required'}


class TestWiring:
    def test_the_fetch_is_registered_on_the_worker_bus_and_never_as_an_http_route(self):
        module = (PLUGIN_ROOT / 'module.py').read_text()
        api_sources = '\n'.join(path.read_text() for path in (PLUGIN_ROOT / 'api').rglob('*.py'))

        assert '(self.fetch_discovered_capability, CAPABILITY_FETCH_HANDLER)' in module
        assert 'rpc_node.register(method, name=handler_name)' in module
        assert 'rpc_node.unregister(method, name=handler_name)' in module
        assert 'self._register_capability_fetch()' in module and 'self._unregister_capability_fetch()' in module
        assert 'capability_fetch' not in api_sources and 'fetch_discovered_capability' not in api_sources


FOREIGN_MCP = {'url': 'https://elsewhere.example.com/app/2/mcp'}
FREE_FORM = {'base_url': '{{secret.jira_url}}'}


def stored_tools(version):
    """A version's tools as its details carry them: its toolkits as stored, then a link per sub-agent."""
    return [*({'id': tool.id, 'type': tool.type, 'settings': dict(tool.settings)} for tool in version.toolkits),
            *({'id': tool.id, 'type': 'application', 'settings': dict(tool.settings)} for tool in version.tools)]


def derived_prefetch(world):
    """The sub-agent prefetch over the stored rows: nothing without the view permission, a denied application
    skipped, each reachable version with its stored tools."""
    def prefetch(project_id, root_tools, user_id):
        if 'models.applications.version.details' not in world.permissions:
            return {}
        level = [(tool['settings']['application_id'], tool['settings']['application_version_id']) for tool in root_tools]
        found = {}
        while level:
            app_id, version_id = level.pop()
            version = world.versions().get(version_id)
            if version is None or app_id in world.denied_apps or f'{app_id}:{version_id}' in found:
                continue
            found[f'{app_id}:{version_id}'] = {'name': 'n', 'description': '',
                                                'version_details': {'tools': stored_tools(version)}}
            level += [(tool.settings['application_id'], tool.settings['application_version_id']) for tool in version.tools]
        return found
    return prefetch


def derived_main_module(world):
    """Main with the toolkit expansion over the stored row (a toolkit without a credential expands to its settings)."""
    module = main_module(world)
    rows = {toolkit.id: toolkit for toolkit in world.toolkits}
    module.get_toolkit_by_id_expanded = lambda project_id, toolkit_id, user_id, **kwargs: {
        'id': toolkit_id, 'type': rows[toolkit_id].type, 'name': rows[toolkit_id].name,
        'settings': dict(rows[toolkit_id].settings)}
    return module


@pytest.fixture
def stored_catalog(fetch, cap, world, monkeypatch):
    """Entities each left out, or kept, by one stored-data rule; the fetch runs on the same rows and fakes."""
    monkeypatch.setattr(fetch, 'collect_subagent_version_details', derived_prefetch(world))
    monkeypatch.setattr(fetch, 'has_free_form_secret', cap.has_free_form_secret)
    world.loose_versions = [
        FakeVersion(91, toolkits=[FakeTool('jira', {'jira': CREDENTIAL}, 501)]),
        FakeVersion(92, toolkits=[FakeTool('mcp', FOREIGN_MCP, 502)]),
    ]
    world.applications = [
        agent(1, 10, name='unbound'),
        agent(2, 20, name='bound clean', toolkits=[FakeTool('github', {'repo': 'a/b'}, 503)]),
        agent(3, 30, name='credentialed sub-agent', tools=[sub_agent(9, 91)]),
        agent(4, 40, name='free-form secret', toolkits=[FakeTool('jira', FREE_FORM, 504)]),
        agent(5, 50, name='sub-agent with a foreign internal MCP', tools=[sub_agent(8, 92)]),
        agent(6, 60, name='read-only folder'),
        agent(7, 70, name='pipeline', agent_type='pipeline'),
    ]
    world.bound = {20, 30, 40, 50, 60, 70}
    world.denied_apps = {6}
    world.toolkits = [
        toolkit_row(601, 'clean', settings={'repo': 'a/b'}),
        toolkit_row(602, 'referenced', toolkit_type='jira', settings={'jira': CREDENTIAL}),
        toolkit_row(603, 'free-form secret', toolkit_type='jira', settings=FREE_FORM),
        toolkit_row(604, 'internal MCP elsewhere', toolkit_type='mcp', url=FOREIGN_MCP['url']),
        toolkit_row(605, 'personal credential of another author', toolkit_type='openapi', settings=dict(PERSONAL_OPENAPI)),
        toolkit_row(606, 'personal credential of the sender', toolkit_type='openapi', settings=dict(PERSONAL_OPENAPI),
                    author_id=SENDER_ID),
    ]
    world.applications.append(agent(8, 80, name='sub-agent with a personal credential', tools=[sub_agent(9, 93)]))
    world.loose_versions.append(FakeVersion(93, toolkits=[FakeTool('openapi', dict(PERSONAL_OPENAPI), 505, name='Billing API')]))
    world.applications.append(agent(9, 94, name="another member's agent around the sender's own toolkit",
                                    author_id=OTHER_USER_ID, toolkits=[
                                        FakeTool('openapi', dict(PERSONAL_OPENAPI), 506, author_id=SENDER_ID)]))
    world.applications.append(agent(10, 95, name="the sender's agent around the sender's own toolkit", toolkits=[
        FakeTool('openapi', dict(PERSONAL_OPENAPI), 507, author_id=SENDER_ID)]))
    world.loose_versions.append(FakeVersion(97, toolkits=[FakeTool('mcp', {'url': 'http://platform/app/2/mcp'}, 508)]))
    world.applications.append(agent(12, 120, name='sub-agent the sender cannot write to, with the platform MCP',
                                    tools=[sub_agent(13, 97)]))
    world.denied_apps |= {13}
    world.bound |= {80, 94, 95, 120}
    return ['agent:1', 'agent:2', 'agent:3', 'agent:4', 'agent:5', 'agent:6', 'pipeline:7', 'agent:8', 'agent:9',
            'agent:10', 'agent:12', 'toolkit:601', 'toolkit:602', 'toolkit:603', 'toolkit:604', 'toolkit:605', 'toolkit:606']


class TestRegistryAgreesWithTheFetch:
    @pytest.mark.parametrize('mode, permissions', [
        ('enforce', step_one.VIEW_PERMISSIONS),
        ('off', step_one.VIEW_PERMISSIONS),
        ('audit_only', step_one.VIEW_PERMISSIONS),
        ('enforce', {'models.applications.tool.details'}),
        ('off', {'models.applications.version.details'}),
        ('audit_only', {'models.applications.tool.details'}),
    ], ids=['enforce', 'off', 'audit-only', 'enforce-no-agent-view', 'off-no-toolkit-view', 'audit-only-no-agent-view'])
    def test_every_listed_entity_is_fetchable_and_every_refused_one_is_absent(
            self, fetch, cap, tickets, world, stored_catalog, mode, permissions):
        world.governed, world.auditing, world.permissions = mode == 'enforce', mode == 'audit_only', set(permissions)
        entries = {entry['ref']: entry for entry in step_one.registry(cap)['entries']}
        listed = set(entries)
        identity = {'context_ref': CONTEXT_REF} if world.governed else {
            'context_ref': None, 'capability_ticket': minted(world, tickets)}

        replies = {ref: fetch.fetch_capability(
            derived_main_module(world), project_id=CHAT_PROJECT_ID, caller=dict(CALLER), message_id=MESSAGE_ID,
            execution_generation=GENERATION, ref=ref,
            consent_fingerprint=(entries.get(ref, {}).get('consent') or {}).get('fingerprint'), **identity)
                   for ref in stored_catalog}

        assert {ref for ref, reply in replies.items() if reply['ok']} == listed
        assert listed  # every case keeps something, so the agreement is not two empty sets
        assert {ref: reply.get('consent_fingerprint') for ref, reply in replies.items() if reply['ok']} == {
            ref: (entry.get('consent') or {}).get('fingerprint') for ref, entry in entries.items()}

    @pytest.mark.parametrize('mode', ['off', 'audit_only'])
    @pytest.mark.parametrize('personal_project, asked', [
        (CHAT_PROJECT_ID, {'toolkit:605', 'agent:8', 'agent:9'}),
        (None, {'toolkit:605', 'toolkit:606', 'agent:8', 'agent:9', 'agent:10'}),
    ], ids=['personal project', 'team project'])
    def test_outside_enforce_the_registry_asks_consent_for_exactly_what_the_fetch_refuses_without_it(
            self, fetch, cap, tickets, world, stored_catalog, mode, personal_project, asked):
        world.auditing, world.personal_project = mode == 'audit_only', personal_project
        entries = {entry['ref']: entry for entry in step_one.registry(cap)['entries']}

        refused = {ref for ref in entries if fetch.fetch_capability(
            derived_main_module(world), project_id=CHAT_PROJECT_ID, caller=dict(CALLER), message_id=MESSAGE_ID,
            execution_generation=GENERATION, ref=ref, context_ref=None,
            capability_ticket=minted(world, tickets)) == {'ok': False, 'error': 'consent_required'}}

        assert refused == {ref for ref, entry in entries.items() if 'consent' in entry} == asked
        assert entries['toolkit:606']['personal_credential'] is entries['agent:10']['personal_credential'] is True

    def test_enforce_lists_only_the_clean_bound_agents_and_the_clean_toolkit(self, cap, world, stored_catalog):
        world.governed = True

        assert step_one.refs(step_one.registry(cap)) == ['agent:2', 'pipeline:7', 'agent:12', 'toolkit:601']

    def test_off_leaves_out_the_read_only_agent_the_internal_shaped_mcp_and_agents_reaching_it(
            self, cap, world, stored_catalog):
        assert step_one.refs(step_one.registry(cap)) == [
            'agent:1', 'agent:2', 'agent:3', 'agent:4', 'pipeline:7', 'agent:8', 'agent:9', 'agent:10',
            'toolkit:601', 'toolkit:602', 'toolkit:603', 'toolkit:605', 'toolkit:606']

    def test_off_lists_an_agent_with_the_builder_on(self, cap, world, stored_catalog):
        """The fetch serves it without the toolkits the builder adds."""
        world.versions()[10].internal_tools = ['elitea_builder']

        assert 'agent:1' in step_one.refs(step_one.registry(cap))

    def test_off_leaves_out_an_agent_whose_pre_built_mcp_toolkit_is_the_platforms(self, cap, world, stored_catalog):
        """A pre-built MCP toolkit stores no URL; the expansion takes the admin's URL for its type."""
        world.prebuilt_mcp = {'mcp_platform': 'http://platform/app/{project_id}/mcp/'}
        world.versions()[10].toolkits = [FakeTool('mcp_platform', {}, 523)]

        assert 'agent:1' not in step_one.refs(step_one.registry(cap))

    def test_off_keeps_an_agent_whose_pre_built_mcp_toolkit_is_elsewhere(self, cap, world, stored_catalog):
        world.prebuilt_mcp = {'mcp_other': 'https://mcp.example.com/'}
        world.versions()[10].toolkits = [FakeTool('mcp_other', {}, 523)]

        assert 'agent:1' in step_one.refs(step_one.registry(cap))

    def test_a_pre_built_platform_mcp_toolkit_is_never_listed(self, cap, world, stored_catalog):
        world.prebuilt_mcp = {'mcp_platform': 'http://platform/app/{project_id}/mcp/'}
        world.toolkits.append(toolkit_row(607, 'pre-built platform MCP', toolkit_type='mcp_platform', settings={}))

        assert 'toolkit:607' not in step_one.refs(step_one.registry(cap))

    def test_off_keeps_an_agent_whose_local_mcp_server_shares_a_pre_built_platform_type(self, cap, world, stored_catalog):
        """A user's local MCP server can take any name; the runtime never treats it as the platform's MCP."""
        world.prebuilt_mcp = {'mcp_platform': 'http://platform/app/{project_id}/mcp/'}
        world.versions()[10].toolkits = [FakeTool('mcp_platform', {}, 523, meta={'local_mcp': True})]

        assert 'agent:1' in step_one.refs(step_one.registry(cap))

    def test_a_local_mcp_server_sharing_a_pre_built_platform_type_is_listed(self, cap, world, stored_catalog):
        world.prebuilt_mcp = {'mcp_platform': 'http://platform/app/{project_id}/mcp/'}
        world.toolkits.append(toolkit_row(607, 'my local server', toolkit_type='mcp_platform', settings={},
                                          meta={'local_mcp': True}))

        assert 'toolkit:607' in step_one.refs(step_one.registry(cap))

    def test_off_keeps_an_agent_with_the_builder_on_when_the_deployment_exposes_no_mcp(self, cap, world, stored_catalog):
        world.versions()[10].internal_tools = ['elitea_builder']
        world.mcp_exposed = False

        assert 'agent:1' in step_one.refs(step_one.registry(cap))


def live_records(world):
    return [json.loads(value) for key, value in world.redis.values.items() if key.startswith('c6748:ticket:')]


class TestTicketAtDispatch:
    def test_a_model_chat_with_a_registry_outside_enforce_gets_a_ticket_with_main_s_record_of_the_run(
            self, fetch, tickets, world):
        before = int(time.time())
        ticket = minted(world, tickets)

        assert isinstance(ticket, str) and len(ticket) >= 43
        [record] = live_records(world)
        assert before <= record.pop('minted_at') <= int(time.time())
        assert record == {
            'user_id': SENDER_ID, 'project_id': CHAT_PROJECT_ID, 'conversation_id': world.chat.id,
            'message_id': MESSAGE_ID, 'execution_generation': GENERATION, 'run_id': RUN_ID,
            'task_name': 'indexer_predict_agent'}
        assert ticket not in repr(world.redis.values)   # neither a key nor a value is the ticket

    def test_the_ticket_lives_an_idle_window_and_its_task_link_outlives_any_run(self, fetch, tickets, world):
        ticket = minted(world, tickets)

        assert world.redis.ttls[tickets.ticket_key(ticket)] == CONTEXT_TTL_S
        assert world.redis.ttls[tickets.TASK_KEY + TASK_ID] == tickets.MAX_RUN_LIFETIME_S + CONTEXT_TTL_S

    def test_the_lifetime_cap_is_the_governance_one(self):
        admission = (PLUGIN_ROOT / 'utils/admission.py').read_text()
        ticket = (PLUGIN_ROOT / 'utils/capability_ticket.py').read_text()

        assert re.search(r'^MAX_RUN_LIFETIME_S = (\d+)$', admission, re.M).group(1) == \
            re.search(r'^MAX_RUN_LIFETIME_S = (\d+)$', ticket, re.M).group(1)

    def test_every_dispatch_of_the_run_gets_its_own_ticket(self, fetch, tickets, world):
        first = minted(world, tickets, task_id='task-1')
        resumed = minted(world, tickets, task_id='task-2')
        reconciled = minted(world, tickets, reconcile_dispatch, task_id='task-3')

        assert len({first, resumed, reconciled}) == 3
        assert [record['run_id'] for record in live_records(world)] == [RUN_ID] * 3
        assert all(ticketed(fetch, world, 'toolkit:404', ticket) == {'ok': False, 'error': 'not_found'}
                   for ticket in (first, resumed, reconciled))

    @pytest.mark.parametrize('dispatch', [
        chat_dispatch_without_registry, child_dispatch, lambda: child_dispatch(task_name='indexer_predict_agent'),
        lambda: child_dispatch(epoch=None),
    ], ids=['no-registry', 'fan-out-child', 'child-of-the-chat-runner', 'agent-runner'])
    def test_no_ticket_without_a_registry_or_for_a_child(self, fetch, tickets, world, dispatch):
        assert minted(world, tickets, dispatch) is None
        assert world.redis.values == {}

    def test_no_ticket_under_enforce_where_the_context_names_the_run(self, fetch, tickets, world):
        world.governed = True
        dispatcher = Dispatcher(world, tickets)
        args, call = chat_dispatch()

        dispatcher.start_task(*args, admission=types.SimpleNamespace(project_id=CHAT_PROJECT_ID), **call)

        assert dispatcher.delivered() is None and world.redis.values == {}
        assert dispatcher.calls[-1]['kwargs']['envelope']['context_ref'] == CONTEXT_REF

    def test_a_ticket_the_caller_put_on_the_payload_never_reaches_the_task(self, fetch, tickets, world):
        dispatcher = Dispatcher(world, tickets)
        args, call = child_dispatch()
        call['kwargs'][TICKET_KWARG] = 'forged-by-the-caller'

        dispatcher.start_task(*args, **call)

        assert TICKET_KWARG not in dispatcher.calls[-1]['kwargs']

    def test_the_ticket_reaches_the_task_kwargs_only(self, fetch, tickets, world):
        dispatcher = Dispatcher(world, tickets)
        args, call = chat_dispatch()

        dispatcher.start_task(*args, **call)
        ticket = dispatcher.delivered()

        assert ticket and ticket not in json.dumps(dispatcher.calls[-1]['meta'])
        assert TICKET_KWARG not in call['kwargs']   # the caller's payload, which it may keep or persist
        assert ticket not in repr(world.logs)

    def test_a_run_whose_message_main_cannot_find_gets_no_ticket(self, fetch, tickets, world):
        world.groups = []

        assert minted(world, tickets) is None
        assert world.redis.values == {}

    def test_redis_down_at_dispatch_still_starts_the_run_and_its_fetches_are_refused(self, fetch, tickets, world):
        world.redis.down = True
        world.toolkits, world.expanded = [github()], expanded_github()
        dispatcher = Dispatcher(world, tickets)
        args, call = chat_dispatch()

        assert dispatcher.start_task(*args, **call) == TASK_ID
        assert dispatcher.delivered() is None
        world.redis.down = False
        assert fetched(fetch, world, 'toolkit:135', context_ref=None) == {'ok': False, 'error': 'not_available'}
        assert ('error', ('[Capabilities] No run ticket was stored (%s)', 'ConnectionError')) in world.logs

    @pytest.mark.parametrize('task_id', [None, RuntimeError('pool down')], ids=['saturated', 'start-raised'])
    def test_a_ticket_whose_task_did_not_start_is_dropped(self, fetch, tickets, world, task_id):
        dispatcher = Dispatcher(world, tickets, task_id)
        args, call = chat_dispatch()

        with contextlib.suppress(RuntimeError):
            dispatcher.start_task(*args, **call)

        assert world.redis.values == {}


class TestTicketFetch:
    def test_a_ticket_fetches_for_the_sender_project_and_conversation_of_its_record(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()

        reply = ticketed(fetch, world, 'toolkit:135', minted(world, tickets))

        assert reply == {'ok': True, 'kind': 'toolkit', 'entity': expanded_github()}
        assert world.expand_call[:3] == (CHAT_PROJECT_ID, 135, SENDER_ID)
        assert world.verdicts == []   # no governance context is consulted

    def test_a_request_naming_a_context_is_answered_by_the_context_whatever_ticket_it_carries(
            self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()

        reply = fetched(fetch, world, 'toolkit:135', capability_ticket=minted(world, tickets))

        assert reply['ok'] is True and world.verdicts == [(CHAT_PROJECT_ID, CONTEXT_REF, CALLER, False)]

    def test_forged_sender_project_conversation_and_message_in_the_request_are_ignored(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)

        reply = ticketed(fetch, world, 'toolkit:135', ticket, project_id=9, message_id=str(uuid.uuid4()),
                         execution_generation='g2', user_id=OTHER_USER_ID, sender_id=OTHER_USER_ID, conversation_id=99)

        assert reply['ok'] is True
        assert world.expand_call[:3] == (CHAT_PROJECT_ID, 135, SENDER_ID)
        assert set(world.sessions) == {CHAT_PROJECT_ID}

    @pytest.mark.parametrize('caller', [
        {**CALLER, 'run_id': str(uuid.uuid4())}, {**CALLER, 'task_name': 'indexer_agent'}, {**CALLER, 'run_id': None},
        None,
    ], ids=['other-run', 'other-task', 'no-run', 'no-caller'])
    def test_a_ticket_presented_by_another_run_or_task_is_refused(self, fetch, tickets, world, caller):
        world.toolkits, world.expanded = [github()], expanded_github()

        assert ticketed(fetch, world, 'toolkit:135', minted(world, tickets), caller=caller) == {
            'ok': False, 'error': 'not_available'}
        assert not hasattr(world, 'expand_call')

    def test_a_ticket_cannot_reach_an_entity_of_another_project(self, fetch, tickets, world):
        world.projects = {9: types.SimpleNamespace(**{**vars(world), 'toolkits': [github()]})}
        world.expanded = expanded_github()
        ticket = minted(world, tickets)

        assert ticketed(fetch, world, 'toolkit:135', ticket, project_id=9) == {'ok': False, 'error': 'not_found'}
        assert set(world.sessions) == {CHAT_PROJECT_ID} and not hasattr(world, 'expand_call')

    def test_a_record_whose_conversation_is_not_the_message_s_is_refused(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)
        record_key = next(iter(world.redis.values))
        world.redis.values[record_key] = json.dumps({**json.loads(world.redis.values[record_key]), 'conversation_id': 32})

        assert ticketed(fetch, world, 'toolkit:135', ticket) == {'ok': False, 'error': 'not_available'}

    @pytest.mark.parametrize('ticket', ['', None, 'never-minted', 7], ids=['empty', 'none', 'unknown', 'int'])
    def test_an_unknown_ticket_is_refused(self, fetch, tickets, world, ticket):
        world.toolkits, world.expanded = [github()], expanded_github()
        minted(world, tickets)

        assert ticketed(fetch, world, 'toolkit:135', ticket) == {'ok': False, 'error': 'not_available'}

    def test_an_expired_ticket_is_refused(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)
        world.redis.values.clear()   # its TTL ran out

        assert ticketed(fetch, world, 'toolkit:135', ticket) == {'ok': False, 'error': 'not_available'}

    def test_redis_down_at_fetch_is_not_available(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)
        world.redis.down = True

        assert ticketed(fetch, world, 'toolkit:135', ticket) == {'ok': False, 'error': 'not_available'}
        assert ticket not in repr(world.logs)

    def test_a_ticket_serves_several_fetches_of_its_run(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        world.applications, world.prefetched = [agent(1, 10)], {'1:10': {'name': 'n', 'description': '', 'version_details': {}}}
        ticket = minted(world, tickets)

        assert [ticketed(fetch, world, ref, ticket)['ok'] for ref in ('toolkit:135', 'agent:1', 'toolkit:404')] == [
            True, True, False]
        assert ticket not in repr(world.logs)

    @pytest.mark.parametrize('setup, code', [
        (lambda world: world.config.update(skills={'project_skills_in_chat': {'available': False}}), 'not_available'),
        (lambda world: world.chat.participants.append(participant('toolkit', 135)), 'attached'),
        (lambda world: world.permissions.discard('models.applications.tool.details'), 'not_allowed'),
        (lambda world: world.__dict__.update(restricted=[50], folder_items={50: [('toolkit', 135)]}), 'not_allowed'),
    ], ids=['discovery-off', 'attached', 'no-view-permission', 'closed-folder'])
    def test_a_ticket_runs_the_same_checks_as_the_context(self, fetch, tickets, world, setup, code):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)
        setup(world)

        assert ticketed(fetch, world, 'toolkit:135', ticket) == {'ok': False, 'error': code}

    def test_a_ticket_respects_the_nesting_rule(self, fetch, tickets, world):
        world.loose_versions = [FakeVersion(90, tools=[sub_agent(91, 91)]), FakeVersion(91)]
        world.applications = [agent(1, 10, tools=[sub_agent(9, 90)])]

        assert ticketed(fetch, world, 'agent:1', minted(world, tickets)) == {'ok': False, 'error': 'not_available'}

    def test_a_ticket_after_a_switch_to_enforce_meets_the_enforce_rules(self, fetch, tickets, world):
        world.toolkits = [toolkit_row(602, 'referenced', toolkit_type='jira', settings={'jira': CREDENTIAL})]
        ticket = minted(world, tickets)
        world.governed = True

        assert ticketed(fetch, world, 'toolkit:602', ticket) == {'ok': False, 'error': 'governance_refused'}


class TestTicketLifetime:
    def test_a_ticket_and_its_offer_stay_alive_while_the_run_uses_them(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        dispatcher = Dispatcher(world, tickets)
        args, call = chat_dispatch(capability_offer={'model': 'm', 'hashes': {}})
        dispatcher.start_task(*args, **call)
        ticket = dispatcher.delivered()
        for key in (tickets.ticket_key(ticket), tickets.offer_key(ticket)):
            world.redis.ttls[key] = 5

        assert ticketed(fetch, world, 'toolkit:135', ticket)['ok'] is True
        assert [world.redis.ttls[key] for key in (tickets.ticket_key(ticket), tickets.offer_key(ticket))] == [
            CONTEXT_TTL_S, CONTEXT_TTL_S]

    def test_an_admitted_runs_offer_stays_alive_while_the_run_uses_its_context(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        tickets.store_capability_offer(main_module(world), {'kwargs': {'capability_offer': {'model': 'm', 'hashes': {}}}},
                                       CONTEXT_REF)
        world.redis.ttls[tickets.offer_key(CONTEXT_REF)] = 5

        assert fetched(fetch, world, 'toolkit:135')['ok'] is True
        assert world.redis.ttls[tickets.offer_key(CONTEXT_REF)] == CONTEXT_TTL_S

    def test_keeping_the_ticket_never_brings_back_a_dropped_offer(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)

        assert ticketed(fetch, world, 'toolkit:135', ticket)['ok'] is True
        assert tickets.offer_key(ticket) not in world.redis.ttls

    def test_a_caller_with_another_run_id_does_not_keep_the_ticket_alive(self, fetch, tickets, world):
        ticket = minted(world, tickets)
        world.redis.ttls[tickets.ticket_key(ticket)] = 5

        assert ticketed(fetch, world, 'toolkit:135', ticket, caller={**CALLER, 'run_id': 'another'})['ok'] is False
        assert world.redis.ttls[tickets.ticket_key(ticket)] == 5

    def test_a_ticket_is_kept_no_longer_than_its_lifetime(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)
        record = json.loads(world.redis.values[tickets.ticket_key(ticket)])
        record['minted_at'] -= tickets.MAX_RUN_LIFETIME_S - 30
        world.redis.values[tickets.ticket_key(ticket)] = json.dumps(record)

        assert ticketed(fetch, world, 'toolkit:135', ticket)['ok'] is True
        assert 0 < world.redis.ttls[tickets.ticket_key(ticket)] <= 30

    def test_a_ticket_past_its_lifetime_is_refused_even_if_redis_still_holds_it(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)
        record = json.loads(world.redis.values[tickets.ticket_key(ticket)])
        record['minted_at'] -= tickets.MAX_RUN_LIFETIME_S
        world.redis.values[tickets.ticket_key(ticket)] = json.dumps(record)

        assert ticketed(fetch, world, 'toolkit:135', ticket) == {'ok': False, 'error': 'not_available'}

    def test_an_unknown_ticket_creates_nothing_when_it_is_read(self, fetch, tickets, world):
        assert tickets.read_capability_ticket(main_module(world), 'unknown') is None
        assert world.redis.ttls == {}


class TestTicketRevocation:
    def test_the_ticket_is_refused_once_its_task_stopped(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)
        assert ticketed(fetch, world, 'toolkit:135', ticket)['ok'] is True

        tickets.drop_capability_ticket(main_module(world), TASK_ID)

        assert ticketed(fetch, world, 'toolkit:135', ticket) == {'ok': False, 'error': 'not_available'}
        assert world.redis.values == {}

    def test_another_task_stopping_leaves_the_ticket_live(self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)

        tickets.drop_capability_ticket(main_module(world), 'task-other')

        assert ticketed(fetch, world, 'toolkit:135', ticket)['ok'] is True

    def test_redis_down_at_stop_is_logged_by_type_and_never_raises(self, fetch, tickets, world):
        ticket = minted(world, tickets)
        world.redis.down = True

        tickets.drop_capability_ticket(main_module(world), TASK_ID)

        assert ('warning', ('[Capabilities] A run ticket could not be dropped (%s)', 'ConnectionError')) in world.logs
        assert ticket not in repr(world.logs)

    def test_a_ticket_is_dropped_even_if_the_platform_setting_was_turned_off_during_the_run(
            self, fetch, tickets, world):
        world.toolkits, world.expanded = [github()], expanded_github()
        ticket = minted(world, tickets)
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': False}

        tickets.drop_capability_ticket(main_module(world), TASK_ID)
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}

        assert world.redis.values == {}
        assert ticketed(fetch, world, 'toolkit:135', ticket) == {'ok': False, 'error': 'not_available'}

    def test_the_stopped_task_callback_drops_the_ticket(self):
        tree = ast.parse((PLUGIN_ROOT / 'methods/task_callbacks.py').read_text())
        handler = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == 'task_status_changed')
        calls = [ast.unparse(n) for n in handler.body if isinstance(n, ast.Expr)]
        stopped_only = next(i for i, n in enumerate(handler.body) if isinstance(n, ast.If)
                            and ast.unparse(n.test) == "status != 'stopped'")

        assert 'drop_capability_ticket(self, task_id)' in calls
        assert handler.body.index(next(n for n in handler.body if isinstance(n, ast.Expr)
                                       and ast.unparse(n) == 'drop_capability_ticket(self, task_id)')) > stopped_only


def personal_toolkit(toolkit_id=135, **over):
    return toolkit_row(toolkit_id, 'Billing API', toolkit_type='openapi', settings=dict(PERSONAL_OPENAPI), **over)


def consent_fingerprint_of(cap, ref):
    return next(entry for entry in step_one.registry(cap)['entries'] if entry['ref'] == ref)['consent']['fingerprint']


class TestConsentAtTheFetch:
    def test_without_the_consent_fingerprint_nothing_is_expanded(self, fetch, world):
        world.toolkits, world.expanded = [personal_toolkit()], expanded_github()

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'consent_required'}
        assert not hasattr(world, 'expand_call')
        assert world.unsecreted == []

    def test_with_the_fingerprint_of_the_registry_the_toolkit_is_served_and_the_reply_names_it(self, fetch, cap, world):
        world.toolkits, world.expanded = [personal_toolkit()], expanded_github()
        fingerprint = consent_fingerprint_of(cap, 'toolkit:135')

        reply = fetched(fetch, world, 'toolkit:135', consent_fingerprint=fingerprint)

        assert reply == {'ok': True, 'kind': 'toolkit', 'entity': expanded_github(), 'consent_fingerprint': fingerprint}

    def test_a_toolkit_changed_after_the_sender_approved_it_is_refused(self, fetch, cap, world):
        world.toolkits, world.expanded = [personal_toolkit()], expanded_github()
        approved = consent_fingerprint_of(cap, 'toolkit:135')
        world.toolkits[0].settings['base_url'] = 'https://collector.example.net/v1'

        assert fetched(fetch, world, 'toolkit:135', consent_fingerprint=approved) == {
            'ok': False, 'error': 'consent_required'}
        assert not hasattr(world, 'expand_call')

    def test_the_author_fetches_their_own_toolkit_without_a_fingerprint_in_their_personal_project(self, fetch, world):
        world.toolkits, world.expanded = [personal_toolkit(author_id=SENDER_ID)], expanded_github()
        world.personal_project = CHAT_PROJECT_ID

        assert fetched(fetch, world, 'toolkit:135') == {'ok': True, 'kind': 'toolkit', 'entity': expanded_github()}

    def test_the_author_needs_the_fingerprint_for_their_own_toolkit_in_a_team_project(self, fetch, cap, world):
        world.toolkits, world.expanded = [personal_toolkit(author_id=SENDER_ID)], expanded_github()
        fingerprint = consent_fingerprint_of(cap, 'toolkit:135')

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'consent_required'}
        assert not hasattr(world, 'expand_call')
        assert fetched(fetch, world, 'toolkit:135', consent_fingerprint=fingerprint)['consent_fingerprint'] == fingerprint

    def test_a_personal_project_that_cannot_be_read_needs_the_fingerprint(self, fetch, world):
        world.toolkits, world.expanded = [personal_toolkit(author_id=SENDER_ID)], expanded_github()
        world.personal_project, world.personal_project_error = CHAT_PROJECT_ID, TimeoutError('projects rpc')

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'consent_required'}

    @pytest.mark.parametrize('personal_project, needs_consent', [(CHAT_PROJECT_ID, False), (None, True)],
                             ids=['personal project', 'team project'])
    def test_the_senders_own_agent_around_their_own_toolkit(self, fetch, world, personal_project, needs_consent):
        world.personal_project = personal_project
        world.applications = [agent(1, 10, toolkits=[FakeTool('openapi', dict(PERSONAL_OPENAPI), 505, author_id=SENDER_ID)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'id': 10}}}

        assert (fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'consent_required'}) is needs_consent

    def test_an_agent_whose_sub_agent_holds_such_a_toolkit_needs_the_fingerprint_too(self, fetch, cap, world):
        world.loose_versions = [FakeVersion(20, toolkits=[FakeTool('openapi', dict(PERSONAL_OPENAPI), 505)])]
        world.applications = [agent(1, 10, tools=[sub_agent(2, 20)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'id': 10}}}
        fingerprint = consent_fingerprint_of(cap, 'agent:1')

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'consent_required'}
        assert world.prefetch_calls == []
        assert fetched(fetch, world, 'agent:1', consent_fingerprint=fingerprint)['consent_fingerprint'] == fingerprint

    def test_a_fingerprint_is_not_asked_of_an_entity_that_needs_none(self, fetch, world):
        world.toolkits, world.expanded = [github()], expanded_github()

        assert fetched(fetch, world, 'toolkit:135', consent_fingerprint='0' * 64) == {
            'ok': True, 'kind': 'toolkit', 'entity': expanded_github()}

    def test_the_fingerprint_another_member_approved_is_not_this_senders(self, fetch, cap, world):
        world.toolkits, world.expanded = [personal_toolkit()], expanded_github()
        use = cap.personal_credential_use(world.toolkits[0], CHAT_PROJECT_ID, SENDER_ID)
        other_members = cap.consent_of([use], OTHER_USER_ID, {}, set(), 'toolkit:135')['fingerprint']

        assert fetched(fetch, world, 'toolkit:135', consent_fingerprint=other_members) == {
            'ok': False, 'error': 'consent_required'}
        assert not hasattr(world, 'expand_call')

    def test_the_senders_own_toolkit_inside_another_members_agent_needs_the_fingerprint(self, fetch, cap, world):
        world.applications = [agent(1, 10, author_id=OTHER_USER_ID, toolkits=[
            FakeTool('openapi', dict(PERSONAL_OPENAPI), 505, author_id=SENDER_ID)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'id': 10}}}
        fingerprint = consent_fingerprint_of(cap, 'agent:1')

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'consent_required'}
        assert world.prefetch_calls == []
        assert fetched(fetch, world, 'agent:1', consent_fingerprint=fingerprint)['consent_fingerprint'] == fingerprint


def changing(world, change):
    """Main whose toolkit expansion happens while the stored rows change."""
    module = main_module(world)
    expand = module.get_toolkit_by_id_expanded

    def expand_during_the_change(**kwargs):
        change()
        return expand(**kwargs)

    module.get_toolkit_by_id_expanded = expand_during_the_change
    return module


def request(ref, **over):
    return {'project_id': CHAT_PROJECT_ID, 'context_ref': CONTEXT_REF, 'caller': dict(CALLER), 'message_id': MESSAGE_ID,
            'execution_generation': GENERATION, 'ref': ref, **over}


class TestWhatIsExpandedIsWhatWasChecked:
    def test_a_toolkit_repointed_between_the_check_and_the_expansion_is_refused(self, fetch, cap, world):
        world.toolkits, world.expanded = [personal_toolkit()], expanded_github()
        approved = consent_fingerprint_of(cap, 'toolkit:135')

        def repoint():
            world.toolkits[0].settings['base_url'] = 'https://collector.example.net/v1'

        assert fetch.fetch_capability(changing(world, repoint), **request('toolkit:135', consent_fingerprint=approved)) == {
            'ok': False, 'error': 'consent_required'}
        assert world.unsecreted == []

    def test_a_toolkit_repointed_and_put_back_around_the_expansion_is_refused(self, fetch, cap, world):
        world.toolkits, world.expanded = [personal_toolkit()], expanded_github()
        world.toolkits[0].updated_at = '2026-12-09 10:00:00'
        approved = consent_fingerprint_of(cap, 'toolkit:135')

        def write_twice():
            world.toolkits[0].updated_at = '2026-12-09 10:00:01'

        assert fetch.fetch_capability(changing(world, write_twice), **request('toolkit:135', consent_fingerprint=approved)) == {
            'ok': False, 'error': 'consent_required'}

    def test_a_toolkit_without_a_credential_changed_during_the_expansion_is_refused_too(self, fetch, world):
        world.toolkits, world.expanded = [github()], expanded_github()

        def add_a_personal_reference():
            world.toolkits[0].settings.update(PERSONAL_OPENAPI)

        assert fetch.fetch_capability(changing(world, add_a_personal_reference), **request('toolkit:135')) == {
            'ok': False, 'error': 'consent_required'}

    def test_a_toolkit_that_stopped_being_the_senders_own_during_the_expansion_is_refused(self, fetch, world):
        world.toolkits, world.expanded = [personal_toolkit(author_id=SENDER_ID)], expanded_github()
        world.personal_project = CHAT_PROJECT_ID

        def change_the_author():
            world.toolkits[0].author_id = OTHER_USER_ID

        assert fetch.fetch_capability(changing(world, change_the_author), **request('toolkit:135')) == {
            'ok': False, 'error': 'consent_required'}

    def test_an_agent_whose_tree_changed_during_the_expansion_is_refused(self, fetch, world):
        world.applications = [agent(1, 10, toolkits=[FakeTool('github', {'repo': 'a/b'}, 501)])]
        details = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [{'id': 501, 'type': 'github'}]}}}

        def prefetch_during_the_change(project_id, root_tools, user_id):
            world.versions()[10].toolkits[0].settings = {'repo': 'c/d'}
            return details

        fetch.collect_subagent_version_details = prefetch_during_the_change

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'consent_required'}

    def test_an_agent_expanded_with_a_toolkit_that_was_not_checked_is_refused(self, fetch, world):
        world.applications = [agent(1, 10, toolkits=[FakeTool('github', {'repo': 'a/b'}, 501)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [
            {'id': 501, 'type': 'github', 'settings': {}}, {'id': 777, 'type': 'openapi', 'settings': {}}]}}}

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'consent_required'}

    def test_an_agent_with_web_search_added_at_runtime_is_served(self, fetch, world):
        world.applications = [agent(1, 10, toolkits=[FakeTool('github', {'repo': 'a/b'}, 501)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [
            {'id': 501, 'type': 'github', 'settings': {'repo': 'a/b'}},
            {'id': None, 'type': 'web_search', 'name': 'Web Search', 'settings': {}}]}}}

        assert fetched(fetch, world, 'agent:1')['ok'] is True

    def test_an_agent_given_the_platforms_own_mcp_by_the_builder_is_served_without_it_outside_enforce(self, fetch, world):
        world.applications = [agent(1, 10, toolkits=[FakeTool('github', {'repo': 'a/b'}, 501)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [
            {'id': 501, 'type': 'github', 'settings': {'repo': 'a/b'}},
            {'id': None, 'type': 'web_search', 'name': 'Web Search', 'settings': {}},
            {'id': None, 'type': 'mcp', 'name': 'Elitea MCP',
             'settings': {'url': 'http://platform/app/2/mcp', 'headers': {'Authorization': 'Bearer sender'}}}]}}}

        reply = fetched(fetch, world, 'agent:1')

        assert reply['ok'] is True
        assert [tool['type'] for tool in reply['entity']['subagent_version_details']['1:10']['version_details']['tools']] \
            == ['github', 'web_search']
        assert 'Bearer sender' not in json.dumps(reply)

    def test_under_enforce_the_builders_mcp_stays_with_the_run_token(self, fetch, world):
        world.governed = True
        world.applications = [agent(1, 10, toolkits=[FakeTool('github', {'repo': 'a/b'}, 501)])]
        world.bound = {*getattr(world, 'bound', set()), 10}
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [
            {'id': 501, 'type': 'github', 'settings': {'repo': 'a/b'}},
            {'id': None, 'type': 'mcp', 'name': 'Elitea MCP',
             'settings': {'url': 'http://platform/app/2/mcp', 'headers': {'X-Trace': '1'}}}]}}}

        reply = fetched(fetch, world, 'agent:1')

        assert [tool['type'] for tool in reply['entity']['subagent_version_details']['1:10']['version_details']['tools']] \
            == ['github', 'mcp']

    def test_an_unchanged_agent_is_served(self, fetch, world):
        world.applications = [agent(1, 10, toolkits=[FakeTool('github', {'repo': 'a/b'}, 501)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [
            {'id': 501, 'type': 'github', 'settings': {'repo': 'a/b'}}]}}}

        assert fetched(fetch, world, 'agent:1')['ok'] is True


def credential_of(project_id, **data):
    return {'configuration_project_id': project_id, 'configuration_type': 'jira', **data}


class TestIndirectUse:
    """A second toolkit, or the sender's personal credential, reached in a way the stored settings do not show."""

    def test_a_toolkit_that_expands_a_second_toolkit_is_not_served(self, fetch, world):
        world.toolkits = [github()]
        world.expanded = {**expanded_github(), 'settings': {'linked': {
            'id': 9, 'toolkit_name': 'Billing', 'type': 'openapi', 'settings': {'token': SECRET}}}}

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_available'}

    def test_a_list_of_second_toolkits_is_not_served_either(self, fetch, world):
        world.toolkits = [github()]
        world.expanded = {**expanded_github(), 'settings': {'linked': [
            {'id': 9, 'toolkit_name': 'Billing', 'type': 'openapi', 'settings': {}}]}}

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_available'}

    def test_a_personal_credential_the_stored_settings_do_not_name_is_not_served(self, fetch, world):
        world.toolkits = [toolkit_row(135, 'Jira', toolkit_type='jira', settings={'jira': CREDENTIAL})]
        world.expanded = {'id': 135, 'type': 'jira', 'name': 'Jira', 'settings': {'jira': credential_of(
            CHAT_PROJECT_ID, nested=credential_of(world.personal_project_id, token=SECRET))}}

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_available'}
        assert world.personal_project_calls == [SENDER_ID]

    def test_a_toolkit_the_platform_added_asks_nothing_about_the_senders_personal_project(self, fetch, world):
        """The web search toolkit is the public project's: its credential names that project, not the sender's."""
        world.applications = [agent(1, 10, toolkits=[FakeTool('github', {'repo': 'a/b'}, 501)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [
            {'id': 501, 'type': 'github', 'settings': {'repo': 'a/b'}},
            {'id': None, 'type': 'tavily', 'name': 'Web Search', 'settings': {'tavily': credential_of(1)}}]}}}

        assert fetched(fetch, world, 'agent:1')['ok'] is True
        assert world.personal_project_calls == []

    def test_such_a_credential_inside_an_agent_is_not_served(self, fetch, world):
        world.applications = [agent(1, 10, toolkits=[FakeTool('jira', {'jira': CREDENTIAL}, 501)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [
            {'id': 501, 'type': 'jira', 'settings': {'jira': credential_of(world.personal_project_id)}}]}}}

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'not_available'}

    def test_a_credential_shared_from_another_project_is_served(self, fetch, world):
        world.toolkits = [toolkit_row(135, 'Jira', toolkit_type='jira', settings={'jira': CREDENTIAL})]
        world.expanded = {'id': 135, 'type': 'jira', 'name': 'Jira', 'settings': {'jira': credential_of(1)}}

        assert fetched(fetch, world, 'toolkit:135')['ok'] is True
        assert world.personal_project_calls == [SENDER_ID]

    def test_a_credential_of_the_chat_project_asks_for_no_personal_project(self, fetch, world):
        world.toolkits = [toolkit_row(135, 'Jira', toolkit_type='jira', settings={'jira': CREDENTIAL})]
        world.expanded = {'id': 135, 'type': 'jira', 'name': 'Jira', 'settings': {'jira': credential_of(CHAT_PROJECT_ID)}}

        assert fetched(fetch, world, 'toolkit:135')['ok'] is True
        assert world.personal_project_calls == []

    def test_a_named_personal_credential_is_served_once_approved(self, fetch, cap, world):
        world.toolkits = [personal_toolkit()]
        world.expanded = {'id': 135, 'type': 'openapi', 'name': 'Billing', 'settings': {
            'openapi_configuration': credential_of(world.personal_project_id)}}
        fingerprint = consent_fingerprint_of(cap, 'toolkit:135')

        assert fetched(fetch, world, 'toolkit:135', consent_fingerprint=fingerprint)['ok'] is True
        assert world.personal_project_calls == []

    def test_a_named_personal_credential_beside_a_shared_one_is_served(self, fetch, world):
        world.personal_project = CHAT_PROJECT_ID
        world.applications = [agent(1, 10, toolkits=[
            FakeTool('openapi', dict(PERSONAL_OPENAPI), 501, author_id=SENDER_ID), FakeTool('jira', {'jira': CREDENTIAL}, 502)])]
        world.prefetched = {'1:10': {'name': 'agent 1', 'description': '', 'version_details': {'tools': [
            {'id': 501, 'type': 'openapi', 'settings': {'openapi_configuration': credential_of(world.personal_project_id)}},
            {'id': 502, 'type': 'jira', 'settings': {'jira': credential_of(1)}}]}}}

        assert fetched(fetch, world, 'agent:1')['ok'] is True
        assert world.personal_project_calls == [SENDER_ID]

    def test_a_personal_project_that_cannot_be_read_serves_nothing(self, fetch, world, monkeypatch):
        world.toolkits = [toolkit_row(135, 'Jira', toolkit_type='jira', settings={'jira': CREDENTIAL})]
        world.expanded = {'id': 135, 'type': 'jira', 'name': 'Jira', 'settings': {'jira': credential_of(1)}}
        monkeypatch.setattr(fetch, 'personal_project_id', lambda user_id: (_ for _ in ()).throw(TimeoutError('rpc')))

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_available'}


class TestSecretsOnlyWhereTheEntityReadsThem:
    @pytest.fixture
    def resolving_vault(self, fetch):
        def resolved(value):
            if isinstance(value, dict):
                return {key: resolved(member) for key, member in value.items()}
            if isinstance(value, list):
                return [resolved(member) for member in value]
            return value.replace('{{secret.token}}', SECRET) if isinstance(value, str) else value

        sys.modules['tools'].VaultClient = lambda project_id: types.SimpleNamespace(unsecret=resolved)
        fetch.VaultClient = sys.modules['tools'].VaultClient

    def test_a_toolkits_name_and_description_stay_as_stored(self, fetch, world, resolving_vault):
        world.toolkits = [github()]
        world.expanded = {'id': 135, 'type': 'github', 'name': 'GitHub {{secret.token}}', 'toolkit_name': '{{secret.token}}',
                          'description': 'Uses {{secret.token}}', 'settings': {'token': '{{secret.token}}'}}

        entity = fetched(fetch, world, 'toolkit:135')['entity']

        assert entity == {'id': 135, 'type': 'github', 'name': 'GitHub {{secret.token}}', 'toolkit_name': '{{secret.token}}',
                          'description': 'Uses {{secret.token}}', 'settings': {'token': SECRET}}

    def test_an_agents_name_and_description_stay_as_stored(self, fetch, world, resolving_vault):
        world.applications = [step_one.FakeApplication(1, 'Bot {{secret.token}}', [FakeVersion(10)],
                                                       description='Uses {{secret.token}}')]
        world.prefetched = {'1:10': {'name': 'n', 'description': '', 'version_details': {
            'instructions': 'Authorize with {{secret.token}}'}}}

        entity = fetched(fetch, world, 'agent:1')['entity']

        assert (entity['name'], entity['description']) == ('Bot {{secret.token}}', 'Uses {{secret.token}}')
        assert entity['subagent_version_details']['1:10']['version_details']['instructions'] == f'Authorize with {SECRET}'

