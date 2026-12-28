"""#8047, #8048: the default flag of the versions list, and reading and stopping a run by its task id."""
import ast
import importlib.util
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'plugins.elitea_core'
ME, OTHER, PROJECT = 7, 8, 3


@pytest.fixture()
def load(monkeypatch):
    def stub(name, **attrs):
        module = types.ModuleType(name)
        module.__path__ = []
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)

    def real(name):
        spec = importlib.util.spec_from_file_location(f'{PKG}.{name}', ROOT / (name.replace('.', '/') + '.py'))
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, spec.name, module)
        spec.loader.exec_module(module)
        return module

    def through(*_args, **_kwargs):
        return lambda handler: handler

    for name in ('plugins', PKG, f'{PKG}.api', f'{PKG}.api.v2', f'{PKG}.models', f'{PKG}.models.pd', f'{PKG}.utils'):
        stub(name)
    stub('pylon'); stub('pylon.core'); stub('pylon.core.tools', log=types.SimpleNamespace(exception=lambda *_: None))
    stub('tools', register_openapi=through, config=types.SimpleNamespace(ADMINISTRATION_MODE='a', DEFAULT_MODE='d'),
         db=types.SimpleNamespace(),
         auth=types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=through), current_user=lambda: {'id': ME}),
         api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, with_modes=lambda params: params,
                                         endpoint_metrics=lambda handler: handler))
    stub(f'{PKG}.utils.constants', PROMPT_LIB_MODE='prompt_lib')
    return types.SimpleNamespace(stub=stub, real=real, through=through)


class Node:
    def __init__(self, tasks):
        self.tasks = tasks

    def _task(self, task_id):
        if task_id not in self.tasks:
            raise RuntimeError('Unknown task')
        return self.tasks[task_id]

    def get_task_meta(self, task_id):
        return self._task(task_id)['meta']

    def get_task_status(self, task_id):
        return self._task(task_id)['status']

    def get_task_result(self, task_id):
        result = self._task(task_id).get('result', ...)
        if isinstance(result, Exception):
            raise result
        return result


def task(status='running', user_id=ME, project_id=PROJECT, **meta):
    return {'status': status, 'meta': {'project_id': project_id, 'user_context': {'user_id': user_id}, **meta}}


@pytest.fixture()
def read(load):
    def _read(task_id, tasks, reconciled=None, cancelled=False, parked=None, pause=None):
        load.real('utils.parked_result')
        load.real('utils.run_progress')
        api = load.real('api.v2.task').PromptLibAPI()
        api.module = types.SimpleNamespace(
            task_node=Node(tasks), parallel_dispatch_parked_epoch=lambda task_id: (parked or {}).get(task_id),
            parallel_dispatch_pause=lambda task_id: (pause or {}).get(task_id),
            parallel_dispatch_reconcile_pointer=lambda thread, epoch: reconciled,
            parallel_dispatch_epoch_children=lambda thread, epoch: {},
            _parallel_epoch_cancelled=lambda thread, epoch: cancelled)
        return api.get(PROJECT, task_id)
    return _read


def ended(result=..., **kwargs):
    return {**task(status='stopped', **kwargs), 'result': result}


PARKED = {'parallel_parked': True, 'thread_id': 'th', 'dispatch_epoch': 'e1'}


@pytest.mark.parametrize('run,status,result', [
    (task(), 'running', None),
    (task(status='pending'), 'running', None),
    (ended({'error': None, 'output_text': 'hi'}), 'finished', {'error': None, 'output_text': 'hi'}),
    (ended({'error': 'no model'}), 'failed', {'error': 'no model'}),
    (ended(Exception('Traceback: secret path')), 'failed', {'error': 'The run failed'}),
    (ended({'hitl_interrupt': {'q': 1}}), 'waiting_input', {'hitl_interrupt': {'q': 1}}),
    (ended(), 'stopped', None),
    (ended(PARKED), 'running', None),
], ids=['running', 'pending', 'finished', 'failed', 'crashed', 'paused', 'stopped', 'sub-agents at work'])
def test_the_caller_reads_the_state_and_result_of_their_run(read, run, status, result):
    assert read('t1', {'t1': run}) == {'status': status, 'result': result}


def test_a_run_with_sub_agents_answers_with_its_final_result(read):
    tasks = {'t1': ended(PARKED), 't2': ended({'output_text': 'all'})}
    assert read('t1', tasks, reconciled={'task_id': 't2'}) == {'status': 'finished', 'result': {'output_text': 'all'}}
    assert read('t1', tasks, cancelled=True) == {'status': 'stopped', 'result': None}


@pytest.mark.parametrize('foreign', [
    ended({'output_text': 'x'}, user_id=OTHER), ended({'output_text': 'x'}, project_id=PROJECT + 1),
    {'status': 'stopped', 'meta': {'project_id': PROJECT}, 'result': {'output_text': 'x'}},
], ids=['another user', 'another project', 'no owner'])
def test_the_result_of_someone_else_looks_like_an_unknown_run(read, foreign):
    assert read('t1', {'t1': foreign}) == read('nope', {}) == ({'error': 'No such run'}, 404)


@pytest.fixture()
def stop(load):
    def _stop(task_id, tasks, rows=None, parked=None, reconciled=None):
        """rows: message group uuid -> chat_stop_task answer; returns (answer, stopped tasks, stopped rows)."""
        load.real('utils.parked_result')
        load.real('utils.run_progress')
        stopped, asked = [], []

        def chat_stop_task(project_id, message_group_uuid, user_id, only_unfinished=False):
            assert (project_id, user_id) == (PROJECT, ME)
            assert only_unfinished is (len(asked) == 1)  # chat Stop, asked first, works as before
            asked.append(message_group_uuid)
            return (rows or {}).get(message_group_uuid, {'error': 'Message group not found', 'code': 'NOT_FOUND'})

        api = load.real('api.v2.task').PromptLibAPI()
        api.module = types.SimpleNamespace(
            task_node=Node(tasks), stop_task=stopped.append,
            context=types.SimpleNamespace(rpc_manager=types.SimpleNamespace(
                call=types.SimpleNamespace(chat_stop_task=chat_stop_task))),
            parallel_dispatch_parked_epoch=lambda task_id: (parked or {}).get(task_id),
            parallel_dispatch_reconcile_pointer=lambda thread, epoch: reconciled,
            parallel_dispatch_epoch_children=lambda thread, epoch: {'child': 'c1'},
            _parallel_epoch_cancelled=lambda thread, epoch: False)
        return api.delete(PROJECT, task_id), sorted(stopped), asked
    return _stop


def test_the_caller_stops_their_own_run(stop):
    assert stop('t1', {'t1': task()}) == ((None, 204), ['t1'], ['t1'])


@pytest.mark.parametrize('foreign', [
    task(user_id=OTHER), task(project_id=PROJECT + 1), {'status': 'running', 'meta': {'project_id': PROJECT}},
    task(chat_project_id=PROJECT + 1), task(user_id=OTHER, message_id='row'),
], ids=['another user', 'another project', 'no owner', 'another chat project', 'another user with a history row'])
def test_a_run_of_someone_else_looks_like_an_unknown_one(stop, foreign):
    (body, code), stopped, asked = stop('t1', {'t1': foreign}, rows={'row': {'success': True}})
    unknown, _, _ = stop('nope', {})
    assert (body, code) == unknown and code == 404
    assert stopped == [] and asked == ['t1']


def test_a_run_that_has_ended_is_not_reported_as_stopped(stop):
    (body, code), stopped, _ = stop('t1', {'t1': task(status='stopped')})
    assert (body, code, stopped) == ({'error': 'The run has already ended'}, 400, [])


def test_a_recorded_run_is_stopped_through_its_history_row(stop):
    assert stop('t1', {'t1': task(message_id='row')}, rows={'row': {'success': True}}) == ((None, 204), [], ['t1', 'row'])


def test_a_recorded_run_whose_row_is_gone_is_still_stopped(stop):
    assert stop('t1', {'t1': task(message_id='row')}) == ((None, 204), ['t1'], ['t1', 'row'])


def test_a_parked_run_stops_while_its_sub_agents_work_and_after_they_reported(stop):
    parked = {'t1': {'thread_id': 'th', 'dispatch_epoch': 'e1'}}
    tasks = {'t1': task(status='stopped'), 't2': task()}
    assert stop('t1', tasks, parked=parked)[:2] == ((None, 204), ['t1'])
    assert stop('t1', tasks, parked=parked, reconciled={'task_id': 't2'})[:2] == ((None, 204), ['t1', 't2'])


def pointer(user_id=ME, project_id=PROJECT, **extra):
    return {'thread_id': 'th', 'dispatch_epoch': 'e1', 'project_id': project_id, 'user_context': {'user_id': user_id}, **extra}


def test_a_parked_run_is_stopped_after_arbiter_dropped_its_task(stop):
    assert stop('t1', {}, parked={'t1': pointer()})[:2] == ((None, 204), ['t1'])
    assert stop('t1', {'t2': task()}, parked={'t1': pointer()}, reconciled={'task_id': 't2'})[:2] == ((None, 204), ['t1', 't2'])
    assert stop('t1', {}, parked={'t1': pointer(message_id='row')}, rows={'row': {'success': True}}) == ((None, 204), [], ['t1', 'row'])


def test_a_parked_run_whose_final_task_is_gone_or_not_the_callers_is_not_found(stop):
    for tasks in ({}, {'t2': task(user_id=OTHER)}, {'t2': task(project_id=PROJECT + 1)}):
        (_, code), stopped, _ = stop('t1', tasks, parked={'t1': pointer()}, reconciled={'task_id': 't2'})
        assert (code, stopped) == (404, [])


@pytest.mark.parametrize('owner', [pointer(user_id=OTHER), pointer(project_id=PROJECT + 1), pointer(chat_project_id=PROJECT + 1)])
def test_the_pointer_of_someone_else_is_not_found(stop, owner):
    (_, code), stopped, _ = stop('t1', {}, parked={'t1': owner})
    assert (code, stopped) == (404, [])


def test_a_chat_reply_is_stopped_as_before(stop):
    assert stop('mg', {}, rows={'mg': {'success': True}}) == ((None, 204), [], ['mg'])
    refused = {'error': 'not yours', 'code': 'FORBIDDEN'}
    assert stop('mg', {'mg': task()}, rows={'mg': refused}) == (({'error': 'not yours'}, 403), [], ['mg'])


@pytest.mark.parametrize('chosen', [0, 1, None])
def test_the_versions_list_marks_the_default_one(load, chosen):
    versions = [types.SimpleNamespace(id=10 + n, author_id=None) for n in range(2)]
    application = types.SimpleNamespace(
        versions=versions, get_default_version=lambda: None if chosen is None else versions[chosen])

    class Session:
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def query(self, _): return self
        def options(self, *_): return self
        def get(self, _): return application

    class ListModel:
        @staticmethod
        def model_validate(version, context):
            return types.SimpleNamespace(model_dump=lambda mode: {'id': version.id})

    load.stub('flask', request=None)
    load.stub('sqlalchemy'); load.stub('sqlalchemy.orm', joinedload=None, selectinload=lambda _: None)
    load.stub(f'{PKG}.models.pd.version', ApplicationVersionDetailModel=None, ApplicationVersionListModel=ListModel,
              ApplicationVersionCreateModel=None)
    load.stub(f'{PKG}.models.all', Application=types.SimpleNamespace(versions=None), ApplicationVersion=None)
    for name, attrs in {
        'authors': ['get_authors_data'], 'create_utils': ['create_version'],
        'conversation_starters_utils': ['enforce_conversation_starters_limit', 'limit_error_response'],
        'discovery_switch': ['with_inherited_discovery_switch'], 'discovery_switch_store': ['read_version_switch'],
    }.items():
        load.stub(f'{PKG}.utils.{name}', **dict.fromkeys(attrs))
    sys.modules[f'{PKG}.utils.conversation_starters_utils'].ConversationStartersLimitError = Exception
    load.stub(f'{PKG}.utils.folder_access', require_folder_access=load.through, APPLICATION_ENTITY_TYPES=[])
    module = load.real('api.v2.versions')
    module.db.with_project_schema_session = lambda _: Session()
    assert module.ProjectAPI().get(PROJECT, 1) == [
        {'id': 10 + n, 'is_default': n == chosen} for n in range(2)]


def test_a_run_whose_sub_agents_wait_for_a_person_says_so(read):
    asked = {'hitl_interrupt': {'q': 1}}
    assert read('t1', {}, parked={'t1': pointer()}, pause={'t1': asked}) == {'status': 'waiting_input', 'result': asked}
    again = {'t1': pointer(), 't2': pointer(dispatch_epoch='e2')}
    assert read('t2', {}, parked=again, pause={'t2': asked}) == {'status': 'waiting_input', 'result': asked}


def test_a_run_with_sub_agents_is_readable_after_arbiter_dropped_its_task(read):
    parked = {'t1': pointer()}
    assert read('t1', {}, parked=parked) == {'status': 'running', 'result': None}
    done = {'t2': ended({'output_text': 'all'})}
    assert read('t1', done, parked=parked, reconciled={'task_id': 't2'}) == {'status': 'finished', 'result': {'output_text': 'all'}}


def test_a_run_whose_final_task_is_gone_or_not_the_callers_is_not_readable(read):
    for tasks in ({}, {'t2': ended({'output_text': 'x'}, user_id=OTHER)}, {'t2': ended({'output_text': 'x'}, project_id=PROJECT + 1)}):
        assert read('t1', tasks, parked={'t1': pointer()}, reconciled={'task_id': 't2'}) == ({'error': 'No such run'}, 404)
    for owner in (pointer(user_id=OTHER), pointer(project_id=PROJECT + 1)):
        assert read('t1', {}, parked={'t1': owner}, pause={'t1': {'hitl_interrupt': {}}}) == ({'error': 'No such run'}, 404)


def _function(path, name, **names):
    """One function of a module, run without the module's imports."""
    tree = ast.parse((ROOT / path).read_text())
    node = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name)
    node.decorator_list = []
    exec(compile(ast.Module([node], []), path, 'exec'), names)  # pylint: disable=W0122
    return names[name]


ASKED = {'q': 1}


@pytest.mark.parametrize('row,stopped', [
    ({'is_streaming': False, 'meta': {}}, False),
    ({'is_streaming': True, 'meta': {}}, True),
    ({'is_streaming': False, 'meta': {'hitl_interrupts': [ASKED]}}, True),
    ({'is_streaming': False, 'meta': {'authorization_requests': [ASKED]}}, True),
], ids=['finished', 'running', 'waits for a decision', 'waits for a login'])
@pytest.mark.parametrize('only_unfinished', [True, False])
def test_a_finished_history_row_is_refused_only_for_a_run(load, row, stopped, only_unfinished):
    group = types.SimpleNamespace(**row, task_id='t1', message_items=['answer'], conversation=types.SimpleNamespace(author_id=ME, meta={}, id=1))

    class Session:
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def query(self, *_): return self
        def filter(self, *_): return self
        def with_for_update(self, **_): return self
        def first(self): return group

    class Stopped(Exception):
        """The task was stopped; what follows in the function is not under test."""

    def stop_task(_task_id):
        raise Stopped

    model = types.SimpleNamespace(uuid=None)
    function = _function(
        'rpc/chat_all.py', 'chat_stop_task', db=types.SimpleNamespace(get_session=lambda _: Session()),
        ConversationMessageGroup=model,
        pending_interrupts=load.real('utils.parallel_hitl').pending_interrupts,
        pending_authorization_requests=load.real('utils.toolkit_authorization').pending_authorization_requests)
    module = types.SimpleNamespace(stop_task=stop_task)
    if stopped or not only_unfinished:
        with pytest.raises(Stopped):
            function(module, PROJECT, 'row', ME, only_unfinished=only_unfinished)
    else:
        assert function(module, PROJECT, 'row', ME, only_unfinished=True)['code'] == 'NO_TASK'
        assert group.is_streaming is False and group.meta == {}


@pytest.mark.parametrize('sent,owner,expected', [
    ({'model_name': 'shared'}, 1, 1),
    ({'model_name': 'shared'}, None, None),
    ({'model_name': 'shared', 'model_project_id': 9}, 1, 9),
    ({'model_name': 'shared', 'selection': {'mode': 'fixed'}}, 1, None),
], ids=['shared model', 'lookup failed', 'project named', 'explicit selection'])
def test_a_pipeline_run_with_a_shared_model_names_the_project_that_owns_it(sent, owner, expected):
    class Stop(Exception):
        """The request was built."""

    built = {}

    class Request:
        @staticmethod
        def model_validate(data):
            built.update(data)
            return data

    def payload(*_args, **_kwargs):
        raise Stop
    function = _function(
        'methods/pipeline_run.py', 'do_pipeline_run', YAML_MAX_SIZE=100, validate_yaml_from_str=lambda _: {'entry_point': 'a'},
        resolve_model=lambda project_id, name: (None, owner), llm_settings_family_conflict=lambda *_: False,
        ApplicationChatRequest=Request, generate_predict_payload=payload, PredictPayloadError=KeyError)
    with pytest.raises(Stop):
        function(None, PROJECT, ME, {'yaml': 'x', 'llm_settings': sent})
    assert built['llm_settings'].get('model_project_id') == expected
    assert built['version_details']['llm_settings'].get('model_project_id') == expected
