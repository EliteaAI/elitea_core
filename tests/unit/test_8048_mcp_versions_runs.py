"""#8047, #8048: the default flag of the versions list, and reading and stopping a run by its task id."""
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
    def _read(task_id, tasks, reconciled=None, cancelled=False):
        load.real('utils.parked_result')
        load.real('utils.run_progress')
        api = load.real('api.v2.task').PromptLibAPI()
        api.module = types.SimpleNamespace(
            task_node=Node(tasks), parallel_dispatch_parked_epoch=lambda _: None,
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

        def chat_stop_task(project_id, message_group_uuid, user_id):
            assert (project_id, user_id) == (PROJECT, ME)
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
