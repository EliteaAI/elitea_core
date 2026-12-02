"""#7832 decision 5: a schedule or webhook run resumed after its owner's decision tells the worker the owner is absent.

Contract under test: rpc/chat_all.py `_owner_absent_kwargs` and its place in `continue_predict_sio`,
utils/schedule_runs.py `is_running_in_conversation` on the real models (in-memory SQLite), and the payload that
rpc/application.py `predict_sio` builds.

Run via:
    python tests/run_tests.py unit/test_7832_owner_absent_resume.py -v
"""
import ast
import types

import pytest
from fixtures.cut_source import load_cut

from unit.test_6947_mandate_triggers import env, lift, new_self, ns, wire  # noqa: F401  -- the shared harness fixtures
from unit.test_7011_continue_predict_owner import (
    CHAT_ALL, CONVERSATION_ID, PLAIN_APPROVE_EVENTS, RUN_ID, _continue_predict,
)
from unit._tool_spend_loader import load
from unit.utils.test_7011_schedule_runs_fail import _run, _schedule, runs, session  # noqa: F401

# ruff: noqa: F811

OTHER_CONVERSATION_ID = CONVERSATION_ID + 1
SCHEDULE_RUNS_LEAVES = ('utils/error_text.py', 'utils/schedule_timing.py')


def _running_in(linked_runs):
    """`is_running_in_conversation` that holds for the (run id, conversation id) pairs of running linked runs."""
    asked = []

    def is_running_in_conversation(session, run_id, conversation_id):
        asked.append((session, run_id, conversation_id))
        return (run_id, conversation_id) in linked_runs

    return is_running_in_conversation, asked


def _kwargs_helper(linked_runs):
    """`_owner_absent_kwargs` cut out of rpc/chat_all.py; `asked` records the runs it looked up."""
    is_running_in_conversation, asked = _running_in(linked_runs)
    nodes = [node for node in ast.parse(CHAT_ALL).body if getattr(node, 'name', None) == '_owner_absent_kwargs']
    namespace = load_cut(nodes, {'is_running_in_conversation': is_running_in_conversation}, 'chat_all.py')
    return namespace['_owner_absent_kwargs'], asked


def _conversation(meta):
    return types.SimpleNamespace(id=CONVERSATION_ID, meta=meta)


def test_a_resume_of_the_running_linked_run_passes_owner_absent():
    helper, asked = _kwargs_helper({(RUN_ID, CONVERSATION_ID)})

    assert helper('session', _conversation({'schedule_run_id': RUN_ID}), 'applications_predict_sio') == {
        'owner_absent': True}
    assert asked == [('session', RUN_ID, CONVERSATION_ID)]


def test_a_continue_after_the_linked_run_ended_passes_nothing():
    helper, asked = _kwargs_helper(set())

    assert helper('session', _conversation({'schedule_run_id': RUN_ID}), 'applications_predict_sio') == {}
    assert asked == [('session', RUN_ID, CONVERSATION_ID)]


@pytest.mark.parametrize('meta', [None, {}, {'schedule_id': 3}])
def test_a_chat_that_is_not_a_schedule_run_passes_nothing_and_reads_no_run(meta):
    helper, asked = _kwargs_helper({(RUN_ID, CONVERSATION_ID)})

    assert helper('session', _conversation(meta), 'applications_predict_sio') == {}
    assert asked == []


@pytest.mark.parametrize('rpc_func', ['applications_predict_sio_llm', 'applications_test_toolkit_tool_sio'])
def test_the_other_predict_rpcs_never_get_owner_absent(rpc_func):
    helper, asked = _kwargs_helper({(RUN_ID, CONVERSATION_ID)})

    assert helper('session', _conversation({'schedule_run_id': RUN_ID}), rpc_func) == {}
    assert asked == []


def _resume(meta, linked_runs, **request):
    """The real `continue_predict_sio` with the run lookup of `linked_runs`; the one predict call it made."""
    is_running_in_conversation, _ = _running_in(linked_runs)
    names = {'is_running_in_conversation': is_running_in_conversation, **request.pop('names', {})}
    ((rpc_func, kwargs),) = _continue_predict(meta, PLAIN_APPROVE_EVENTS, names=names, **request)
    return rpc_func, kwargs


@pytest.mark.parametrize('request_values', [
    {'hitl_resume': True},
    {'mcp_auth_resume': True},
], ids=['sensitive-tool approval', 'sign-in resume'])
def test_an_approval_resume_of_a_running_schedule_run_dispatches_owner_absent(request_values):
    rpc_func, kwargs = _resume({'schedule_run_id': RUN_ID}, {(RUN_ID, CONVERSATION_ID)}, **request_values)

    assert rpc_func == 'applications_predict_sio'
    assert kwargs['owner_absent'] is True
    assert kwargs['trigger_source'] == 'chat'


@pytest.mark.parametrize('meta', [None, {}, {'schedule_id': 3}])
def test_a_resume_of_a_plain_chat_dispatches_without_owner_absent(meta):
    _, kwargs = _resume(meta, {(RUN_ID, CONVERSATION_ID)}, hitl_resume=True)

    assert 'owner_absent' not in kwargs


@pytest.mark.parametrize('request_values', [
    {},
    {'token_limit_continuation': True, 'names': {'is_token_limit_continuation': lambda **_: True}},
], ids=['plain Continue', 'token-limit Continue'])
def test_a_continue_after_the_linked_run_finished_dispatches_without_owner_absent(request_values):
    _, kwargs = _resume({'schedule_run_id': RUN_ID}, set(), **request_values)

    assert 'owner_absent' not in kwargs


def test_a_resume_naming_a_run_of_another_conversation_dispatches_without_owner_absent():
    _, kwargs = _resume({'schedule_run_id': RUN_ID}, {(RUN_ID, OTHER_CONVERSATION_ID)}, hitl_resume=True)

    assert 'owner_absent' not in kwargs


def test_continuing_an_llm_participant_dispatches_without_owner_absent():
    rpc_func, kwargs = _resume({'schedule_run_id': RUN_ID}, {(RUN_ID, CONVERSATION_ID)}, hitl_resume=True,
                               names={'CHAT_PREDICT_MAPPER': {'agent': 'applications_predict_sio_llm'}})

    assert rpc_func == 'applications_predict_sio_llm'
    assert 'owner_absent' not in kwargs


def test_an_owner_absent_field_from_the_client_has_no_effect():
    _, kwargs = _resume({}, {(RUN_ID, CONVERSATION_ID)}, hitl_resume=True, owner_absent=True)

    assert 'owner_absent' not in kwargs


@pytest.fixture
def schedule_db(request):
    """(schedule_runs on the real models, its SQLite session), whichever suite ran before."""
    for leaf in SCHEDULE_RUNS_LEAVES:
        load(leaf)
    return request.getfixturevalue('runs'), request.getfixturevalue('session')


@pytest.mark.parametrize('status, expected', [
    ('running', True), ('waiting_for_approval', False), ('completed', False), ('failed', False),
    ('blocked', False), ('cancelled', False)])
def test_only_a_running_run_counts(schedule_db, status, expected):
    runs, session = schedule_db
    run = _run(runs, session, _schedule(runs, session), status=status)
    run.conversation_id = CONVERSATION_ID
    session.flush()

    assert runs.is_running_in_conversation(session, run.id, CONVERSATION_ID) is expected


def test_a_running_run_of_another_conversation_or_none_does_not_count(schedule_db):
    runs, session = schedule_db
    run = _run(runs, session, _schedule(runs, session))
    run.conversation_id = OTHER_CONVERSATION_ID
    session.flush()
    unlinked = _run(runs, session, _schedule(runs, session))

    assert runs.is_running_in_conversation(session, run.id, CONVERSATION_ID) is False
    assert runs.is_running_in_conversation(session, unlinked.id, CONVERSATION_ID) is False
    assert runs.is_running_in_conversation(session, 999, CONVERSATION_ID) is False


@pytest.fixture
def predict_sio(ns, env):
    function, glob = lift("rpc/application.py", "predict_sio",
                          take_trigger_admission=ns.mandate_admission.take_trigger_admission,
                          admission_request_from=ns.pd_admission.admission_request_from,
                          AdmissionDenied=ns.exceptions.AdmissionDenied, SioEvents=types.SimpleNamespace(
                              application_predict="application_predict",
                              chat_predict=types.SimpleNamespace(value="chat_predict")),
                          log=ns.log)
    wire(glob)
    glob["generate_predict_payload"].side_effect = lambda *_, **__: {}
    glob["inspect_and_unsecret"].side_effect = lambda payload, *_, **__: payload
    return function, new_self(ns, env, governed=False)


def _worker_payload(predict_sio, **kwargs):
    function, module = predict_sio
    data = {"project_id": 1, "application_id": 7, "version_id": 70, "message_id": "m-1", "stream_id": "s-1"}
    function(module, sid=None, data=data, user_id=5, trigger_source='chat', **kwargs)
    return module.task_node.start_task.call_args.kwargs["kwargs"]


def test_predict_sio_writes_owner_absent_into_the_worker_payload_when_set(predict_sio):
    payload = _worker_payload(predict_sio, owner_absent=True)

    assert payload['owner_absent'] is True
    assert payload['trigger_source'] == 'chat'


@pytest.mark.parametrize('kwargs', [{}, {'owner_absent': False}], ids=['omitted', 'false'])
def test_predict_sio_leaves_owner_absent_out_of_the_worker_payload_otherwise(predict_sio, kwargs):
    assert 'owner_absent' not in _worker_payload(predict_sio, **kwargs)
