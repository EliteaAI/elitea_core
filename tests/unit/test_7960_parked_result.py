"""#7960: a parked parent's raw result must never reach a REST caller, and observing it must never stop it."""
import importlib.util
import pathlib

UTILS = pathlib.Path(__file__).resolve().parents[2] / 'utils'
_spec = importlib.util.spec_from_file_location('parked_result_7960', UTILS / 'parked_result.py')
pr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pr)

PARKED = {"error": None, "parallel_parked": True, "thread_id": "th", "dispatch_epoch": "e1",
          "parallel_dispatch": [{"child_payload": {"marker": "SECRET"}}]}


def _io(pointer=None, results=None, children=None, cancelled=False, joins=None, parked=None):
    clock = [0.0]

    def sleep(s):
        clock[0] += s or 1

    def join(tid, timeout):
        if joins is not None:
            joins.append(tid)
        return (results or {}).get(tid, ...)
    return pr.ParkIO(
        pointer=lambda t, e: (pointer or {}).get(e),
        parked_epoch=lambda tid: (parked or {}).get(tid),
        epoch_children=lambda t, e: children or {},
        cancelled=lambda t, e: cancelled,
        join=join, sleep=sleep, clock=lambda: clock[0])


def _no_park_keys(obj):
    assert 'SECRET' not in repr(obj)
    assert 'parallel_dispatch' not in repr(obj)


def _chain(task_id, status, result, io, statuses=None, results=None):
    return pr.resolve_task_chain(
        task_id, status, result, io=io,
        status_of=lambda t: (statuses or {}).get(t, 'stopped'),
        result_of=lambda t: (results or {})[t])


# --- sync / callback: follow_parked -------------------------------------------------------------

def test_sync_follow_returns_reconciled_answer():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {'a': 'C1'}}},
             results={'T2': {'output_text': 'FINAL', 'error': None}})
    out = pr.follow_parked(PARKED, task_id='T1', deadline=100, io=io)
    assert out.state == pr.FINAL and out.result == {'output_text': 'FINAL', 'error': None}


def test_sync_follow_reparked_twice():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}, 'e2': {'task_id': 'T3', 'children': {}}},
             results={'T2': dict(PARKED, dispatch_epoch='e2'), 'T3': {'output_text': 'DONE'}})
    out = pr.follow_parked(PARKED, task_id='T1', deadline=100, io=io)
    assert (out.state, out.result, out.task_id) == (pr.FINAL, {'output_text': 'DONE'}, 'T3')


def test_sync_follow_timeout_gives_safe_view():
    out = pr.follow_parked(PARKED, task_id='T1', deadline=3, io=_io(children={'a': 'C1', 'b': 'C2'}))
    assert out.state == pr.PENDING and out.task_id == 'T1'
    body = out.error_body()
    assert body['phase'] == 'parked' and 'timeout' in body['error']
    assert body['children'] == [{'task_id': 'C1'}, {'task_id': 'C2'}]
    _no_park_keys(body)


def test_follow_timeout_while_reconcile_runs_points_at_it():
    # The reconcile started but did not finish in time: the caller gets its id to poll
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {'a': 'C1'}}})
    out = pr.follow_parked(PARKED, task_id='T1', deadline=100, io=io)
    # PENDING on T2 tells the sync caller which reconcile to stop with the run
    assert out.state == pr.PENDING and out.task_id == 'T2'
    assert out.error_body()['next_task_id'] == 'T2'
    _no_park_keys(out.error_body())


def test_follow_cancelled_epoch_ends_at_once():
    out = pr.follow_parked(PARKED, task_id='T1', deadline=10_000, io=_io(cancelled=True))
    assert out.state == pr.CANCELLED and 'cancelled' in out.error_body()['error']


def test_follow_has_no_stop_capability():
    # Observation is read-only by construction: nothing to call that stops a task or an epoch
    assert not any('stop' in name for name in pr.ParkIO.__dataclass_fields__)


def test_follow_skips_child_results():
    # REST only needs the reconcile's answer: the children are never joined or read
    joins = []
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {'a': 'C1', 'b': 'C2'}}},
             results={'T2': {'output_text': 'x'}}, joins=joins)
    pr.follow_parked(PARKED, task_id='T1', deadline=100, io=io)
    assert joins == ['T2']


def test_not_parked_passthrough():
    res = {'output_text': 'x'}
    out = pr.follow_parked(res, task_id='T1', deadline=1, io=_io())
    assert out.state == pr.FINAL and out.result is res


# --- async poll: resolve_task_chain ---------------------------------------------------------------

def test_poll_chain_running_while_children_live():
    out = _chain('T1', 'stopped', PARKED, _io(children={'a': 'C1'}))
    assert out['status'] == 'running'
    assert out['result'] == {'phase': 'parked', 'children': [{'task_id': 'C1'}], 'next_task_id': None}
    _no_park_keys(out)


def test_poll_chain_follows_to_reconcile_task():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}})
    out = _chain('T1', 'stopped', PARKED, io, results={'T2': {'output_text': 'FINAL'}})
    assert out == {'status': 'stopped', 'result': {'output_text': 'FINAL'}, 'final_task_id': 'T2'}


def test_poll_chain_reconcile_started_not_finished_is_null_result():
    # Arbiter's "no result yet" sentinel must not reach the JSON response
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}})
    out = _chain('T1', 'stopped', PARKED, io, statuses={'T2': 'running'}, results={'T2': ...})
    assert out == {'status': 'running', 'result': None, 'final_task_id': 'T2'}


def test_poll_own_task_still_running_is_null_result():
    out = _chain('T1', 'running', ..., _io())
    assert out == {'status': 'running', 'result': None, 'final_task_id': 'T1'}


def test_poll_chain_reconcile_not_started_is_running():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}})
    out = _chain('T1', 'stopped', PARKED, io, statuses={'T2': None}, results={'T2': ...})
    assert out['status'] == 'running'


def test_poll_chain_unreadable_reconcile_is_running():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}})
    out = pr.resolve_task_chain('T1', 'stopped', PARKED, io=io, status_of=lambda t: 'stopped',
                                result_of=lambda t: (_ for _ in ()).throw(KeyError(t)))
    assert out['status'] == 'running'


def test_poll_cancelled_epoch_is_terminal():
    out = _chain('T1', 'stopped', PARKED, _io(cancelled=True))
    assert out['status'] == 'stopped' and out['result']['phase'] == 'cancelled'
    _no_park_keys(out)


def test_poll_too_many_waves_is_terminal():
    # Every reconcile parks again: the poll ends with an error instead of "running" forever
    pointer = {f'e{i}': {'task_id': f'T{i + 1}', 'children': {}} for i in range(1, 20)}
    results = {f'T{i + 1}': dict(PARKED, dispatch_epoch=f'e{i + 1}') for i in range(1, 20)}
    out = _chain('T1', 'stopped', PARKED, _io(pointer=pointer), results=results)
    assert out['status'] == 'error' and out['result']['phase'] == 'failed'


def test_poll_reparked_on_same_epoch_is_terminal():
    # A killed child stays paused: the reconcile re-parks on the SAME epoch with no children
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {'a': 'C1'}}})
    out = _chain('T1', 'stopped', PARKED, io, results={'T2': PARKED})
    assert out['status'] == 'error' and 'stalled' in out['result']['error']
    assert out['final_task_id'] == 'T2'
    _no_park_keys(out)


def test_follow_reparked_on_same_epoch_is_terminal():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}}, results={'T2': PARKED})
    out = pr.follow_parked(PARKED, task_id='T1', deadline=100, io=io)
    assert out.state == pr.FAILED and out.reason == 'stalled'
    _no_park_keys(out.error_body())



# --- status-only poll: no result decoding ------------------------------------------------------------

def test_status_poll_never_reads_results():
    # Results are not handed to resolve_status at all: a park is found through the pointer only
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}},
             parked={'T1': {'thread_id': 'th', 'dispatch_epoch': 'e1'}})
    out = pr.resolve_status('T1', 'stopped', status_of=lambda t: 'running', io=io)
    assert out == {'status': 'running', 'result': None, 'final_task_id': 'T2'}


def test_status_poll_plain_task_is_passthrough():
    out = pr.resolve_status('T1', 'stopped', status_of=lambda t: 'stopped', io=_io())
    assert out == {'status': 'stopped', 'result': None, 'final_task_id': 'T1'}


def test_status_poll_follows_finished_reconcile():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}},
             parked={'T1': {'thread_id': 'th', 'dispatch_epoch': 'e1'}})
    out = pr.resolve_status('T1', 'stopped', status_of=lambda t: 'stopped', io=io)
    assert out == {'status': 'stopped', 'result': None, 'final_task_id': 'T2'}


def test_status_poll_children_running():
    io = _io(children={'a': 'C1'}, parked={'T1': {'thread_id': 'th', 'dispatch_epoch': 'e1'}})
    out = pr.resolve_status('T1', 'stopped', status_of=lambda t: 'stopped', io=io)
    assert out['status'] == 'running' and out['result'] is None
