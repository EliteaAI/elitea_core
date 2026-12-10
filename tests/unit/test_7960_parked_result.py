"""#7960: a parked parent's raw result (child launch specs) must never reach a REST caller."""
import importlib.util
import pathlib
import sys
import types

UTILS = pathlib.Path(__file__).resolve().parents[2] / 'utils'


def _load():
    pkg = types.ModuleType('pr_pkg')
    pkg.__path__ = [str(UTILS)]
    sys.modules['pr_pkg'] = pkg
    for name in ('evaluation_dispatch', 'parked_result'):
        spec = importlib.util.spec_from_file_location(f'pr_pkg.{name}', UTILS / f'{name}.py')
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)
    return sys.modules['pr_pkg.parked_result'], sys.modules['pr_pkg.evaluation_dispatch']


pr, ed = _load()

PARKED = {"error": None, "parallel_parked": True, "thread_id": "th", "dispatch_epoch": "e1",
          "parallel_dispatch": [{"child_payload": {"marker": "SECRET"}}]}


def _io(pointer=None, results=None, children=None):
    clock = [0.0]

    def sleep(s):
        clock[0] += s or 1
    return ed.DispatchIO(
        pointer=lambda t, e: pointer.get(e) if pointer else None,
        epoch_children=lambda t, e: children or {},
        join=lambda tid, timeout: {'result': results[tid]},
        task_result=lambda tid: {'result': {'output_text': 'child'}},
        stop_task=lambda tid: None, stop_epoch=lambda t, e: None,
        sleep=sleep, clock=lambda: clock[0])


def _no_secret(obj):
    assert 'SECRET' not in repr(obj)
    assert 'parallel_dispatch' not in repr(obj)


def test_sync_follow_returns_reconciled_answer():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {'a': 'C1'}}},
             results={'T2': {'output_text': 'FINAL', 'error': None}})
    out = pr.follow_parked(PARKED, deadline=100, io=io)
    assert out['output_text'] == 'FINAL'
    _no_secret(out)


def test_sync_follow_reparked_twice():
    reparked = dict(PARKED, dispatch_epoch='e2')
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}, 'e2': {'task_id': 'T3', 'children': {}}},
             results={'T2': reparked, 'T3': {'output_text': 'DONE'}})
    out = pr.follow_parked(PARKED, deadline=100, io=io)
    assert out['output_text'] == 'DONE'
    _no_secret(out)


def test_sync_follow_timeout_gives_safe_view():
    io = _io(children={'a': 'C1', 'b': 'C2'})
    out = pr.follow_parked(PARKED, deadline=3, io=io)
    assert out['phase'] == 'parked' and out['error']
    assert out['next_task_id'] is None
    _no_secret(out)


def test_not_parked_passthrough():
    res = {'output_text': 'x'}
    assert pr.follow_parked(res, deadline=1, io=_io()) is res


def test_poll_chain_running_while_children_live():
    io = _io(children={'a': 'C1'})
    out = pr.resolve_task_chain('T1', status_of=lambda t: 'stopped', result_of=lambda t: PARKED, io=io)
    assert out['status'] == 'running'
    assert out['result'] == {'phase': 'parked', 'children': [{'task_id': 'C1'}], 'next_task_id': None}
    _no_secret(out)


def test_poll_chain_follows_to_reconcile_task():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}})
    results = {'T1': PARKED, 'T2': {'output_text': 'FINAL'}}
    out = pr.resolve_task_chain('T1', status_of=lambda t: 'stopped', result_of=results.get, io=io)
    assert out == {'status': 'stopped', 'result': {'output_text': 'FINAL'}, 'final_task_id': 'T2'}


def test_poll_chain_reconcile_not_started_is_running():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}})
    out = pr.resolve_task_chain('T1', status_of=lambda t: 'stopped' if t == 'T1' else None,
                                result_of={'T1': PARKED}.get, io=io)
    assert out['status'] == 'running'


def test_poll_chain_unreadable_reconcile_is_running():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}})

    def result_of(t):
        if t == 'T2':
            raise KeyError(t)
        return PARKED
    out = pr.resolve_task_chain('T1', status_of=lambda t: 'stopped', result_of=result_of, io=io)
    assert out['status'] == 'running'
