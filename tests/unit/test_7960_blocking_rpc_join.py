"""#7960 follow-up: blocking predict_sio / predict_sio_llm must follow a parked fan-out, not return it."""
import ast
import importlib.util
import pathlib
import sys
import time
import types

ROOT = pathlib.Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location('plugins_elitea_core_parked_7960b', ROOT / 'utils' / 'parked_result.py')
pr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pr)

PARKED = {"error": None, "parallel_parked": True, "thread_id": "th", "dispatch_epoch": "e1",
          "parallel_dispatch": [{"child_payload": {"marker": "SECRET"}}]}


def _load_join(cancelled):
    # Only _join_blocking is taken from rpc/application.py; the module's imports are not needed
    tree = ast.parse((ROOT / 'rpc' / 'application.py').read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_join_blocking')
    pkg = types.ModuleType('stubpkg_7960b'); pkg.__path__ = []
    utils = types.ModuleType('stubpkg_7960b.utils'); utils.__path__ = []
    sys.modules.update({'stubpkg_7960b': pkg, 'stubpkg_7960b.utils': utils,
                        'stubpkg_7960b.utils.parked_result': pr})
    ns = {'time': time, '__package__': 'stubpkg_7960b.rpc', '__name__': 'stubpkg_7960b.rpc.application',
          '_cancel_abandoned_task': lambda module, task_id, timeout, label: cancelled.append(task_id)}
    exec(compile(ast.Module([fn], []), 'rpc/application.py', 'exec'), ns)  # noqa: S102 - test-only loader
    return ns['_join_blocking']


def _module(first, io):
    joins = {'T1': first}
    return types.SimpleNamespace(task_node=types.SimpleNamespace(join_task=lambda tid, timeout: joins[tid]), _io=io)


def _io(pointer=None, results=None, children=None, cancelled=False):
    clock = [0.0]
    return pr.ParkIO(
        pointer=lambda t, e: (pointer or {}).get(e), parked_epoch=lambda tid: None,
        epoch_children=lambda t, e: children or {}, cancelled=lambda t, e: cancelled,
        join=lambda tid, timeout: (results or {}).get(tid, ...),
        sleep=lambda s: clock.__setitem__(0, clock[0] + (s or 1)), clock=lambda: clock[0])


def _run(first, io, timeout=60):
    cancelled = []
    join = _load_join(cancelled)
    pr_platform = pr.platform_park_io
    pr.platform_park_io = lambda module: module._io
    try:
        return join(_module(first, io), 'T1', timeout, 'predict_sio'), cancelled
    finally:
        pr.platform_park_io = pr_platform


def _clean(obj):
    assert 'SECRET' not in repr(obj) and 'parallel_dispatch' not in repr(obj)


def test_plain_result_is_unchanged():
    out, cancelled = _run({'output_text': 'x'}, _io())
    assert out == {'result': {'output_text': 'x'}} and cancelled == []


def test_plain_timeout_keeps_contract():
    out, cancelled = _run(..., _io())
    assert out == {'task_id': 'T1'} and cancelled == ['T1']


def test_parked_returns_reconciled_answer():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}}, results={'T2': {'output_text': 'FINAL'}})
    out, cancelled = _run(dict(PARKED), io)
    assert out == {'result': {'output_text': 'FINAL'}} and cancelled == []


def test_parked_timeout_cancels_parent_and_reconcile():
    # Children done, reconcile T2 still running at the deadline
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}})
    out, cancelled = _run(dict(PARKED), io, timeout=5)
    assert out == {'task_id': 'T1'} and cancelled == ['T2', 'T1']
    _clean(out)


def test_parked_timeout_children_running_cancels_parent():
    out, cancelled = _run(dict(PARKED), _io(children={'a': 'C1'}), timeout=3)
    assert out == {'task_id': 'T1'} and cancelled == ['T1']


def test_parked_failure_is_safe_error():
    io = _io(pointer={'e1': {'task_id': 'T2', 'children': {}}}, results={'T2': dict(PARKED)})
    out, cancelled = _run(dict(PARKED), io)
    assert 'stalled' in out['result']['error'] and cancelled == []
    _clean(out)


def test_parked_cancelled_is_safe_error():
    out, _ = _run(dict(PARKED), _io(cancelled=True))
    assert out['result']['phase'] == 'cancelled'
    _clean(out)
