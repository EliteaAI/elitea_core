"""Keep a parked parent's result (#7960) away from REST callers: follow the fan-out or show a safe view."""
from typing import Any, Optional

from .evaluation_dispatch import _PARK_KEYS, MAX_WAVES, RECONCILED, DispatchIO, await_dispatch

PARKED_ERROR = 'agent sub-agent fan-out did not finish'


def parked_inner(result: Any) -> Optional[dict]:
    if not isinstance(result, dict):
        return None
    inner = result.get('result', result)
    return inner if isinstance(inner, dict) and inner.get('parallel_parked') else None


def strip_park_keys(result: Any) -> Any:
    # Park keys are internal coordination state, not part of a run result
    if not isinstance(result, dict):
        return result
    return {k: v for k, v in result.items() if k not in _PARK_KEYS}


def parked_view(inner: dict, io: DispatchIO) -> dict:
    """``{phase, children, next_task_id}`` of a parked result, same shape as the #7961 snapshot."""
    thread_id, epoch = inner.get('thread_id'), inner.get('dispatch_epoch')
    pointer, children = None, {}
    if thread_id and epoch:
        try:
            pointer = io.pointer(thread_id, epoch)
            children = (pointer or {}).get('children') or io.epoch_children(thread_id, epoch) or {}
        except Exception:  # noqa: BLE001 - the view is best-effort
            pass
    return {
        'phase': 'parked',
        'children': [{'task_id': task_id} for task_id in children.values()],
        'next_task_id': (pointer or {}).get('task_id'),
    }


def follow_parked(result: Any, *, deadline: float, io: DispatchIO) -> dict:
    """The final answer of a parked run, waiting until ``deadline``; else an error plus the safe view."""
    inner = parked_inner(result)
    if inner is None:
        return result
    dispatch = await_dispatch({'result': inner}, deadline=deadline, io=io)
    if dispatch['state'] == RECONCILED and dispatch['result']:
        return strip_park_keys(dispatch['result']['result'])
    return {'error': f"{PARKED_ERROR} ({dispatch['state']})", **parked_view(inner, io)}


def resolve_task_chain(task_id: str, *, status_of, result_of, io: DispatchIO) -> dict:
    """``{status, result, final_task_id}`` for a poll on a task that may have parked (follows reconciles)."""
    current = task_id
    for _ in range(MAX_WAVES + 1):
        try:
            status, result = status_of(current), result_of(current)
        except Exception:  # noqa: BLE001 - a just-started reconcile may not be readable yet
            if current == task_id:
                raise
            return {'status': 'running', 'result': None, 'final_task_id': current}
        inner = parked_inner(result)
        if inner is None:
            if current != task_id and status in (None, 'pending'):
                status = 'running'  # the reconcile task has not started yet
            return {'status': status, 'result': result, 'final_task_id': current}
        view = parked_view(inner, io)
        if not view['next_task_id']:
            return {'status': 'running', 'result': view, 'final_task_id': current}
        current = view['next_task_id']
    return {'status': 'running', 'result': {'phase': 'parked', 'children': [], 'next_task_id': current},
            'final_task_id': current}
