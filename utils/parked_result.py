"""Keep a parked parent's result (#7960) away from REST callers: follow the fan-out or show a safe view."""
import math
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

MAX_WAVES = 8
POLL_INTERVAL_S = 1.0
PARKED_ERROR = 'agent sub-agent fan-out did not finish'


@dataclass
class ParkIO:
    """Read-only view of a fan-out: observing it never stops or cancels anything."""
    pointer: Callable[[str, str], Optional[dict]]
    epoch_children: Callable[[str, str], dict]
    cancelled: Callable[[str, str], bool]
    join: Callable[[str, float], Any]
    sleep: Callable[[float], Any] = time.sleep
    clock: Callable[[], float] = time.monotonic


def platform_park_io(module) -> ParkIO:
    def _join(task_id, timeout):
        return module.task_node.join_task(task_id, timeout=max(math.ceil(timeout), 1))
    return ParkIO(
        pointer=module.parallel_dispatch_reconcile_pointer,
        epoch_children=module.parallel_dispatch_epoch_children,
        cancelled=module._parallel_epoch_cancelled,  # pylint: disable=W0212
        join=_join,
    )


def parked_inner(result: Any) -> Optional[dict]:
    if not isinstance(result, dict):
        return None
    inner = result.get('result', result)
    return inner if isinstance(inner, dict) and inner.get('parallel_parked') else None


def _safe(call, *args, default=None):
    try:
        return call(*args)
    except Exception:  # noqa: BLE001 - a Redis blip reads as "not known yet"
        return default


def _view(inner: dict, io: ParkIO, phase: str = 'parked', pointer: Optional[dict] = None) -> dict:
    """``{phase, children, next_task_id}``, same shape as the #7961 snapshot."""
    thread_id, epoch = inner.get('thread_id'), inner.get('dispatch_epoch')
    if pointer is None and thread_id and epoch:
        pointer = _safe(io.pointer, thread_id, epoch)
    children = (pointer or {}).get('children') or (
        _safe(io.epoch_children, thread_id, epoch, default={}) if thread_id and epoch else {}) or {}
    return {
        'phase': phase,
        'children': [{'task_id': task_id} for task_id in children.values()],
        'next_task_id': (pointer or {}).get('task_id'),
    }


def follow_parked(result: Any, *, deadline: float, io: ParkIO) -> Any:
    """The final answer of a parked run, waiting until ``deadline``; else an error plus the safe view."""
    for _ in range(MAX_WAVES + 1):
        inner = parked_inner(result)
        if inner is None:
            return result
        thread_id, epoch = inner.get('thread_id'), inner.get('dispatch_epoch')
        if not (thread_id and epoch):
            return {'error': f'{PARKED_ERROR} (not_reconcilable)', **_view(inner, io, 'failed')}
        pointer = None
        while pointer is None:
            pointer = _safe(io.pointer, thread_id, epoch)
            if pointer is not None:
                break
            if _safe(io.cancelled, thread_id, epoch, default=False):
                return {'error': f'{PARKED_ERROR} (cancelled)', **_view(inner, io, 'cancelled')}
            if io.clock() >= deadline:
                return {'error': f'{PARKED_ERROR} (timeout)', **_view(inner, io)}
            io.sleep(min(POLL_INTERVAL_S, max(deadline - io.clock(), 0)))
        remaining = deadline - io.clock()
        joined = io.join(pointer['task_id'], remaining) if pointer.get('task_id') and remaining > 0 else ...
        if joined is ...:
            # The run goes on; the caller can poll next_task_id
            return {'error': f'{PARKED_ERROR} (timeout)', **_view(inner, io, pointer=pointer)}
        if (parked_inner(joined) or {}).get('dispatch_epoch') == epoch:
            # Re-parked on the same epoch (e.g. a child left paused): nothing more will run
            return {'error': f'{PARKED_ERROR} (stalled)', **_view(inner, io, 'failed', pointer=pointer)}
        result = joined
    return {'error': f'{PARKED_ERROR} (too_many_waves)', 'phase': 'failed', 'children': [], 'next_task_id': None}


def resolve_task_chain(task_id: str, status: Any, result: Any, *, status_of, result_of, io: ParkIO) -> dict:
    """``{status, result, final_task_id}`` for a poll whose task may have parked (follows reconciles)."""
    current, seen = task_id, {task_id}
    for _ in range(MAX_WAVES + 1):
        inner = parked_inner(result)
        if inner is None:
            if current != task_id and status in (None, 'pending'):
                status = 'running'  # the reconcile task has not started yet
            return {'status': status, 'result': None if result is ... else result, 'final_task_id': current}
        view = _view(inner, io)
        if not view['next_task_id']:
            thread_id, epoch = inner.get('thread_id'), inner.get('dispatch_epoch')
            if thread_id and epoch and _safe(io.cancelled, thread_id, epoch, default=False):
                return {'status': 'stopped', 'result': {**view, 'phase': 'cancelled'}, 'final_task_id': current}
            return {'status': 'running', 'result': view, 'final_task_id': current}
        if view['next_task_id'] in seen:
            # The epoch points back at a task already walked: it re-parked with nothing left to run
            return {'status': 'error', 'result': {**view, 'phase': 'failed', 'error': f'{PARKED_ERROR} (stalled)'},
                    'final_task_id': current}
        current = view['next_task_id']
        seen.add(current)
        try:
            status, result = status_of(current), result_of(current)
        except Exception:  # noqa: BLE001 - a just-started reconcile may not be readable yet
            return {'status': 'running', 'result': None, 'final_task_id': current}
    return {'status': 'error', 'result': {'phase': 'failed', 'error': f'{PARKED_ERROR} (too_many_waves)',
                                          'children': [], 'next_task_id': None}, 'final_task_id': current}
