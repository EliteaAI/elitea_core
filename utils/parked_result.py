"""Keep a parked parent's result (#7960) away from REST callers: follow the fan-out or show a safe view."""
import math
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

MAX_WAVES = 8
POLL_INTERVAL_S = 1.0
PARKED_ERROR = 'agent sub-agent fan-out did not finish'

#: ``Outcome.state`` values
FINAL = 'final'            # a non-parked result: the run's answer
PENDING = 'pending'        # still running (poll) or out of time (follow); ``task_id`` is the task to watch
CANCELLED = 'cancelled'
FAILED = 'failed'          # not reconcilable, stalled re-park or too many waves


@dataclass
class ParkIO:
    """Read-only view of a fan-out: observing it never stops or cancels anything."""
    pointer: Callable[[str, str], Optional[dict]]
    parked_epoch: Callable[[str], Optional[dict]]
    epoch_children: Callable[[str, str], dict]
    cancelled: Callable[[str, str], bool]
    join: Callable[[str, float], Any]
    sleep: Callable[[float], Any] = time.sleep
    clock: Callable[[], float] = time.monotonic


@dataclass
class Outcome:
    state: str
    task_id: str
    status: Any = None
    result: Any = None
    view: Optional[dict] = None
    reason: Optional[str] = None

    def error_body(self) -> dict:
        return {'error': f'{PARKED_ERROR} ({self.reason or self.state})', **(self.view or {})}


def platform_park_io(module) -> ParkIO:
    def _join(task_id, timeout):
        return module.task_node.join_task(task_id, timeout=max(math.ceil(timeout), 1))
    return ParkIO(
        pointer=module.parallel_dispatch_reconcile_pointer,
        parked_epoch=module.parallel_dispatch_parked_epoch,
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


def _view(phase: str, pointer: Optional[dict], children: dict) -> dict:
    """``{phase, children, next_task_id}``, same shape as the #7961 snapshot."""
    return {
        'phase': phase,
        'children': [{'task_id': task_id} for task_id in (children or {}).values()],
        'next_task_id': (pointer or {}).get('task_id'),
    }


def walk(task_id: str, status: Any, result: Any, *, io: ParkIO, fetch: Callable[[str], Any],
         deadline: Optional[float] = None) -> Outcome:
    """The one park/reconcile walker; ``fetch(id)`` gives ``(status, result)`` or None if not done yet.
    With ``deadline`` it waits for children; without one it reports the current state."""
    current, seen = task_id, {task_id}
    for _ in range(MAX_WAVES + 1):
        inner = parked_inner(result)
        if inner is None:
            return Outcome(FINAL, current, status, None if result is ... else result)
        thread_id, epoch = inner.get('thread_id'), inner.get('dispatch_epoch')
        if not (thread_id and epoch):
            return Outcome(FAILED, current, view=_view(FAILED, None, {}), reason='not_reconcilable')
        pointer = _safe(io.pointer, thread_id, epoch)
        while pointer is None:
            children = _safe(io.epoch_children, thread_id, epoch, default={})
            if _safe(io.cancelled, thread_id, epoch, default=False):
                return Outcome(CANCELLED, current, view=_view(CANCELLED, None, children))
            if deadline is None or io.clock() >= deadline:
                return Outcome(PENDING, current, view=_view('parked', None, children), reason='timeout')
            io.sleep(min(POLL_INTERVAL_S, max(deadline - io.clock(), 0)))
            pointer = _safe(io.pointer, thread_id, epoch)
        view = _view('parked', pointer, pointer.get('children'))
        nxt = pointer.get('task_id')
        if not nxt or nxt in seen:
            # Re-parked onto a task already walked (e.g. a child left paused): nothing more will run
            return Outcome(FAILED, current, view={**view, 'phase': FAILED}, reason='stalled')
        seen.add(nxt)
        fetched = fetch(nxt)
        if fetched is None:
            return Outcome(PENDING, nxt, view=view, reason='timeout')
        current, (status, result) = nxt, fetched
    return Outcome(FAILED, current, view=_view(FAILED, None, {}), reason='too_many_waves')


def follow_parked(result: Any, *, task_id: str, deadline: float, io: ParkIO) -> Outcome:
    """Block until the parked run has an answer or ``deadline`` passes (sync predict, callback)."""
    def fetch(next_id):
        remaining = deadline - io.clock()
        joined = io.join(next_id, remaining) if remaining > 0 else ...
        return None if joined is ... else ('stopped', joined)
    return walk(task_id, 'stopped', result, io=io, fetch=fetch, deadline=deadline)


def resolve_status(task_id: str, status: Any, *, status_of, io: ParkIO) -> dict:
    """A status-only poll: reads park pointers, never a task's (possibly large) result."""
    def pointer_result(tid, tid_status=None):
        park = _safe(io.parked_epoch, tid) if (tid_status or status_of(tid)) == 'stopped' else None
        return {**park, 'parallel_parked': True} if park else ...
    chain = resolve_task_chain(task_id, status, pointer_result(task_id, status),
                               status_of=status_of, result_of=pointer_result, io=io)
    return {**chain, 'result': None}


def resolve_task_chain(task_id: str, status: Any, result: Any, *, status_of, result_of, io: ParkIO) -> dict:
    """``{status, result, final_task_id}`` for a poll whose task may have parked; never waits."""
    def fetch(next_id):
        try:
            next_status, next_result = status_of(next_id), result_of(next_id)
        except Exception:  # noqa: BLE001 - a just-started reconcile may not be readable yet
            return None
        if next_status in (None, 'pending'):
            next_status = 'running'  # the reconcile task has not started yet
        return next_status, next_result
    out = walk(task_id, status, result, io=io, fetch=fetch)
    if out.state == FINAL:
        return {'status': out.status, 'result': out.result, 'final_task_id': out.task_id}
    if out.state == PENDING:
        return {'status': 'running', 'result': out.view if out.task_id == task_id else None,
                'final_task_id': out.task_id}
    if out.state == CANCELLED:
        return {'status': 'stopped', 'result': out.view, 'final_task_id': out.task_id}
    return {'status': 'error', 'result': out.error_body(), 'final_task_id': out.task_id}
