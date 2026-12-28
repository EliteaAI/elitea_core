"""Launch-once regression tests for durable parallel dispatch."""

import importlib.util
import json
import pathlib


_SPEC = importlib.util.spec_from_file_location(
    'parallel_dispatch',
    pathlib.Path(__file__).resolve().parents[2] / 'methods' / 'parallel_dispatch.py',
)
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
Method = _MODULE.Method
normalize_parallel_terminal_error = _MODULE._normalize_parallel_terminal_error


class _Redis:
    def __init__(self):
        self.keys = set()

    def set(self, key, _value, *, nx=False, ex=None):
        assert nx is True
        assert ex
        if key in self.keys:
            return False
        self.keys.add(key)
        return True

    def delete(self, key):
        self.keys.discard(key)


class _TaskNode:
    def __init__(self):
        self.starts = []

    def start_task(self, name, **kwargs):
        self.starts.append((name, kwargs))
        return f"task-{len(self.starts)}"


class _Harness(Method):
    def __init__(self):
        self.redis = _Redis()
        self.task_node = _TaskNode()

    def get_redis_client(self):
        return self.redis

    def reconcile_offer_kwargs(self, _task_id):
        return {}

    def _parallel_reconcile_stash(self, *_args, **_kwargs):
        return None

    def _parallel_prime_gate(self, *_args, **_kwargs):
        return None

    def _parallel_child_stash(self, *_args, **_kwargs):
        return None

    def _parallel_set_child_task_ids(self, *_args, **_kwargs):
        return None


def test_parallel_terminal_error_preserves_bounded_structure_without_partial_output():
    assert normalize_parallel_terminal_error({
        'code': 'output_continuation_exhausted',
        'user_message': 'The child response is incomplete.',
        'attempts': 4,
        'failure_reason': 'attempt_limit',
        'stop_reason': 'length',
        'partial_output_available': True,
        'partial_output': 'must not reach the parent model',
    }) == {
        'code': 'output_continuation_exhausted',
        'user_message': 'The child response is incomplete.',
        'attempts': 4,
        'failure_reason': 'attempt_limit',
        'stop_reason': 'length',
        'partial_output_available': True,
    }


def test_duplicate_delivery_of_same_dispatch_epoch_launches_each_child_once():
    harness = _Harness()
    parent_meta = {'task_name': 'indexer_agent', 'project_id': 2}
    parent_result = {
        'thread_id': 'root-thread',
        'dispatch_epoch': 'dispatch-epoch-1',
        'parallel_dispatch': [{
            'dispatch_id': 'dispatch-epoch-1:call-b',
            'tool_call_id': 'call-b',
            'child_thread_id': 'root-thread:B:call-b',
            'child_payload': {'thread_id': 'root-thread:B:call-b'},
            'name': 'B',
            'display_name': 'B',
        }],
    }

    harness.parallel_dispatch_launch_children('parent-task', parent_meta, parent_result)
    harness.parallel_dispatch_launch_children('parent-task-replayed', parent_meta, parent_result)

    assert len(harness.task_node.starts) == 1


def test_same_child_interrupt_set_can_only_be_claimed_once():
    harness = _Harness()

    assert harness.parallel_dispatch_claim_child_resume(
        'child-1', ['interrupt-2', 'interrupt-1'],
    ) is True
    assert harness.parallel_dispatch_claim_child_resume(
        'child-1', ['interrupt-1', 'interrupt-2'],
    ) is False


def test_the_parked_pointer_names_the_owner_and_holds_no_credentials():
    """#8048: a parked run is read and stopped by its owner after arbiter dropped the parked task."""
    harness, stored = _Harness(), {}
    claim = harness.redis.set

    def keep(key, value, *, nx=False, ex=None):
        stored[key] = value
        return claim(key, value, nx=True, ex=ex)
    harness.redis.set = keep
    meta = {'project_id': 2, 'chat_project_id': 3, 'message_id': 'row', 'user_context': {'user_id': 7, 'token': 'zz-hidden'}}
    harness.parallel_dispatch_launch_children('parent-task', meta, {
        'thread_id': 'T', 'dispatch_epoch': 'e1',
        'parallel_dispatch': [{'tool_call_id': 'b', 'child_thread_id': 'T:B', 'child_payload': {}, 'name': 'B'}]})

    assert json.loads(stored[_MODULE._k_parked_task('parent-task')]) == {
        'thread_id': 'T', 'dispatch_epoch': 'e1', 'project_id': 2, 'chat_project_id': 3, 'message_id': 'row',
        'user_context': {'user_id': 7}}
