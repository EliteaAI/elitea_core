"""#8048: a run whose parallel sub-agents all wait for a person is reported as waiting, not as running."""
import importlib.util
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
ASKED = {'hitl_interrupt': {'q': 1}, 'chat_history': ['long'], 'paused': True}


class Redis:
    def __init__(self):
        self.values, self.hashes = {}, {}

    def set(self, key, value, ex=None):
        assert ex
        self.values[key] = value

    def get(self, key):
        return self.values.get(key)

    def mget(self, *keys):
        return [self.values.get(key) for key in keys]

    def hgetall(self, key):
        return self.hashes.get(key, {})


@pytest.fixture()
def run(monkeypatch):
    """A run parked as t1 with sub-agents B and C, whose tasks are b1 and c1."""
    tools = types.ModuleType('pylon.core.tools')
    tools.log = types.SimpleNamespace(**{name: (lambda *a, **k: None) for name in ('debug', 'info', 'warning', 'error', 'exception')})
    tools.web = types.SimpleNamespace(method=lambda *a, **k: (lambda f: f))
    for name, module in (('pylon', types.ModuleType('pylon')), ('pylon.core', types.ModuleType('pylon.core')), ('pylon.core.tools', tools)):
        monkeypatch.setitem(sys.modules, name, module)
    spec = importlib.util.spec_from_file_location('parallel_dispatch_8048', ROOT / 'methods' / 'parallel_dispatch.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    class Run(module.Method):
        redis = Redis()

        def get_redis_client(self):
            return self.redis

        def _parallel_epoch_cancelled(self, *_):
            return False

        def _parallel_settle_child(self, *_args, **_kwargs):
            self.redis.values[module._k_remaining('T', 'e1')] -= 1

        def ends(self, child, task_id, result):
            meta = {'parent_thread_id': 'T', 'reconcile_epoch': 'e1', 'child_thread_id': child}
            self.parallel_dispatch_on_child_terminal(meta, result, task_id)

    found = Run()
    found.redis.values[module._k_parked_task('t1')] = '{"thread_id": "T", "dispatch_epoch": "e1"}'
    found.redis.values[module._k_remaining('T', 'e1')] = 2
    found.tasks = found.redis.hashes[module._k_tasks('T', 'e1')] = {b'B': b'b1', b'C': b'c1'}
    return found


def test_waiting_once_every_open_sub_agent_waits(run):
    assert run.parallel_dispatch_pause('t1') is None
    run.ends('C', 'c1', ASKED)
    assert run.parallel_dispatch_pause('t1') is None  # B still works
    run.ends('B', 'b1', {'output': 'done'})
    assert run.parallel_dispatch_pause('t1') == {'hitl_interrupt': {'q': 1}, 'paused': True}


def test_a_resumed_sub_agent_works_again(run):
    run.ends('B', 'b1', ASKED)
    run.ends('C', 'c1', ASKED)
    assert run.parallel_dispatch_pause('t1')
    run.tasks[b'C'] = b'c2'
    assert run.parallel_dispatch_pause('t1') is None


def test_a_run_that_did_not_park_waits_for_nothing(run):
    assert run.parallel_dispatch_pause('t9') is None


def test_the_task_id_of_the_sub_agent_reaches_the_record():
    source = (ROOT / 'methods' / 'task_callbacks.py').read_text()
    assert 'self.parallel_dispatch_on_child_terminal(meta, child_result, task_id)' in source
