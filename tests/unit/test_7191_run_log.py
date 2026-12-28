"""#7191: every dispatch through the shared start_task wrapper logs one ``[RUN] task_started`` line.

The line ties the platform run id to the task id and the ids the dispatch already carries, so a run can be found by
one id. It holds ids only, and building it can never fail a dispatch.
"""
import importlib.util
import sys
import types
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PLUGIN_ROOT / "tests"))

from fixtures import admission_env  # noqa: E402  pylint: disable=C0413
from fixtures.dispatch_wrapper import Original, build_wrapper, dispatch_matrix  # noqa: E402  pylint: disable=C0413

PREFIX = "[RUN] task_started "


def load_method(lines):
    """The real Method class of methods/run_log.py, logging into ``lines``."""
    def info(message, *args):
        lines.append(message % args if args else message)

    tools = types.ModuleType("pylon.core.tools")
    tools.log = types.SimpleNamespace(info=info, debug=lambda *a, **k: None)
    tools.web = types.SimpleNamespace(method=lambda *a, **k: (lambda func: func))
    stubs = {"pylon": types.ModuleType("pylon"), "pylon.core": types.ModuleType("pylon.core"),
             "pylon.core.tools": tools}
    saved = {name: sys.modules.get(name) for name in stubs}
    sys.modules.update(stubs)
    try:
        spec = importlib.util.spec_from_file_location("run_log_7191", PLUGIN_ROOT / "methods" / "run_log.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.Method
    finally:
        for name, value in saved.items():
            if value is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = value


def fields(line):
    assert line.startswith(PREFIX)
    return dict(pair.split("=", 1) for pair in line[len(PREFIX):].split(" "))


@pytest.fixture(scope="module")
def ns(tmp_path_factory):
    saved = dict(sys.modules)
    yield admission_env.install(PLUGIN_ROOT, tmp_path_factory.mktemp("run_log"))
    sys.modules.clear()
    sys.modules.update(saved)


@pytest.fixture
def dispatch(ns):
    """Dispatch through the real wrapper; returns (task id, what start_task received, logged lines)."""
    def run(*args, task_id="task-1", **kwargs):
        ns.env.reset()
        lines = []
        method = load_method(lines)
        module = ns.env.module(governed=False)
        module.log_run_started = types.MethodType(method.log_run_started, module)
        original = Original(task_id)
        result = build_wrapper(ns, module, original)(*args, **kwargs)
        return result, original.calls, lines
    return run


def log_line(call_args, call_kwargs, task_id="task-1"):
    lines = []
    load_method(lines)().log_run_started(call_args, call_kwargs, task_id)
    return lines


@pytest.mark.parametrize("kind", ["chat", "predict", "pipeline", "test_tool"])
def test_every_kind_of_dispatch_logs_one_line_with_the_id_the_worker_gets(dispatch, kind):
    args, kwargs = dispatch_matrix()[kind]
    result, calls, lines = dispatch(*args, **kwargs)

    assert result == "task-1" and len(lines) == 1
    [(sent_args, sent)] = calls
    logged = fields(lines[0])
    assert logged["run_id"] == sent["kwargs"]["_elitea_predict_run_id"] == sent["meta"]["platform_run_id"]
    assert logged["task_id"] == "task-1"
    assert logged["task_name"] == sent_args[0]
    assert logged["project_id"] == "1"


def test_a_saturated_pool_logs_one_line_without_a_task_id(dispatch):
    args, kwargs = dispatch_matrix()["chat"]
    result, _, lines = dispatch(*args, task_id=None, **kwargs)

    assert result is None and len(lines) == 1
    assert fields(lines[0])["task_id"] == "None"


def test_all_ids_are_read_from_where_a_dispatch_carries_them():
    [line] = log_line(("indexer_agent",), {
        "args": ["stream-1", "message-1"],
        "kwargs": {"conversation_id": "conversation-1", "thread_id": "thread-1",
                   "application": {"id": 7, "version_id": 70}},
        "meta": {"platform_run_id": "run-1", "project_id": 3, "parent_thread_id": "parent-1"},
    })

    assert line == (
        "[RUN] task_started run_id=run-1 task_id=task-1 task_name=indexer_agent project_id=3 "
        "conversation_id=conversation-1 stream_id=stream-1 message_id=message-1 application_id=7 version_id=70 "
        "thread_id=thread-1 parent_thread_id=parent-1"
    )


def test_ids_the_dispatch_does_not_have_are_a_dash():
    [line] = log_line(("indexer_tts",), {"kwargs": {}, "meta": {"platform_run_id": "run-1"}})

    logged = fields(line)
    assert logged.pop("run_id") == "run-1" and logged.pop("task_id") == "task-1"
    assert logged.pop("task_name") == "indexer_tts"
    assert set(logged.values()) == {"-"}


def test_the_stream_id_stands_in_for_a_missing_conversation_id():
    [line] = log_line(("indexer_agent",), {"args": ["stream-1", None], "kwargs": {}, "meta": {}})

    assert fields(line)["conversation_id"] == "stream-1"


def test_a_database_row_id_is_not_logged_as_the_conversation():
    """A toolkit participant's payload has the conversation's row id; its stream id is the conversation uuid."""
    [line] = log_line(("indexer_test_toolkit_tool",), {
        "args": ["conversation-uuid", "m"], "kwargs": {"conversation_id": 42}, "meta": {}})

    assert fields(line)["conversation_id"] == "conversation-uuid"


def test_a_sub_agent_thread_id_is_logged_whole():
    thread_id = f"{'p' * 36}:dispatch_{'d' * 32}:{'agent-name' * 6}:toolu_{'c' * 30}"
    [line] = log_line(("indexer_agent",), {"kwargs": {"thread_id": thread_id}, "meta": {}})

    assert fields(line)["thread_id"] == thread_id


def test_a_caller_supplied_id_cannot_forge_a_line_or_a_field():
    [line] = log_line(("indexer_test_toolkit_tool",), {
        "args": ["s\n[RUN] task_started run_id=forged", "x" * 5000], "kwargs": {}, "meta": {},
    })

    assert "\n" not in line and line.count("run_id=") == 1
    assert len(fields(line)["message_id"]) == 512


def test_only_ids_are_logged():
    [line] = log_line(("indexer_agent",), {
        "args": ["s", "m"],
        "kwargs": {"user_input": "private question", "api_token": "token-value"},
        "meta": {"user_input_preview": "private question", "project_auth_token": "token-value"},
    })

    assert "private" not in line and "token-value" not in line


@pytest.mark.parametrize("call_kwargs", [{}, {"kwargs": None, "meta": None, "args": None}, {"kwargs": "x", "meta": 5},
                                         {"kwargs": {"application": "x"}}, None])
def test_an_odd_dispatch_never_raises(call_kwargs):
    log_line((), call_kwargs)
