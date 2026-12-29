"""A toolkit run refused for a used-up budget answers the page instead of hanging it (#8130).

The real ``test_toolkit_tool_sio`` is compiled through the #7450 harness, with the real budget report.
"""
import ast
import sys
import types
from pathlib import Path
from typing import Optional

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from test_7450_index_write_dispatch import PLUGIN_ROOT, SioValidationError, _compile, env  # noqa: E402,F401  pylint: disable=C0413,W0611

BUDGET_TEXT = "The budget for shared models has been reached."


class BudgetDoorClosedError(Exception):
    message = BUDGET_TEXT
    code = "project_budget_exceeded"

    def __init__(self):
        super().__init__(BUDGET_TEXT)


@pytest.fixture
def refusing(env):  # noqa: F811
    env.namespace.update(
        BudgetDoorClosedError=BudgetDoorClosedError, SimpleNamespace=types.SimpleNamespace, Optional=Optional,
        RUN_NOT_STARTED_CODE="run_not_started",
    )
    _compile(env.namespace, "rpc/application.py", {"_report_budget_door_closed"})

    def refuse(*args, **kwargs):
        raise BudgetDoorClosedError()

    env.module.task_node.start_task = refuse
    env.namespace["start_index_task"] = refuse
    return env


def _run(env, sid="sid-1", tool_name="list_files", **kwargs):
    data = {"toolkit_config": {"toolkit_id": 5, "type": "artifact", "settings": {}}, "tool_name": tool_name,
            "project_id": 2, "tool_params": {"index_name": "idx"}, "stream_id": "stream", "message_id": "msg"}
    return env.namespace["test_toolkit_tool_sio"](env.module, sid, data, "chat_predict", **kwargs)


def test_the_page_gets_the_budget_refusal_of_a_tool_test(refusing):
    with pytest.raises(SioValidationError) as err:
        _run(refusing, start_event_content={"question_id": "question"}, chat_project_id=2)

    # chat_all's cleanup of the reply placeholder runs on this exception
    assert str(err.value) == BUDGET_TEXT
    frames = [call.args[1] for call in refusing.module.stream_response.call_args_list]
    assert [frame["type"] for frame in frames] == ["start_task", "agent_exception"]
    assert {(frame["stream_id"], frame["message_id"], frame["sio_event"]) for frame in frames} == \
        {("stream", "msg", "chat_predict")}
    assert frames[0]["content"] == {"task_id": None, "question_id": "question"}
    assert frames[1]["content"] == BUDGET_TEXT
    assert frames[1]["response_metadata"]["budget_error_code"] == "project_budget_exceeded"
    event, payload = refusing.module.context.event_manager.fire_event.call_args.args
    assert event == "chat_message_stream_end" and payload["message_id"] == "msg"
    assert payload["response_metadata"]["is_error"] is True


@pytest.mark.parametrize("kwargs", [{"sid": None}, {"platform_read": True}])
def test_a_caller_that_reports_the_refusal_itself_gets_the_typed_error(refusing, kwargs):
    with pytest.raises(BudgetDoorClosedError):
        _run(refusing, **kwargs)

    refusing.module.stream_response.assert_not_called()


def test_a_refused_index_start_says_why(refusing):
    with pytest.raises(SioValidationError) as err:
        _run(refusing, tool_name="index_data")

    assert err.value.error == BUDGET_TEXT


def test_a_refused_index_start_without_a_socket_keeps_the_typed_error(refusing):
    with pytest.raises(BudgetDoorClosedError):
        _run(refusing, sid=None, tool_name="index_data")


@pytest.mark.parametrize("task", ["indexer_test_mcp_connection", "indexer_mcp_sync_tools"])
def test_mcp_discovery_is_marked_as_using_no_model(task):
    tree = ast.parse((PLUGIN_ROOT / "rpc/application.py").read_text())
    metas = [
        {key.value: value for key, value in zip(node.keys, node.values) if isinstance(key, ast.Constant)}
        for node in ast.walk(tree) if isinstance(node, ast.Dict)
    ]
    (meta,) = [m for m in metas if "task_name" in m and getattr(m["task_name"], "value", None) == task]
    assert ast.literal_eval(meta["llm_free"]) is True
