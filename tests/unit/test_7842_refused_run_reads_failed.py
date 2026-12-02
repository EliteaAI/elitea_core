"""A run refused before it started reads Failed in Run History, not Success (#7842)."""
import ast
import json
import pathlib
import re
import types
from typing import Optional

import pytest
from unit.test_7228_refusal_survives_reload import Group, Item, Session, _load

ROOT = pathlib.Path(__file__).resolve().parents[2]
REFUSAL = "Failed to start indexing, please try again"
NOT_STARTED = "The run was not started."
RUN_NOT_STARTED_CODE = "run_not_started"


@pytest.fixture(scope="module")
def admission():
    namespace = {
        "re": re, "Optional": Optional, "DEVELOPMENT_GRANT_REQUIRED": "DEVELOPMENT_GRANT_REQUIRED",
        "DEVELOPMENT_LABEL": "development:",
        "CHAT_GRANT_MESSAGE": "This credential needs a grant before you can use it in a chat.",
    }
    return _load("utils/admission.py", {"MESSAGES", "GENERIC_MESSAGE", "storable_refusal"}, namespace)



@pytest.fixture(scope="module")
def message_stream():
    namespace = {"json": json, "flag_modified": lambda *_: None, "TextMessageItem": Item}
    return _load("utils/message_stream.py",
                 {"persist_run_refusal", "persist_run_failure", "_persist_closed_failed_reply"}, namespace)


@pytest.fixture(scope="module")
def outcome_of_last_group():
    names = {"RUNNING", "WAITING", "FAILED", "SUCCESS", "BLOCKED", "_has_pending_pause", "_outcome_of_last_group"}
    return _load("utils/run_outcome.py", names, {})["_outcome_of_last_group"]


class PoolSaturationError(Exception):
    pass


class SioValidationError(Exception):
    def __init__(self, error=None, code=None, **kwargs):
        super().__init__(str(error))
        self.error, self.code, self.kwargs = error, code, kwargs


@pytest.fixture(scope="module")
def chat_refusal_handler(admission, message_stream):
    """The `chat_predict` dispatch's refusal handler of `rpc/chat_all.py`, run on the refusal it is handed."""
    tree = ast.parse((ROOT / "rpc" / "chat_all.py").read_text())
    handler = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.ExceptHandler) and node.name == "refused"
        and ast.unparse(node.type) == "(PoolSaturationError, SioValidationError)"
    )
    function = ast.parse("def handle(session, response_msg, refusal):\n    pass\n")
    function.body[0].body = [ast.Try(
        body=[ast.Raise(exc=ast.Name(id="refusal", ctx=ast.Load()))], handlers=[handler], orelse=[], finalbody=[])]
    namespace = {
        "PoolSaturationError": PoolSaturationError, "SioValidationError": SioValidationError,
        "storable_refusal": admission["storable_refusal"],
        "GENERIC_MESSAGE": admission["GENERIC_MESSAGE"], "RUN_NOT_STARTED_CODE": RUN_NOT_STARTED_CODE,
        "persist_run_refusal": message_stream["persist_run_refusal"],
        "persist_run_failure": message_stream["persist_run_failure"],
        "log": types.SimpleNamespace(exception=lambda *a, **k: None),
    }
    exec(compile(ast.fix_missing_locations(function), "rpc/chat_all.py", "exec"), namespace)  # pylint: disable=W0122
    return namespace["handle"]


def _refuse(handle, refusal):
    group, session = Group({"execution_generation": "g"}), Session()
    with pytest.raises(type(refusal)):
        handle(session, group, refusal)
    return group


def _not_started(text=REFUSAL):
    return SioValidationError(text, code=RUN_NOT_STARTED_CODE)


@pytest.fixture(scope="module")
def index_start_failure():
    """The index-start catch-all of `test_toolkit_tool_sio` in `rpc/application.py`, run on the failure it is handed."""
    tree = ast.parse((ROOT / "rpc" / "application.py").read_text())
    method = next(node for node in ast.walk(tree)
                  if isinstance(node, ast.FunctionDef) and node.name == "test_toolkit_tool_sio")
    handler = next(
        node for node in ast.walk(method)
        if isinstance(node, ast.ExceptHandler) and ast.unparse(node.type) == "Exception"
        and "Failed to start indexing" in ast.unparse(node)
    )
    function = ast.parse("def start(self, sid, data, sio_event, project_id, client_placeholder_id, failure):\n    pass\n")
    function.body[0].body = [ast.Try(
        body=[ast.Raise(exc=ast.Name(id="failure", ctx=ast.Load()))], handlers=[handler], orelse=[], finalbody=[])]
    namespace = {
        "SioValidationError": SioValidationError, "RUN_NOT_STARTED_CODE": RUN_NOT_STARTED_CODE,
        "log": types.SimpleNamespace(exception=lambda *a, **k: None),
    }
    exec(compile(ast.fix_missing_locations(function), "rpc/application.py", "exec"), namespace)  # pylint: disable=W0122
    return namespace["start"]


def test_a_failed_index_start_is_marked_as_not_started(index_start_failure):
    module = types.SimpleNamespace(context=types.SimpleNamespace(sio=None))
    with pytest.raises(SioValidationError) as raised:
        index_start_failure(module, "sid-1", {"stream_id": "s1"}, "chat_predict", 2, "q-1", RuntimeError("denied"))
    assert (raised.value.error, raised.value.code) == (REFUSAL, RUN_NOT_STARTED_CODE)


def test_a_refused_index_start_is_kept_as_a_failed_reply(chat_refusal_handler):
    group = _refuse(chat_refusal_handler, _not_started())
    assert (group.is_streaming, group.meta["is_error"], group.meta["error"]) == (False, True, NOT_STARTED)
    assert group.meta["execution_generation"] == "g"
    assert [item.content for item in group.items] == [NOT_STARTED]


def test_run_history_reads_a_refused_index_start_as_failed(chat_refusal_handler, outcome_of_last_group):
    group = _refuse(chat_refusal_handler, _not_started())
    assert outcome_of_last_group((1, group.meta, False)) == "failed"
    assert outcome_of_last_group((1, {"execution_generation": "g"}, False)) == "success"


def test_the_refusal_text_itself_is_never_stored(chat_refusal_handler):
    caller_text = "An indexing run is already in progress for index '[click](https://example.invalid)'"
    group = _refuse(chat_refusal_handler, _not_started(caller_text))
    assert caller_text not in repr(group.meta) and [item.content for item in group.items] == [NOT_STARTED]


@pytest.mark.parametrize("error", [
    "Budget exceeded for this project", "The platform is currently in maintenance mode",
    "An indexing run is already in progress for index 'docs'",
])
def test_a_refusal_not_marked_as_not_started_stores_nothing(chat_refusal_handler, error):
    group = _refuse(chat_refusal_handler, SioValidationError(error))
    assert ("is_error" in group.meta, group.items) == (False, [])


def test_a_governance_refusal_still_keeps_its_card(chat_refusal_handler):
    code, sentence = "BINDING_DIGEST_MISMATCH", "The agent changed after its identity binding was approved; the run was not started."
    group = _refuse(chat_refusal_handler, SioValidationError({"code": code, "error": sentence}))
    assert json.loads(group.meta["error"]) == {"code": code, "error": sentence}


def test_a_saturated_pool_stores_nothing(chat_refusal_handler):
    group = _refuse(chat_refusal_handler, PoolSaturationError("agents"))
    assert ("is_error" in group.meta, group.items, group.is_streaming) == (False, [], False)
