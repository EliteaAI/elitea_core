"""EliteaAI/elitea_issues#7854 (AC-47a): a `tool_name` that is not a tool of the MCP is a 400, not an empty 200.

The helper is loaded from source (it has relative imports) and the wiring is read from the sources; no database.
"""
import ast
import pathlib
from types import SimpleNamespace

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
HELPER = (PLUGIN_ROOT / 'utils' / 'run_tool_names.py').read_text()
RPC = (PLUGIN_ROOT / 'rpc' / 'chat_conversation.py').read_text()
API = (PLUGIN_ROOT / 'api' / 'v2' / 'conversations.py').read_text()


def _function(name):
    """One top-level function of the helper, compiled on its own."""
    tree = ast.parse(HELPER)
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    # The query builders are stubs: the session below answers with the stored settings whatever the statement is
    stub = SimpleNamespace(where=lambda *_a, **_k: None)
    namespace = {'set': set, 'select': lambda *_a, **_k: stub, 'EliteATool': SimpleNamespace(id=0, settings=0)}
    exec(compile(ast.Module(body=[node], type_ignores=[]), 'run_tool_names', 'exec'), namespace)
    return namespace[name]


class _Session:
    """Answers `session.execute(...).scalar()` with one stored settings value."""

    def __init__(self, settings):
        self._settings = settings

    def execute(self, _statement):
        return SimpleNamespace(scalar=lambda: self._settings)


def test_unknown_names_keep_the_asked_order():
    unknown = _function('unknown_tool_names')

    assert unknown(['b', 'a', 'z', 'q'], {'a', 'b'}) == ['z', 'q']
    assert unknown(['a'], {'a'}) == []


@pytest.mark.parametrize('settings, expected', [
    ({'selected_tools': ['getUser', 'getPost']}, {'getUser', 'getPost'}),
    ({'selected_tools': ['getUser', 7, None]}, {'getUser'}),  # meta and settings are user-writable: only strings
    ({'selected_tools': 'getUser'}, set()),
    ({}, set()),
    (None, set()),
])
def test_the_selected_tools_are_the_names_of_the_toolkit(settings, expected):
    assert _function('_selected_tools')(_Session(settings), 5) == expected


def test_the_allowed_names_come_from_the_toolkit_and_its_own_runs_only():
    # A tool called by an agent that has the same number is not a tool of this MCP (the facets side note)
    assert "ParticipantTypes.toolkit.value" in HELPER
    assert "['entity_meta']['id'].astext, String) == str(toolkit_id)" in HELPER
    assert "MessageTraceStep.kind == 'tool_call'" in HELPER


def test_the_list_checks_a_toolkit_history_before_it_filters():
    check = RPC.index("AC-47a: a name that is not a tool of this MCP")
    apply = RPC.index("base_query = base_query.filter(tool_name_condition(")
    assert check < apply
    assert "entity_name == ParticipantTypes.toolkit.value" in RPC
    assert "'unknown_tool_names': unknown" in RPC


def test_the_api_answers_400_in_the_run_outcome_format():
    assert "result.get('unknown_tool_names')" in API
    assert ("{'code': 'invalid_input', 'error': 'tool_name is not a valid value', 'field': 'tool_name'}, 400"
            in API)
    # The check answers before the complexity and the page are used
    assert API.index("unknown_tool_names") < API.index("complexity_unavailable'):")
