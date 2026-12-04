"""#7876: a toolkit chat participant keeps the local MCP marker, so the chat shows the server's icon, not the built-in's."""
import ast
import importlib.util
import pathlib
import textwrap

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _toolkit_participant_meta():
    spec = importlib.util.spec_from_file_location('toolkit_meta_7876', PLUGIN_ROOT / 'utils' / 'toolkit_meta.py')
    toolkit_meta = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(toolkit_meta)
    source = (PLUGIN_ROOT / 'utils' / 'participant_utils.py').read_text()
    lines = source.splitlines()
    namespace = {'is_local_mcp': toolkit_meta.is_local_mcp}
    node = next(n for n in ast.parse(source).body
                if isinstance(n, ast.FunctionDef) and n.name == 'toolkit_participant_meta')
    exec(textwrap.dedent('\n'.join(lines[node.lineno - 1:node.end_lineno])), namespace)  # pylint: disable=W0122
    return namespace['toolkit_participant_meta']


toolkit_participant_meta = _toolkit_participant_meta()


@pytest.mark.parametrize('toolkit_meta', [
    {'local_mcp': True, 'mcp': True, 'categories': ['MCP']},
    {'mcp': True, 'categories': ['MCP']},
])
def test_local_mcp_participant_keeps_the_marker(toolkit_meta):
    assert toolkit_participant_meta({'name': 'My Jira', 'meta': toolkit_meta}) == {
        'name': 'My Jira', 'mcp': True, 'local_mcp': True,
    }


def test_built_in_toolkit_participant_has_no_marker():
    assert toolkit_participant_meta({'name': 'Jira', 'meta': {}}) == {'name': 'Jira'}


def test_remote_mcp_participant_has_no_local_marker():
    assert toolkit_participant_meta({'name': 'Remote', 'meta': {'mcp': True}}) == {'name': 'Remote', 'mcp': True}


def test_name_falls_back_to_the_toolkit_name_and_missing_meta():
    assert toolkit_participant_meta({'toolkit_name': 'jira_tk', 'meta': None}) == {'name': 'jira_tk'}
