"""Guards the server-side path-param defaults for MCP API tools.

Re-broken by dropping default_path_params from the executor, or by letting it win
over a value the model supplied.
"""
import ast
import importlib.util
import pathlib
import re
import sys
import types

import pytest


MODULE_PATH = pathlib.Path(__file__).resolve().parents[3] / 'utils' / 'mcp_service.py'


@pytest.fixture(scope='module')
def parse_arguments():
    import textwrap

    source = MODULE_PATH.read_text()
    tree = ast.parse(source)
    executor = next(
        node for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == 'McpApiToolExecutor'
    )
    func = next(
        node for node in executor.body
        if isinstance(node, ast.FunctionDef) and node.name == '_parse_arguments'
    )
    func.decorator_list = []

    namespace = {
        'log': types.SimpleNamespace(warning=lambda *a, **k: None),
        'sanitize_property_name': lambda name: name.replace('[]', ''),
    }
    exec(compile(ast.Module(body=[func], type_ignores=[]), '<parse_arguments>', 'exec'), namespace)
    return namespace['_parse_arguments']


PROJECT_ID_PARAM = [{'name': 'project_id', 'in': 'path', 'schema': {'type': 'integer'}}]


def test_missing_project_id_filled_from_session(parse_arguments):
    path_params, _, _ = parse_arguments({}, PROJECT_ID_PARAM, {'project_id': 5})
    assert path_params['project_id'] == 5


def test_model_supplied_value_wins(parse_arguments):
    path_params, _, _ = parse_arguments({'project_id': 9}, PROJECT_ID_PARAM, {'project_id': 5})
    assert path_params['project_id'] == 9


def test_schema_default_wins_over_session_default(parse_arguments):
    params = [{'name': 'mode', 'in': 'path', 'schema': {'type': 'string', 'default': 'prompt_lib'}}]
    path_params, _, _ = parse_arguments({}, params, {'mode': 'administration'})
    assert path_params['mode'] == 'prompt_lib'


def test_without_defaults_param_stays_unresolved(parse_arguments):
    path_params, _, _ = parse_arguments({}, PROJECT_ID_PARAM)
    assert 'project_id' not in path_params


def test_unrelated_path_param_not_invented(parse_arguments):
    params = [{'name': 'skill_id', 'in': 'path', 'schema': {'type': 'integer'}}]
    path_params, _, _ = parse_arguments({}, params, {'project_id': 5})
    assert path_params == {}


def test_body_and_query_split_still_works(parse_arguments):
    params = [
        {'name': 'project_id', 'in': 'path', 'schema': {'type': 'integer'}},
        {'name': 'limit', 'in': 'query', 'schema': {'type': 'integer'}},
    ]
    path_params, query_params, body_params = parse_arguments(
        {'limit': 10, 'name': 'incident-triage'}, params, {'project_id': 5}
    )
    assert path_params == {'project_id': 5}
    assert query_params == {'limit': 10}
    assert body_params == {'name': 'incident-triage'}


@pytest.fixture(scope='module')
def build_url_path():
    """The real URL builder with the path-segment rule it applies, lifted from the module (no Pylon imports)."""
    tree = ast.parse(MODULE_PATH.read_text())
    executor = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'McpApiToolExecutor')
    wanted = [node for node in tree.body if getattr(node, 'name', '') == '_path_segment' or (
        isinstance(node, ast.Assign) and node.targets[0].id == 'MULTI_SEGMENT_PATH_PARAMS')]
    builder = next(node for node in executor.body if getattr(node, 'name', '') == '_build_url_path')
    builder.decorator_list = []
    namespace = {'re': re}
    exec(compile(ast.Module(body=[*wanted, builder], type_ignores=[]), '<build_url_path>', 'exec'), namespace)
    return namespace['_build_url_path']


SKILL_FILE_PATH = '/api/v2/elitea_core/skill_file/{mode}/{project_id}/{skill_id}/{version_id}/{path}'


def skill_file_params(path, mode='prompt_lib'):
    return {'mode': mode, 'project_id': 1, 'skill_id': 2, 'version_id': 3, 'path': path}


@pytest.mark.parametrize('path', ['NOTES.md', 'references/guide.md', 'a/b/c.txt'])
def test_a_skill_file_path_may_hold_folders(build_url_path, path):
    assert build_url_path(SKILL_FILE_PATH, skill_file_params(path)) == (
        f'/api/v2/elitea_core/skill_file/prompt_lib/1/2/3/{path}')


@pytest.mark.parametrize('path', [
    'references/../../x', '/etc/x', 'a//b', 'a/', 'a/./b', 'a\\b', 'a?b', 'a#b', 'a\nb', '',
])
def test_a_skill_file_path_cannot_leave_the_skill(build_url_path, path):
    with pytest.raises(ValueError, match='plain path segment'):
        build_url_path(SKILL_FILE_PATH, skill_file_params(path))


def test_a_placeholder_in_a_value_cannot_move_the_call_to_another_project(build_url_path):
    url = build_url_path(SKILL_FILE_PATH, skill_file_params('prompt_lib/99/50/70/x.md', mode='{path}'))
    assert url == '/api/v2/elitea_core/skill_file/{path}/1/2/3/prompt_lib/99/50/70/x.md'


def test_a_folder_in_any_other_parameter_is_refused(build_url_path):
    with pytest.raises(ValueError, match='tool_id must be a plain path segment'):
        build_url_path('/api/v2/elitea_core/tool/{project_id}/{tool_id}', {'project_id': 1, 'tool_id': 'a/b'})
