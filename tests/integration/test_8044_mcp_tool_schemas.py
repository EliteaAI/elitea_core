"""#8044: the schema the real registration code publishes for each endpoint added as an MCP tool.

Runs in its own process: every handler and its request models are real, all other plugin modules are stand-ins, and
none of them may leak into the other suites.
"""
import json
import pathlib
import re
import subprocess
import sys

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
CANDIDATES = [PLUGIN_ROOT.parent / 'shared', PLUGIN_ROOT.parent / 'centry' / 'pylon_main' / 'plugins' / 'shared']
OPENAPI_TOOLS = next((c / 'tools' / 'openapi_tools.py' for c in CANDIDATES if (c / 'tools' / 'openapi_tools.py').exists()), None)

pytestmark = pytest.mark.skipif(OPENAPI_TOOLS is None, reason='shared plugin is not checked out next to elitea_core')

LOADER = r'''
import importlib, importlib.abc, importlib.util, json, pathlib, sys, types
from unittest.mock import MagicMock
import pydantic
ROOT, OPENAPI = pathlib.Path(sys.argv[1]), sys.argv[2]
PKG = 'schemas8044.elitea_core'

class Stub(types.ModuleType):
    __path__ = []
    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        value = type(name, (Exception,), {}) if name.endswith(('Error', 'Exception', 'Refused')) else MagicMock(name=name)
        setattr(self, name, value)
        return value

class Finder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, name, path, target=None):
        if name.split('.')[0] != 'schemas8044':
            return None
        rel = name[len(PKG) + 1:] if (name + '.').startswith(PKG + '.') else None
        if rel is not None:
            place = ROOT / rel.replace('.', '/')
            if rel in ('', 'api', 'api.v2', 'models', 'models.pd', 'utils'):
                spec = importlib.util.spec_from_loader(name, self, is_package=True)
                spec.submodule_search_locations = [str(place)]
                return spec
            if rel.startswith('models.enums') and place.is_dir():
                return importlib.util.spec_from_file_location(
                    name, place / '__init__.py', submodule_search_locations=[str(place)])
            if rel.startswith(('api.v2.', 'models.pd.', 'models.enums')) or rel == 'utils.constants':
                return importlib.util.spec_from_file_location(name, place.with_suffix('.py'))
        return importlib.util.spec_from_loader(name, self, is_package=True)
    def create_module(self, spec):
        return Stub(spec.name)
    def exec_module(self, module):
        pass

sys.meta_path.insert(0, Finder())
for name in ('redis', 'redis.exceptions', 'pylon', 'pylon.core', 'pylon.core.tools', 'tools'):
    sys.modules[name] = Stub(name)
spec = importlib.util.spec_from_file_location('openapi_tools_8044', OPENAPI)
openapi = importlib.util.module_from_spec(spec)
spec.loader.exec_module(openapi)

def with_modes(params):
    return [p for i in params for p in ([i] if i.startswith('<string:mode>') else [f'<string:mode>/{i}', i])]

tools = sys.modules['tools']
tools.register_openapi = openapi.register_openapi
tools.SecretString = type('SecretString', (pydantic.SecretStr,), {})
tools.config = types.SimpleNamespace(ADMINISTRATION_MODE='administration', DEFAULT_MODE='default')
tools.auth = types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=lambda *a, **k: (lambda f: f)))
tools.api_tools = types.SimpleNamespace(APIModeHandler=type('H', (), {}), APIBase=type('B', (), {}),
                                        with_modes=with_modes, endpoint_metrics=lambda f: f)
passthrough = importlib.import_module(PKG + '.utils.folder_access')
passthrough.require_folder_access = lambda *a, **k: (lambda f: f)
registry = openapi.OpenAPIRegistry()
registry.register_plugin('elitea_core')
for path in sorted((ROOT / 'api' / 'v2').glob('*.py')):
    if 'mcp_tool=True' in path.read_text():
        module = importlib.import_module(f'{PKG}.api.v2.{path.stem}')
        openapi.register_api_class(module.API, 'elitea_core', f'/api/v2/elitea_core/{path.stem}', registry)
print(json.dumps(registry.get_mcp_api_tools(['elitea_core']), default=str))
'''

# words of the descriptions that look like a tool name and are fields
FIELDS = {'run_id', 'run_locked', 'run_settings'}

# tool: the arguments a model must send
ADDED = {
    'delete_elitea_core_application': {'project_id', 'application_id'},
    'delete_elitea_core_conversation': {'project_id', 'conversation_id'},
    'delete_elitea_core_message': {'project_id', 'message_group_uid'},
    'delete_elitea_core_skill': {'project_id', 'skill_id'},
    'delete_elitea_core_task': {'project_id', 'message_group_uuid'},
    'delete_elitea_core_tool': {'project_id', 'tool_id'},
    'delete_elitea_core_version': {'project_id', 'application_id', 'version_id'},
    'get_elitea_core_agents_with_skill': {'project_id', 'skill_id'},
    'get_elitea_core_index_meta': {'project_id', 'toolkit_id'},
    'get_elitea_core_mcp_exposed_versions': {'project_id'},
    'get_elitea_core_message': {'project_id', 'message_group_uid'},
    'get_elitea_core_messages': {'project_id', 'conversation_id'},
    'get_elitea_core_run_history_facets': {'project_id', 'participant_id'},
    'get_elitea_core_skill_categories': {'project_id'},
    'get_elitea_core_skill_file': {'project_id', 'skill_id', 'version_id', 'path'},
    'get_elitea_core_task': {'project_id', 'message_group_uuid'},
    'get_elitea_core_versions': {'project_id', 'application_id'},
    'patch_elitea_core_default_version': {'project_id', 'application_id', 'version_id'},
    'patch_elitea_core_message': {'project_id', 'message_group_uid'},
    'patch_elitea_core_skill_default_version': {'project_id', 'skill_id', 'version_id'},
    'patch_elitea_core_skill_file': {'project_id', 'skill_id', 'version_id', 'path', 'new_path'},
    'patch_elitea_core_skill_version_tags': {'project_id', 'skill_id', 'version_id'},
    'patch_elitea_core_version_tags': {'project_id', 'application_id', 'version_id'},
    'post_elitea_core_attach_public_skill': {'project_id'},
    'post_elitea_core_pipeline_run': {'project_id', 'yaml'},
    'post_elitea_core_predict': {'project_id', 'version_id'},
    'post_elitea_core_regenerate': {'project_id', 'message_group_uuid'},
    'post_elitea_core_skill': {'project_id', 'skill_id', 'instructions'},
    'post_elitea_core_skill_import': {'project_id', 'content'},
    'post_elitea_core_toolkit_load_tools': {'project_id', 'toolkit_id'},
    'put_elitea_core_application': {'project_id', 'application_id'},
    'put_elitea_core_index_config': {'project_id', 'toolkit_id', 'index_name', 'configuration',
                                     'expected_configuration_sha256'},
}


@pytest.fixture(scope='module')
def published():
    run = subprocess.run([sys.executable, '-W', 'ignore', '-c', LOADER, str(PLUGIN_ROOT), str(OPENAPI_TOOLS)],
                         capture_output=True, text=True, check=False)
    assert run.returncode == 0, run.stderr[-2000:]
    return json.loads(run.stdout.splitlines()[-1])


def test_no_two_tools_share_a_name(published):
    names = [tool['value'] for tool in published]
    assert len(names) == len(set(names))


@pytest.mark.parametrize('name', sorted(ADDED))
def test_the_published_schema_is_what_a_client_can_send(published, name):
    tool = next(tool for tool in published if tool['value'] == name)
    schema = tool['args_schema']
    assert set(schema['required']) == ADDED[name]
    assert set(schema['required']) <= set(schema['properties'])
    assert '$ref' not in json.dumps(schema)
    assert not {'user_id', 'author_id', 'owner_id', 'sid', 'mode'} & set(schema['properties'])
    assert len(tool['description']) > 20


def test_the_settings_kept_in_meta_are_offered_by_name(published):
    properties = next(tool for tool in published if tool['value'] == 'put_elitea_core_version')['args_schema']['properties']
    assert {'step_limit', 'internal_tools', 'ignore_project_context', 'meta'} <= set(properties)
    limit = json.dumps(properties['step_limit'])
    assert '"minimum": 1' in limit and '"maximum": 999' in limit


@pytest.mark.parametrize('name', ['post_elitea_core_predict', 'post_elitea_core_pipeline_run'])
def test_a_background_run_names_the_tools_that_read_and_stop_it(published, name):
    description = next(tool for tool in published if tool['value'] == name)['description']
    for follow_up in ('get_elitea_core_task', 'delete_elitea_core_task'):
        assert follow_up in description and follow_up in {tool['value'] for tool in published}


def test_a_description_names_only_tools_that_exist(published):
    registry = json.loads((PLUGIN_ROOT / 'tests' / 'fixtures' / 'mcp_registry_writes_20261026.json').read_text())
    tools = {tool['value'] for tool in published} | {name for names in registry['tools_per_tag'].values() for name in names}
    verbs = 'get|list|create|update|delete|add|send|execute|configure|run|post|put|patch|predict'
    unknown = {(tool['value'], word) for tool in published
               for word in re.findall(rf'\b(?:{verbs})_[a-z_-]+[a-z]', json.dumps([tool['description'], tool['args_schema']]))
               if word not in tools and word not in tool['args_schema']['properties'] and word not in FIELDS}
    assert not unknown


def test_running_an_agent_offers_no_callback(published):
    tool = next(tool for tool in published if tool['value'] == 'post_elitea_core_predict')
    assert set(tool['args_schema']['properties']) == {
        'project_id', 'version_id', 'user_input', 'async_mode', 'return_chat_history'}


def test_renaming_an_agent_offers_no_version_whose_defaults_would_blank_it(published):
    tool = next(tool for tool in published if tool['value'] == 'put_elitea_core_application')
    assert set(tool['args_schema']['properties']) == {'project_id', 'application_id', 'name', 'description'}
    assert tool['path'].endswith('/{project_id}/{application_id}')


def test_running_a_pipeline_offers_what_the_handler_reads_and_no_callback(published):
    tool = next(tool for tool in published if tool['value'] == 'post_elitea_core_pipeline_run')
    assert set(tool['args_schema']['properties']) == {
        'project_id', 'yaml', 'user_input', 'variables', 'chat_history', 'llm_settings', 'async_mode',
        'return_chat_history'}


def test_no_tool_publishes_to_the_catalog(published):
    assert [tool['value'] for tool in published if 'publish' in tool['value']] == []
