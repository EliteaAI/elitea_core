"""#7876: Elitea's MCP server exposes a local MCP toolkit's tools with its own server's schemas, filtered by the
admin block list like every listed schema.

The real ``utils/mcp_service.py`` runs on the real ``utils/toolkits_utils.py``, ``utils/toolkit_security.py`` and
``utils/toolkit_meta.py``; the module registry (static, provider hub and local server schemas) is a fake.
"""
import importlib
import importlib.util
import json
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'plugins_7876_mcp_service'
PNG = b'\x89PNG'


def _module(name, **attrs):
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    mod.__path__ = []
    sys.modules[name] = mod
    return mod


def _load(dotted, relative):
    spec = importlib.util.spec_from_file_location(dotted, PLUGIN_ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[dotted] = module
    spec.loader.exec_module(module)
    return module


def _schema(title, **args_schemas):
    return {'title': title, 'properties': {'selected_tools': {
        'items': {'enum': list(args_schemas)}, 'args_schemas': args_schemas}}}


class Registry:
    def __init__(self):
        self.toolkit_schemas = {'jira': _schema('jira', get_issue={'title': 'built-in get_issue'})}
        self.mcp = {'jira': _schema('jira', get_issue={'title': 'local get_issue'},
                                    delete_issue={'title': 'local delete_issue'})}
        self.descriptor = types.SimpleNamespace(config={'toolkit_security': {
            'blocked_toolkits': [], 'blocked_tools': {'jira': ['delete_issue']}}})

    def get_tool_schemas_provider_hub(self, project_id, user_id, personal_project_id=None):
        return {}

    def get_tool_schemas_mcp_sse(self, project_id, user_id, personal_project_id=None):
        return {name: dict(schema) for name, schema in self.mcp.items()}


@pytest.fixture
def service(isolated_sys_modules):
    registry = Registry()
    for name in (PKG, f'{PKG}.utils', f'{PKG}.models'):
        _module(name)
    noop = lambda *a, **k: None  # noqa: E731
    _module('pylon')
    _module('pylon.core')
    _module('pylon.core.tools', log=types.SimpleNamespace(info=noop, warning=noop, error=noop, debug=noop,
                                                         exception=noop))
    _module('tools', db=types.SimpleNamespace(), auth=types.SimpleNamespace(current_user=lambda: {'id': 3}),
            this=types.SimpleNamespace(module=registry),
            context=types.SimpleNamespace(rpc_manager=types.SimpleNamespace(
                timeout=lambda _t: types.SimpleNamespace(projects_get_personal_project_id=lambda user_id: 99))),
            openapi_registry=types.SimpleNamespace(get_mcp_api_tools=lambda *a, **k: []),
            sanitize_property_name=lambda name: name)
    _module(f'{PKG}.models.all', ApplicationVersion=object)
    _module(f'{PKG}.utils.application_tools', toolkits_listing=None, find_suggested_toolkit_name_field=lambda k: None)
    _module(f'{PKG}.utils.application_utils', list_applications_api=None)
    _module(f'{PKG}.utils.exceptions', AdmissionDenied=Exception, InputGuardrailBlockedError=Exception,
            PoolSaturationError=Exception)
    _module(f'{PKG}.utils.internal_tools', MCP_CURRENT_PROJECT_SUFFIXES=set(), MCP_PROJECT_SCOPED_SUFFIXES=set())
    _module(f'{PKG}.utils.mcp_session', SseSession=object)
    _module(f'{PKG}.utils.mcp_versioning', INTERNAL_MCP_ENVIRON_KEY='key')
    _module(f'{PKG}.utils.pipeline_execution', TriggerType=types.SimpleNamespace(MCP='mcp'))
    for name in ('toolkit_meta', 'toolkit_security', 'toolkits_utils'):
        _load(f'{PKG}.utils.{name}', f'utils/{name}.py')
    _load(f'{PKG}.utils.mcp_raw_file', 'utils/mcp_raw_file.py')
    module = _load(f'{PKG}.utils.mcp_service', 'utils/mcp_service.py')
    rows = [
        {'id': 1, 'name': 'local', 'type': 'jira', 'description': '',
         'settings': {'selected_tools': ['get_issue', 'delete_issue']},
         'meta': {'local_mcp': True, 'mcp': True, 'mcp_options': {'available_by_mcp': True}}},
        {'id': 2, 'name': 'builtin', 'type': 'jira', 'description': '',
         'settings': {'selected_tools': ['get_issue']}, 'meta': {'mcp_options': {'available_by_mcp': True}}},
    ]
    module.toolkits_listing = lambda **kwargs: {'rows': rows}
    instance = module.McpService.__new__(module.McpService)
    instance.session = types.SimpleNamespace(project_id=2)
    instance._McpService__exposed_agent_versions = lambda: []
    return instance


def _schemas(tools):
    return {tool.name: tool.inputSchema for tool in tools}


def test_one_local_toolkit_exposes_its_servers_schemas_without_the_blocked_tool(service):
    exposed = _schemas(service._McpService__get_toolkit_tools(1))

    assert exposed == {'local_get_issue': {'title': 'local get_issue'}, 'local_delete_issue': {}}


def test_one_built_in_toolkit_of_the_same_name_exposes_the_built_ins_schemas(service):
    assert _schemas(service._McpService__get_toolkit_tools(2)) == {
        'builtin_get_issue': {'title': 'built-in get_issue'}}


def test_all_toolkits_expose_each_rows_own_schemas_without_the_blocked_tool(service):
    exposed = _schemas(service._McpService__get_all_tools())

    assert exposed == {
        'local_get_issue': {'title': 'local get_issue'},
        'local_delete_issue': {},
        'builtin_get_issue': {'title': 'built-in get_issue'},
    }


@pytest.fixture
def mounted_api(service):
    """The real executor over real Werkzeug routing: a skill file write that reports its path, and a file download."""
    for name in [name for name in sys.modules if name.split('.')[0] in ('werkzeug', 'markupsafe')]:
        del sys.modules[name]
    routing = importlib.import_module('werkzeug.routing')
    wrappers = importlib.import_module('werkzeug.wrappers')
    routes = routing.Map([
        routing.Rule('/api/v2/skill_file/<int:version_id>/<path:path>', endpoint='write'),
        routing.Rule('/api/v2/artifact/<path:filename>', endpoint='download')])
    received = []

    def api_app(environ, start_response):
        endpoint, arguments = routes.bind_to_environ(environ).match()
        if endpoint == 'write':
            received.append(arguments['path'])
            response = wrappers.Response(json.dumps(arguments), mimetype='application/json')
        else:
            response = wrappers.Response(PNG, mimetype='image/png', headers={'Content-Disposition': 'attachment'})
        return response(environ, start_response)

    _module('flask', g=types.SimpleNamespace(), request=types.SimpleNamespace(headers={}, cookies={}),
            has_request_context=lambda: True)
    module = sys.modules[f'{PKG}.utils.mcp_service']
    module.this.module.context = types.SimpleNamespace(app_router=types.SimpleNamespace(map={'/api/': api_app}))
    return types.SimpleNamespace(execute=module.McpApiToolExecutor.execute, received=received)


@pytest.mark.parametrize('path', ['references/guide.md', 'references/é.md', 'references/è.md', 'ссылки/資料.md'])
def test_a_file_path_reaches_the_route_as_the_model_wrote_it(mounted_api, path):
    tool = {'method': 'put', 'path': '/api/v2/skill_file/{version_id}/{path}', 'parameters': [
        {'name': 'version_id', 'in': 'path', 'schema': {'type': 'integer'}},
        {'name': 'path', 'in': 'path', 'schema': {'type': 'string'}}]}

    assert mounted_api.execute(tool, {'version_id': 3, 'path': path, 'content': 'hi'}) == {
        'result': {'version_id': 3, 'path': path}}
    assert mounted_api.received == [path]


def test_a_downloaded_file_keeps_its_non_ascii_name(mounted_api):
    tool = {'method': 'get', 'path': '/api/v2/artifact/{filename}', 'parameters': [
        {'name': 'filename', 'in': 'path', 'schema': {'type': 'string'}}]}

    downloaded = mounted_api.execute(tool, {'filename': 'отчёт/é.png'})['result']

    assert (downloaded.name, downloaded.data) == ('é.png', PNG)
