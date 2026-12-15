"""#7876: a local MCP server named like a built-in toolkit does not replace the built-in in the toolkit listing.

The real ``utils/toolkits_utils.py``, ``utils/toolkit_security.py`` and ``api/v2/toolkits.py`` run against a fake module
registry: static schemas, provider hub schemas, registered local servers and the admin block list.
"""
import ast
import importlib.util
import pathlib
import sys
import textwrap
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'plugins_7876_listing'
PROJECT_ID, USER_ID = 2, 3


def _module(name, **attrs):
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    sys.modules[name] = mod
    return mod


def _package(name):
    _module(name).__path__ = []


def _load(dotted, relative):
    spec = importlib.util.spec_from_file_location(dotted, PLUGIN_ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[dotted] = module
    spec.loader.exec_module(module)
    return module


def _schema(title, *tools, name_required=False):
    return {
        'title': title, 'name_required': name_required,
        'properties': {'selected_tools': {
            'items': {'enum': list(tools)},
            'args_schemas': {tool: {'title': tool} for tool in tools},
        }},
    }


def _mcp_schema(title, *tools):
    return {**_schema(title, *tools, name_required=True), 'metadata': {'local_mcp': True, 'categories': ('MCP',)}}


class Registry:
    def __init__(self):
        self.toolkit_schemas = {}
        self.provider_hub = {}
        self.mcp = {}
        self.descriptor = types.SimpleNamespace(config={})

    def get_tool_schemas_provider_hub(self, project_id, user_id, personal_project_id=None):
        return dict(self.provider_hub)

    def get_tool_schemas_mcp_sse(self, project_id, user_id, personal_project_id=None):
        return dict(self.mcp)

    def block(self, toolkits=(), tools=None):
        self.descriptor.config = {'toolkit_security': {'blocked_toolkits': list(toolkits), 'blocked_tools': tools or {}}}


@pytest.fixture
def env(isolated_sys_modules):
    registry = Registry()
    for name in (PKG, f'{PKG}.utils', f'{PKG}.api', f'{PKG}.api.v2'):
        _package(name)
    noop = lambda *a, **k: None  # noqa: E731
    log = types.SimpleNamespace(info=noop, warning=noop, error=noop, debug=noop)
    _module('pylon')
    _module('pylon.core')
    _module('pylon.core.tools', log=log)
    _module('flask', request=types.SimpleNamespace(args={}))
    _module('tools', this=types.SimpleNamespace(module=registry),
            context=types.SimpleNamespace(rpc_manager=types.SimpleNamespace(
                timeout=lambda _t: types.SimpleNamespace(projects_get_personal_project_id=lambda user_id: 99))),
            api_tools=types.SimpleNamespace(
                APIModeHandler=object, APIBase=object, endpoint_metrics=lambda func: func,
                with_modes=lambda params: params),
            auth=types.SimpleNamespace(current_user=lambda: {'id': USER_ID},
                                       decorators=types.SimpleNamespace(check_api=lambda _d: (lambda func: func))),
            config=types.SimpleNamespace(ADMINISTRATION_MODE='administration', DEFAULT_MODE='default'),
            register_openapi=lambda **kw: (lambda func: func))
    _module(f'{PKG}.utils.application_tools',
            find_suggested_toolkit_name_field=lambda toolkit_type: 'url' if toolkit_type in registry.toolkit_schemas
            or toolkit_type == 'hub_named' else None)
    _module(f'{PKG}.utils.constants', PROMPT_LIB_MODE='prompt_lib')
    _load(f'{PKG}.utils.toolkit_meta', 'utils/toolkit_meta.py')
    _load(f'{PKG}.utils.toolkit_security', 'utils/toolkit_security.py')
    toolkits_utils = _load(f'{PKG}.utils.toolkits_utils', 'utils/toolkits_utils.py')
    api = _load(f'{PKG}.api.v2.toolkits', 'api/v2/toolkits.py')
    return types.SimpleNamespace(registry=registry, utils=toolkits_utils, api=api, request=sys.modules['flask'].request)


def _listed(env, mcp_only=False):
    env.request.args = {'mcp': 'true'} if mcp_only else {}
    result, status = env.api.PromptLibAPI().get(PROJECT_ID)
    assert status == 200
    return result


class TestPlainListing:
    def test_a_built_in_keeps_its_name_when_a_local_server_shares_it(self, env):
        env.registry.toolkit_schemas = {'jira': _schema('jira', 'get_issue')}
        env.registry.mcp = {'jira': _mcp_schema('jira', 'local_tool')}

        listed = _listed(env)

        assert listed['jira'] == env.registry.toolkit_schemas['jira']

    def test_a_provider_hub_toolkit_keeps_its_name_when_a_local_server_shares_it(self, env):
        env.registry.provider_hub = {'hub': _schema('hub', 'hub_tool')}
        env.registry.mcp = {'hub': _mcp_schema('hub', 'local_tool')}

        listed = _listed(env)

        assert 'hub_tool' in listed['hub']['properties']['selected_tools']['items']['enum']

    def test_a_local_server_with_its_own_name_is_listed_and_its_name_stays_required(self, env):
        env.registry.toolkit_schemas = {'jira': _schema('jira', 'get_issue')}
        env.registry.mcp = {'my_server': _mcp_schema('my_server', 'local_tool')}

        listed = _listed(env)

        assert listed['my_server']['metadata']['local_mcp'] is True
        assert listed['my_server']['name_required'] is True

    def test_a_provider_hub_toolkit_still_derives_name_required(self, env):
        env.registry.provider_hub = {'hub_named': _schema('hub_named'), 'hub_plain': _schema('hub_plain')}

        listed = _listed(env)

        assert listed['hub_named']['name_required'] is False
        assert listed['hub_plain']['name_required'] is True


class TestMcpListing:
    def test_it_lists_the_clashing_local_server(self, env):
        env.registry.toolkit_schemas = {'jira': _schema('jira', 'get_issue')}
        env.registry.mcp = {'jira': _mcp_schema('jira', 'local_tool')}

        assert _listed(env, mcp_only=True) == {'jira': env.registry.mcp['jira']}

    def test_a_blocked_name_is_left_out_as_in_the_plain_listing(self, env):
        env.registry.mcp = {'jira': _mcp_schema('jira', 'local_tool'), 'notes': _mcp_schema('notes', 'read')}
        env.registry.block(toolkits=['JIRA'])

        assert set(_listed(env, mcp_only=True)) == {'notes'}
        assert set(_listed(env)) == {'notes'}

    def test_a_blocked_tool_is_left_out_as_in_the_plain_listing(self, env):
        env.registry.mcp = {'notes': _mcp_schema('notes', 'read', 'delete')}
        env.registry.block(tools={'notes': ['delete']})

        for listed in (_listed(env, mcp_only=True), _listed(env)):
            selected_tools = listed['notes']['properties']['selected_tools']
            assert set(selected_tools['args_schemas']) == {'read'}


class TestSchemaForToolkitRow:
    @pytest.mark.parametrize('meta', [{'local_mcp': True}, {'mcp': True, 'categories': ['MCP']}])
    def test_a_local_mcp_row_reads_its_servers_schema(self, env, meta):
        assert env.utils.schema_for_toolkit_row('jira', meta, {'jira': 'built-in'}, {'jira': 'local'}) == 'local'

    @pytest.mark.parametrize('meta', [{}, {'mcp': True}, None])
    def test_any_other_row_reads_the_listed_schema(self, env, meta):
        assert env.utils.schema_for_toolkit_row('jira', meta, {'jira': 'built-in'}, {'jira': 'local'}) == 'built-in'

    def test_an_offline_server_has_no_schema(self, env):
        assert env.utils.schema_for_toolkit_row('jira', {'local_mcp': True}, {'jira': 'built-in'}, {}) == {}


class TestTakesMcpFlag:
    def test_a_local_mcp_is_flagged_without_asking_the_registry(self, env):
        env.registry.toolkit_schemas = {'jira': _schema('jira')}
        env.registry.get_tool_schemas_mcp_sse = None

        assert env.utils.takes_mcp_flag('jira', {'local_mcp': True}, {}, PROJECT_ID, USER_ID) is True

    def test_a_built_in_is_not_flagged_while_a_local_server_shares_its_name(self, env):
        env.registry.toolkit_schemas = {'jira': _schema('jira')}
        env.registry.mcp = {'jira': _mcp_schema('jira')}

        assert env.utils.takes_mcp_flag('jira', {}, {}, PROJECT_ID, USER_ID) is False

    def test_a_type_only_a_local_server_provides_is_flagged(self, env):
        env.registry.mcp = {'my_server': _mcp_schema('my_server')}

        assert env.utils.takes_mcp_flag('my_server', {}, {}, PROJECT_ID, USER_ID) is True
        assert env.utils.takes_mcp_flag('other', {}, {}, PROJECT_ID, USER_ID) is False


class TestLocalServerSchema:
    def test_it_marks_a_created_toolkit_as_local_and_requires_its_name(self, env):
        for name in (f'{PKG}.models', f'{PKG}.methods'):
            _package(name)
        sys.modules['pylon.core.tools'].web = types.SimpleNamespace(method=lambda *a: (lambda func: func))
        models = _load(f'{PKG}.models.mcp', 'models/mcp.py')
        mcp_sse = _load(f'{PKG}.methods.mcp_sse', 'methods/mcp_sse.py')
        server = models.McpServer(name='jira', tools=[{
            'name': 'local_tool', 'description': '', 'inputSchema': {'type': 'object', 'properties': {}, 'required': []},
        }])

        schema = mcp_sse._mcp_server_to_toolkit(server)

        assert schema['metadata']['local_mcp'] is True
        assert schema['name_required'] is True


def _load_candidates(env, rows):
    query = types.SimpleNamespace(filter=lambda *a: query, first=lambda: None, all=lambda: rows)

    class Session:
        def __enter__(self):
            return types.SimpleNamespace(query=lambda *a: query)

        def __exit__(self, *exc):
            return False

    sys.modules['tools'].db = types.SimpleNamespace(with_project_schema_session=lambda project_id: Session())
    _package(f'{PKG}.models')
    _module(f'{PKG}.models.all', Application=object, ApplicationVersion=types.SimpleNamespace(id=0))
    _module(f'{PKG}.models.elitea_tools', EliteATool=types.SimpleNamespace(type='toolkit'))
    _package(f'{PKG}.utils.node_draft')
    resources = _load(f'{PKG}.utils.node_draft.resources', 'utils/node_draft/resources.py')
    return resources.load_candidates(PROJECT_ID, USER_ID, 5, 'llm', 0)


class TestNodeDraftResources:
    def test_a_local_mcp_row_lists_its_servers_tools_and_a_built_in_the_built_ins(self, env):
        env.registry.toolkit_schemas = {'jira': _schema('jira', 'get_issue')}
        env.registry.toolkit_schemas['jira']['properties']['selected_tools']['args_schemas']['get_issue'] = {
            'description': 'built-in', 'properties': {}}
        env.registry.mcp = {'jira': _mcp_schema('jira', 'get_issue')}
        env.registry.mcp['jira']['properties']['selected_tools']['args_schemas']['get_issue'] = {
            'description': 'local', 'properties': {}}
        rows = [
            types.SimpleNamespace(id=1, type='jira', name='Local', description='', settings={'selected_tools': ['get_issue']},
                                  meta={'local_mcp': True, 'mcp': True}),
            types.SimpleNamespace(id=2, type='jira', name='Builtin', description='',
                                  settings={'selected_tools': ['get_issue']}, meta={}),
        ]
        candidates = _load_candidates(env, rows)

        descriptions = {cand['name']: cand['tools'][0]['description'] for cand in candidates}
        assert descriptions == {'Local': 'local', 'Builtin': 'built-in'}

    def test_a_blocked_tool_of_a_local_server_has_no_schema_in_the_candidate(self, env):
        env.registry.mcp = {'notes': _mcp_schema('notes', 'read', 'delete')}
        for tool in ('read', 'delete'):
            env.registry.mcp['notes']['properties']['selected_tools']['args_schemas'][tool] = {
                'description': tool, 'properties': {'path': {'type': 'string'}}}
        env.registry.block(tools={'notes': ['delete']})
        rows = [types.SimpleNamespace(id=1, type='notes', name='Notes', description='',
                                      settings={'selected_tools': ['read', 'delete']}, meta={'local_mcp': True})]

        [candidate] = _load_candidates(env, rows)

        assert candidate['tools'] == [{'name': 'read', 'description': 'read', 'params': {'path': 'str'}},
                                      {'name': 'delete', 'description': ''}]


class TestTakesMcpFlagProviderHub:
    def test_a_provider_hub_toolkit_is_not_flagged_while_a_local_server_shares_its_name(self, env):
        env.registry.mcp = {'hub': _mcp_schema('hub')}

        assert env.utils.takes_mcp_flag('hub', {}, {'module': 'hub_loader'}, PROJECT_ID, USER_ID) is False

    def test_a_local_mcp_with_a_module_setting_is_still_flagged(self, env):
        assert env.utils.takes_mcp_flag('hub', {'local_mcp': True}, {'module': 'x'}, PROJECT_ID, USER_ID) is True

    @pytest.mark.parametrize('settings', [{}, {'module': ''}, None])
    def test_settings_without_a_module_leave_the_rule_as_it_was(self, env, settings):
        env.registry.mcp = {'my_server': _mcp_schema('my_server')}

        assert env.utils.takes_mcp_flag('my_server', {}, settings, PROJECT_ID, USER_ID) is True


class TestUpdateKeepsLocalMcp:
    @pytest.mark.parametrize('request_meta', [None, {}, {'local_mcp': False}, {'local_mcp': True}])
    def test_an_unchanged_type_keeps_the_stored_marker_whatever_the_request_sends(self, env, request_meta):
        stored = types.SimpleNamespace(type='jira', meta={'local_mcp': True})
        payload = {'type': 'jira', 'meta': request_meta}

        assert env.utils.update_keeps_local_mcp(stored, payload, PROJECT_ID, USER_ID) is True

    def test_an_unchanged_type_of_a_stored_built_in_ignores_a_spoofed_claim(self, env):
        env.registry.mcp = {'jira': _mcp_schema('jira')}
        stored = types.SimpleNamespace(type='jira', meta={})

        assert env.utils.update_keeps_local_mcp(stored, {'type': 'jira', 'meta': {'local_mcp': True}},
                                                PROJECT_ID, USER_ID) is False

    def test_a_changed_type_is_decided_by_the_claim_and_the_registry(self, env):
        stored = types.SimpleNamespace(type='my_server', meta={'local_mcp': True})
        claim = {'type': 'github', 'meta': {'local_mcp': True}}

        assert env.utils.update_keeps_local_mcp(stored, claim, PROJECT_ID, USER_ID) is False
        env.registry.mcp = {'github': _mcp_schema('github')}
        assert env.utils.update_keeps_local_mcp(stored, claim, PROJECT_ID, USER_ID) is True
        assert env.utils.update_keeps_local_mcp(stored, {'type': 'github', 'meta': {}}, PROJECT_ID, USER_ID) is False

    def test_a_missing_row_is_decided_as_on_create(self, env):
        env.registry.mcp = {'jira': _mcp_schema('jira')}

        assert env.utils.update_keeps_local_mcp(None, {'type': 'jira', 'meta': {'local_mcp': True}},
                                                PROJECT_ID, USER_ID) is True
        assert env.utils.update_keeps_local_mcp(None, {'type': 'other', 'meta': {'local_mcp': True}},
                                                PROJECT_ID, USER_ID) is False


class TestUpdateOntoAProviderHubType:
    def test_a_type_change_onto_a_provider_hub_toolkit_is_not_local_even_with_a_server_of_its_name(self, env):
        env.registry.mcp = {'hub': _mcp_schema('hub')}
        stored = types.SimpleNamespace(type='my_server', meta={'local_mcp': True})
        payload = {'type': 'hub', 'settings': {'module': 'hub_loader'}, 'meta': {'local_mcp': True}}

        assert env.utils.update_keeps_local_mcp(stored, payload, PROJECT_ID, USER_ID) is False
        assert env.utils.update_keeps_local_mcp(None, payload, PROJECT_ID, USER_ID) is False

    def test_the_same_change_without_a_module_is_local(self, env):
        env.registry.mcp = {'hub': _mcp_schema('hub')}
        stored = types.SimpleNamespace(type='my_server', meta={'local_mcp': True})
        payload = {'type': 'hub', 'settings': {'module': ''}, 'meta': {'local_mcp': True}}

        assert env.utils.update_keeps_local_mcp(stored, payload, PROJECT_ID, USER_ID) is True

    def test_an_unchanged_type_still_follows_the_stored_row(self, env):
        stored = types.SimpleNamespace(type='hub', meta={'local_mcp': True})
        payload = {'type': 'hub', 'settings': {'module': 'hub_loader'}, 'meta': {}}

        assert env.utils.update_keeps_local_mcp(stored, payload, PROJECT_ID, USER_ID) is True


class TestNewRowClaimOnAProviderHubType:
    """``local_mcp_claim_holds`` lifted from ``models/pd/tool.py``: a new toolkit's claim on a provider hub type."""

    @pytest.fixture
    def claim_holds(self, env):
        source = (PLUGIN_ROOT / 'models' / 'pd' / 'tool.py').read_text()
        node = next(n for n in ast.parse(source).body
                    if isinstance(n, ast.FunctionDef) and n.name == 'local_mcp_claim_holds')
        namespace = {'this': sys.modules['tools'].this, 'is_local_mcp': sys.modules[f'{PKG}.utils.toolkit_meta'].is_local_mcp,
                     'get_mcp_schemas': env.utils.get_mcp_schemas, '_stored_toolkit': lambda *a: None}
        exec(textwrap.dedent('\n'.join(source.splitlines()[node.lineno - 1:node.end_lineno])), namespace)  # pylint: disable=W0122
        return namespace['local_mcp_claim_holds']

    def test_a_claim_on_a_provider_hub_type_with_no_server_does_not_hold(self, env, claim_holds):
        env.registry.provider_hub = {'hub': _schema('hub')}

        assert claim_holds('hub', {'selected_tools': []}, None, PROJECT_ID, USER_ID) is False

    def test_it_holds_once_a_server_of_that_name_is_registered(self, env, claim_holds):
        env.registry.provider_hub = {'hub': _schema('hub')}
        env.registry.mcp = {'hub': _mcp_schema('hub')}

        assert claim_holds('hub', {'selected_tools': []}, None, PROJECT_ID, USER_ID) is True

    def test_a_type_nothing_else_provides_holds_unregistered(self, env, claim_holds):
        env.registry.provider_hub = {'hub': _schema('hub')}
        env.registry.toolkit_schemas = {'jira': _schema('jira')}

        assert claim_holds('my_server', {}, None, PROJECT_ID, USER_ID) is True
        assert claim_holds('jira', {}, None, PROJECT_ID, USER_ID) is False

    def test_a_module_setting_refuses_even_a_registered_server(self, env, claim_holds):
        env.registry.mcp = {'hub': _mcp_schema('hub')}

        assert claim_holds('hub', {'module': 'hub_loader'}, None, PROJECT_ID, USER_ID) is False
