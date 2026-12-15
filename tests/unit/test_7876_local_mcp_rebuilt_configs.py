"""#7876: paths that hand a toolkit to the runtime keep what makes it a local MCP.

A local server named like an internal prebuilt ``mcp_<x>`` is not the internal MCP: no PAT gate, no PAT written into
its settings (the real ``utils/internal_tools.py``). The web search injection carries the toolkit's ``meta`` into the
config it rebuilds (the real ``utils/web_search.py``).
"""
import pathlib
import sys
import types

import pytest

TESTS_DIR = pathlib.Path(__file__).resolve().parents[1]
PLUGIN_ROOT = TESTS_DIR.parent
sys.path.insert(0, str(TESTS_DIR))

from fixtures.helpers import load_module_with_stubs  # noqa: E402  pylint: disable=C0413

PKG = 'plugins_7876_rebuilt.elitea_core'
PREBUILT_URL = 'https://elitea.example/app/{project_id}/mcp/'


class _Log:
    def __getattr__(self, name):
        return lambda *args, **kwargs: None


@pytest.fixture
def loaded(isolated_sys_modules):
    module = types.SimpleNamespace(
        get_mcp_prebuilt_config=lambda toolkit_type: {'url': PREBUILT_URL},
        toolkit_schemas={},
    )
    tools = types.ModuleType('tools')
    tools.auth = types.SimpleNamespace()
    tools.this = types.SimpleNamespace(module=module, descriptor=types.SimpleNamespace(config={}))
    tools.config = types.SimpleNamespace(APP_HOST='http://localhost')
    tools.VaultClient = object
    tools.rpc_tools = types.SimpleNamespace(RpcMixin=object)
    pylon_tools = types.ModuleType('pylon.core.tools')
    pylon_tools.log = _Log()
    sys.modules.update({'tools': tools, 'pylon': types.ModuleType('pylon'), 'pylon.core': types.ModuleType('pylon.core'),
                        'pylon.core.tools': pylon_tools})
    for name in ('plugins_7876_rebuilt', PKG, f'{PKG}.utils', f'{PKG}.utils.builder'):
        package = types.ModuleType(name)
        package.__path__ = []
        sys.modules[name] = package
    mcp_config = types.ModuleType(f'{PKG}.utils.mcp_config')
    mcp_config.is_mcp_exposure_enabled = lambda: True
    support = types.ModuleType(f'{PKG}.utils.support_utils')
    support.get_support_config = lambda: {'enabled': False, 'project_id': None}
    sys.modules.update({mcp_config.__name__: mcp_config, support.__name__: support})
    for dep in ('governance', 'internal_base_url', 'platform_buckets', 'builder_keys', 'toolkit_meta',
                'tool_spend_features'):
        load_module_with_stubs(PLUGIN_ROOT / 'utils' / f'{dep}.py', f'{PKG}.utils.{dep}')
    load_module_with_stubs(PLUGIN_ROOT / 'utils' / 'builder' / 'prompts.py', f'{PKG}.utils.builder.prompts')
    internal_tools = load_module_with_stubs(PLUGIN_ROOT / 'utils' / 'internal_tools.py', f'{PKG}.utils.internal_tools')
    web_search = load_module_with_stubs(PLUGIN_ROOT / 'utils' / 'web_search.py', f'{PKG}.utils.web_search')
    return types.SimpleNamespace(internal_tools=internal_tools, web_search=web_search)


class TestMatchInternalMcp:
    def test_an_internal_prebuilt_still_matches(self, loaded):
        config = {'type': 'mcp_elitea', 'settings': {'selected_tools': []}, 'meta': {'mcp': True}}

        assert loaded.internal_tools._match_internal_mcp(config) == (True, PREBUILT_URL)

    @pytest.mark.parametrize('meta', [{'local_mcp': True}, {'mcp': True, 'categories': ['MCP']}])
    def test_a_local_server_with_the_prebuilt_name_does_not(self, loaded, meta):
        config = {'type': 'mcp_elitea', 'settings': {'selected_tools': []}, 'meta': meta}

        assert loaded.internal_tools._match_internal_mcp(config) == (False, None)
        assert loaded.internal_tools.is_internal_mcp_toolkit(config) is False

    def test_its_settings_get_no_pat(self, loaded):
        loaded.internal_tools._get_user_token = lambda user_id: 'pat-secret'
        tool = {'type': 'mcp_elitea', 'settings': {'selected_tools': []}, 'meta': {'local_mcp': True}}

        loaded.internal_tools.resolve_internal_mcp_tools([tool], 3, 2, admitted_run=False)

        assert tool['settings'] == {'selected_tools': []}


class TestWebSearchInjection:
    def test_the_rebuilt_config_carries_the_toolkits_meta(self, loaded, monkeypatch):
        ws = loaded.web_search
        meta = {'shared': True, 'local_mcp': True}
        monkeypatch.setattr(ws, 'feature_map', lambda schemas: {})
        monkeypatch.setattr(ws, 'toolkit_feature', lambda tool, features: None)
        monkeypatch.setattr(ws, 'web_search_availability', lambda project_id, user_id: {
            'available': True, 'resolved': {'owner_project_id': 1, 'toolkit_id': 7, 'type': 'search'}})
        monkeypatch.setattr(ws, '_chat_tools', lambda toolkit_type: ['search'])
        predict_utils = types.ModuleType(f'{PKG}.utils.predict_utils')
        predict_utils.get_toolkit_config = lambda project_id, user_id, toolkit_id: {
            'type': 'search', 'settings': {'selected_tools': ['search']}, 'meta': meta}
        application_tools = types.ModuleType(f'{PKG}.utils.application_tools')
        application_tools.ValidatorNotSupportedError = type('ValidatorNotSupportedError', (Exception,), {})
        monkeypatch.setitem(sys.modules, predict_utils.__name__, predict_utils)
        monkeypatch.setitem(sys.modules, application_tools.__name__, application_tools)

        injected = ws.inject_internal_web_search_tool([ws.WEB_SEARCH_INTERNAL_TOOL_KEY], 3, 2, [])

        assert injected['meta'] == meta
