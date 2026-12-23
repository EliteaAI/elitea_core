"""#7876: the server, not the request, decides whether a saved toolkit is a local MCP.

On create (``api/v2/tools.py``) ``meta.local_mcp`` is kept only for a type that is a local server registered for the
caller; on update (``api/v2/tool.py``) the stored row's marker replaces whatever the request sent, before validation.
The real handlers run with the real ``toolkits_utils``, ``toolkit_meta`` and ``toolkit_security``; the models, the
database and the Pylon runtime are fakes.
"""
import copy
import functools
import importlib.util
import pathlib
import sys
import types
from contextlib import contextmanager
from unittest import mock

import pytest
from pydantic import ValidationError

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'plugins_7876_save'
PROJECT_ID, USER_ID, TOOL_ID = 2, 3, 9


def _module(name, **attrs):
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    sys.modules[name] = mod
    return mod


def _load(dotted, relative):
    spec = importlib.util.spec_from_file_location(dotted, PLUGIN_ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[dotted] = module
    spec.loader.exec_module(module)
    return module


class FakeTool:
    def __init__(self, data):
        self.type = data['type']
        self.name = data.get('name')
        self.settings = data.get('settings') or {}
        self.meta = data['meta']

    def fix_name(self, project_id):
        pass

    def dict(self):
        return {'type': self.type, 'name': self.name, 'settings': self.settings, 'meta': self.meta}


class FakeDetails:
    @classmethod
    def from_orm(cls, row):
        return cls()

    def dict(self):
        return {}

    def __getattr__(self, name):
        return lambda *a, **k: None


class Env:
    """The registered local servers, the static registry and the stored rows under the test's control."""

    def __init__(self):
        self.toolkit_schemas = {'jira': {'title': 'jira'}}
        self.mcp = {}
        self.mcp_lookups = 0
        self.stored_meta = {}
        self.stored_type = 'jira'
        self.stored_settings = {}
        self.validated = []
        self.saved = []
        self.updated = []
        self.descriptor = types.SimpleNamespace(config={})

    def get_tool_schemas_mcp_sse(self, project_id, user_id, personal_project_id=None):
        self.mcp_lookups += 1
        return dict(self.mcp)

    def get_tool_schemas_provider_hub(self, project_id, user_id, personal_project_id=None):
        return {}

    def model_validate(self, data):
        self.validated.append(copy.deepcopy(data))
        if data.get('refuse'):
            raise ValidationError.from_exception_data('ToolAPIUpdateModel', [])
        return FakeTool(data)

    @contextmanager
    def session(self, project_id=None):
        query = mock.MagicMock()
        for chained in ('filter', 'with_for_update', 'join'):
            getattr(query, chained).return_value = query
        query.first.return_value = None if self.stored_meta is None else \
            types.SimpleNamespace(type=self.stored_type, meta=self.stored_meta, settings=self.stored_settings)
        query.all.return_value = []
        query.update.side_effect = self.updated.append
        yield types.SimpleNamespace(query=lambda *_: query, add=self.saved.append, commit=lambda: None)


@pytest.fixture
def env(isolated_sys_modules):
    env = Env()
    for stubbed in [name for name, mod in sys.modules.items()
                    if name.split('.')[0] == 'sqlalchemy' and getattr(mod, '__file__', None) is None]:
        del sys.modules[stubbed]
    for name in (PKG, f'{PKG}.api', f'{PKG}.api.v2', f'{PKG}.utils', f'{PKG}.models', f'{PKG}.models.pd',
                 f'{PKG}.models.enums', 'pylon', 'pylon.core'):
        _module(name).__path__ = []
    noop = lambda *a, **k: None  # noqa: E731
    _module('pylon.core.tools', log=types.SimpleNamespace(info=noop, warning=noop, error=noop, debug=noop))
    request = types.SimpleNamespace(json=None)
    request.get_json = lambda **kwargs: request.json
    _module('flask', request=request)
    _module('yaml', safe_load=lambda s: s, YAMLError=type('YAMLError', (Exception,), {}))
    folder_rpc = types.SimpleNamespace(social_resolve_entity_access=lambda **kw: 'full')
    _module('tools',
            this=types.SimpleNamespace(module=env),
            context=types.SimpleNamespace(rpc_manager=types.SimpleNamespace(
                timeout=lambda _t: types.SimpleNamespace(projects_get_personal_project_id=lambda user_id: 99))),
            api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, endpoint_metrics=lambda f: f,
                                            with_modes=lambda params: params),
            auth=types.SimpleNamespace(current_user=lambda: {'id': USER_ID},
                                       decorators=types.SimpleNamespace(check_api=lambda _d: (lambda f: f))),
            config=types.SimpleNamespace(ADMINISTRATION_MODE='administration', DEFAULT_MODE='default'),
            db=types.SimpleNamespace(get_session=env.session, with_project_schema_session=env.session),
            serialize=lambda value: value.dict() if isinstance(value, FakeTool) else {},
            store_secrets=noop, register_openapi=lambda **kw: (lambda f: f),
            rpc_tools=types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(
                rpc=types.SimpleNamespace(timeout=lambda _t: folder_rpc))))
    meta_column = types.SimpleNamespace(__eq__=lambda other: True)
    eliteatool = type('EliteATool', (), {'meta': meta_column, 'settings': meta_column, 'id': meta_column, 'type': meta_column,
                                         '__init__': lambda self, **kw: self.__dict__.update(kw)})
    _module(f'{PKG}.models.all', EliteATool=eliteatool, ApplicationVersion=mock.MagicMock())
    _module(f'{PKG}.models.elitea_tools', EliteATool=eliteatool, EntityToolMapping=mock.MagicMock())
    _module(f'{PKG}.models.enums.events', ApplicationEvents=mock.MagicMock())
    _module(f'{PKG}.models.enums.all', ToolEntityTypes=mock.MagicMock(), AgentTypes=mock.MagicMock())
    _module(f'{PKG}.utils.schedule_prerun', recheck_toolkit_triggers_later=noop)
    validator = types.SimpleNamespace(model_validate=env.model_validate)
    _module(f'{PKG}.models.pd.tool', ToolDetails=FakeDetails, ToolCreateModel=validator,
            ToolAPIUpdateModel=validator, ToolUpdateRelationModel=object)
    _module(f'{PKG}.utils.constants', PROMPT_LIB_MODE='prompt_lib')
    _module(f'{PKG}.utils.pipeline_utils', from_str_to_yaml=lambda s: s)
    _module(f'{PKG}.utils.web_search', shared_toolkit_error=lambda *a, **k: None)
    _module(f'{PKG}.utils.application_tools',
            toolkits_listing=noop, wrap_provider_hub_secret_fields=noop, find_suggested_toolkit_name_field=noop,
            delete_toolkit=noop, toolkit_change_relation=noop,
            ToolkitChangeRelationError=type('ToolkitChangeRelationError', (Exception,), {}),
            expand_toolkit_settings=noop,
            ValidatorNotSupportedError=type('ValidatorNotSupportedError', (Exception,), {}),
            ConfigurationExpandError=type('ConfigurationExpandError', (Exception,), {}))
    for name in ('toolkit_meta', 'toolkit_security', 'toolkits_utils', 'folder_access', 'permissions', 'discovery_switch',
                 'stored_oauth_tokens', 'mcp_tool_list'):
        _load(f'{PKG}.utils.{name}', f'utils/{name}.py')
    env.create_api = _load(f'{PKG}.api.v2.tools', 'api/v2/tools.py').PromptLibAPI()
    env.update_api = _load(f'{PKG}.api.v2.tool', 'api/v2/tool.py').PromptLibAPI()
    env.update_api.module = mock.MagicMock()
    env.create_api.module = mock.MagicMock()
    env.request = request
    return env


def create(env, toolkit_type, meta, settings=None):
    env.request.json = {'type': toolkit_type, 'name': 'Mine', 'settings': settings or {'selected_tools': []},
                        'meta': meta}
    response, status = env.create_api.post(PROJECT_ID)
    assert status == 201, response
    [row] = env.saved
    return env.validated[-1]['meta'], row.meta


def update(env, meta=None, toolkit_type='jira', settings=None):
    env.request.json = {'type': toolkit_type, 'name': 'Mine', 'settings': settings or {}, 'refuse': True}
    if meta is not None:
        env.request.json['meta'] = meta
    env.update_api.put(PROJECT_ID, TOOL_ID)
    return env.validated[-1]['meta']


class TestCreate:
    def test_a_registered_local_server_named_like_a_built_in_keeps_the_marker(self, env):
        env.mcp = {'jira': {'title': 'jira'}}

        validated_meta, saved_meta = create(env, 'jira', {'local_mcp': True, 'categories': ['MCP']})

        assert validated_meta['local_mcp'] is True
        assert saved_meta['local_mcp'] is True and saved_meta['mcp'] is True

    def test_a_legacy_claim_for_a_registered_server_is_stamped_with_the_marker(self, env):
        env.mcp = {'jira': {'title': 'jira'}}

        validated_meta, _ = create(env, 'jira', {'mcp': True, 'categories': ['MCP']})

        assert validated_meta['local_mcp'] is True

    @pytest.mark.parametrize('claim', [{'local_mcp': True}, {'mcp': True, 'categories': ['MCP']}])
    def test_a_spoofed_claim_on_a_built_in_with_no_such_server_is_dropped_before_validation(self, env, claim):
        validated_meta, saved_meta = create(env, 'jira', dict(claim))

        assert 'local_mcp' not in validated_meta and 'mcp' not in validated_meta
        assert 'local_mcp' not in saved_meta and 'mcp' not in saved_meta

    def test_a_built_in_is_not_flagged_mcp_while_a_local_server_shares_its_name(self, env):
        env.mcp = {'jira': {'title': 'jira'}}

        _, saved_meta = create(env, 'jira', {})

        assert saved_meta == {}

    def test_an_unmarked_type_only_a_local_server_provides_is_still_flagged_mcp(self, env):
        env.mcp = {'my_server': {'title': 'my_server'}}

        _, saved_meta = create(env, 'my_server', {})

        assert saved_meta == {'mcp': True}

    def test_no_claim_and_a_built_in_type_never_asks_the_registry(self, env):
        create(env, 'jira', {})

        assert env.mcp_lookups == 0


class TestUpdate:
    @pytest.mark.parametrize('stored', [{'local_mcp': True}, {'mcp': True, 'categories': ['MCP']}])
    def test_a_stored_local_mcp_keeps_its_marker_when_the_request_drops_it(self, env, stored):
        env.stored_meta = stored

        assert update(env, {'icon_meta': {'name': 'x'}}) == {'icon_meta': {'name': 'x'}, 'local_mcp': True}

    def test_a_stored_local_mcp_keeps_its_marker_when_the_request_omits_meta(self, env):
        env.stored_meta = {'local_mcp': True}

        assert update(env) == {'local_mcp': True}

    @pytest.mark.parametrize('claim', [{'local_mcp': True}, {'mcp': True, 'categories': ['MCP']}])
    def test_a_stored_built_in_cannot_be_turned_into_a_local_mcp(self, env, claim):
        env.stored_meta = {}
        env.mcp = {'jira': {'title': 'jira'}}

        assert update(env, dict(claim)) == {}

    def test_a_missing_row_claims_nothing_without_a_registered_server(self, env):
        env.stored_meta = None

        assert update(env, {'local_mcp': True}) == {}

    def test_a_missing_row_keeps_a_claim_on_a_registered_server_as_a_create_does(self, env):
        env.stored_meta = None
        env.mcp = {'jira': {'title': 'jira'}}

        assert update(env, {'local_mcp': True}) == {'local_mcp': True}


class TestUpdateChangingTheType:
    """A stored local MCP whose type an update changes is decided as on create, not by its stored marker."""

    def test_a_local_row_moved_onto_a_built_in_with_no_server_loses_the_marker_before_validation(self, env):
        env.stored_type, env.stored_meta = 'my_server', {'local_mcp': True, 'mcp': True, 'categories': ['MCP']}

        validated_meta = update(env, {'local_mcp': True, 'mcp': True, 'categories': ['MCP']}, toolkit_type='github')

        assert 'local_mcp' not in validated_meta and 'mcp' not in validated_meta

    def test_a_local_row_moved_onto_another_registered_server_keeps_a_claimed_marker(self, env):
        env.stored_type, env.stored_meta = 'my_server', {'local_mcp': True}
        env.mcp = {'github': {'title': 'github'}}

        assert update(env, {'local_mcp': True}, toolkit_type='github') == {'local_mcp': True}

    def test_a_local_row_moved_onto_a_provider_hub_toolkit_loses_the_marker(self, env):
        env.stored_type, env.stored_meta = 'my_server', {'local_mcp': True}
        env.mcp = {'hub': {'title': 'hub'}}

        validated_meta = update(env, {'local_mcp': True}, toolkit_type='hub', settings={'module': 'hub_loader'})

        assert validated_meta == {}

    def test_a_local_row_moved_onto_a_registered_server_without_claiming_is_not_local(self, env):
        env.stored_type, env.stored_meta = 'my_server', {'local_mcp': True}
        env.mcp = {'github': {'title': 'github'}}

        assert update(env, {}, toolkit_type='github') == {}


class TestProviderHubIsNotFlaggedMcp:
    """A provider hub toolkit (its loader ``module`` in settings) sharing a name with a local server is not an MCP."""

    def test_on_create(self, env):
        env.mcp = {'hub': {'title': 'hub'}}

        _, saved_meta = create(env, 'hub', {}, settings={'module': 'hub_loader'})

        assert saved_meta == {}

    def test_on_update(self, env):
        env.mcp = {'hub': {'title': 'hub'}}
        env.stored_meta = {}
        env.request.json = {'type': 'hub', 'name': 'Mine', 'settings': {'module': 'hub_loader'}, 'meta': {}}

        env.update_api.put(PROJECT_ID, TOOL_ID)

        [written] = env.updated
        assert written['meta'] == {}

    def test_an_update_of_a_type_only_a_local_server_provides_is_flagged(self, env):
        env.mcp = {'my_server': {'title': 'my_server'}}
        env.stored_meta = {}
        env.request.json = {'type': 'my_server', 'name': 'Mine', 'settings': {}, 'meta': {}}

        env.update_api.put(PROJECT_ID, TOOL_ID)

        [written] = env.updated
        assert written['meta'] == {'mcp': True}


class TestUpdateKeepsTheAvailableTools:
    """A form that did not load new tools does not send the list, and Save must not erase it."""

    TOOLS = [{'label': 'ping', 'value': 'ping'}]

    def save(self, env, settings):
        env.stored_meta = {}
        env.stored_settings = {'url': 'https://mcp.example.test/mcp', 'available_mcp_tools': self.TOOLS}
        env.request.json = {'type': 'mcp', 'name': 'Mine', 'settings': settings, 'meta': {}}
        env.update_api.put(PROJECT_ID, TOOL_ID)
        [written] = env.updated
        return written['settings']

    def test_an_omitted_list_keeps_the_stored_one(self, env):
        saved = self.save(env, {'url': 'https://mcp.example.test/mcp/', 'timeout': 5})

        assert saved['available_mcp_tools'] == self.TOOLS and saved['timeout'] == 5

    def test_a_sent_list_replaces_the_stored_one(self, env):
        saved = self.save(env, {'url': 'https://mcp.example.test/mcp', 'available_mcp_tools': []})

        assert saved['available_mcp_tools'] == []

    def test_another_server_does_not_inherit_the_list(self, env):
        assert 'available_mcp_tools' not in self.save(env, {'url': 'https://other.example.test/mcp'})


class TestStrippedClaimStaysStripped:
    """A refused claim keeps no ``categories: ['MCP']`` for the name-inferred ``meta.mcp`` to rebuild the legacy
    signature with."""

    def test_a_create_of_a_registered_type_with_only_the_mcp_categories_is_not_local(self, env):
        env.mcp = {'my_server': {'title': 'my_server'}}

        _, saved_meta = create(env, 'my_server', {'categories': ['MCP']})

        assert saved_meta == {'mcp': True}
        assert not (saved_meta.get('local_mcp') or saved_meta.get('categories'))

    def test_a_same_type_update_of_a_stored_built_in_row_is_not_local_afterwards(self, env):
        env.stored_type, env.stored_meta = 'my_server', {}
        env.mcp = {'my_server': {'title': 'my_server'}}
        env.request.json = {'type': 'my_server', 'name': 'Mine', 'settings': {}, 'meta': {'categories': ['MCP']}}

        env.update_api.put(PROJECT_ID, TOOL_ID)

        [written] = env.updated
        assert written['meta'] == {'mcp': True}


def test_a_create_never_hands_a_client_id_to_validation(env):
    env.request.json = {'id': 5, 'type': 'jira', 'name': 'Mine', 'settings': {'selected_tools': []},
                        'meta': {'local_mcp': True}}

    env.create_api.post(PROJECT_ID)

    assert 'id' not in env.validated[-1]
