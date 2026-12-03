"""#7876: a local MCP toolkit named like a built-in is validated against its own server, not the built-in's schema.

The real ``models/pd/tool.py`` runs with its heavy imports stubbed; the "no longer available" error comes from the real
``raise_validation_error_if_any`` lifted out of ``utils/application_tools.py``.
"""
import ast
import contextlib
import importlib.util
import pathlib
import sys
import textwrap
import types

import pytest
from pydantic import BaseModel, ConfigDict, ValidationError

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PROJECT_ID, USER_ID = 2, 3
LOCAL = {'local_mcp': True, 'mcp': True, 'categories': ['MCP']}
LEGACY = {'mcp': True, 'categories': ['MCP']}


def _module(name, **attrs):
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    return mod


def _load(dotted, relative):
    spec = importlib.util.spec_from_file_location(dotted, PLUGIN_ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[dotted] = module
    spec.loader.exec_module(module)
    return module


def _lifted_validation_errors():
    source = (PLUGIN_ROOT / 'utils' / 'application_tools.py').read_text()
    wanted = {'_transform_deprecated_tools_errors', 'raise_validation_error_if_any'}
    lines = source.splitlines()
    namespace = {'ValidationError': ValidationError}
    for node in ast.parse(source).body:
        if isinstance(node, ast.FunctionDef) and node.name in wanted:
            exec(textwrap.dedent('\n'.join(lines[node.lineno - 1:node.end_lineno])), namespace)  # pylint: disable=W0122
    return namespace['raise_validation_error_if_any']


def _server_schema(*tools):
    return {'title': 'jira', 'properties': {'selected_tools': {'items': {'enum': list(tools)}}}}


class _Column:  # pylint: disable=R0903
    def __eq__(self, other):
        return other


class Env:
    def __init__(self):
        self.stored_meta = {}
        self.mcp_schemas = {}
        self.toolkit_schemas = {}
        self.provider_hub = {}
        self.validator_ok = False
        self.expanded = []
        self.validated = []
        self.static_name_lookups = []

    def expand(self, type_, settings, project_id, user_id):
        self.expanded.append(type_)
        return settings

    def validator(self, settings, type_, project_id, user_id):
        self.validated.append(type_)
        if self.validator_ok:
            return {'ok': True, 'result': settings}
        return {'ok': False, 'error': [{'type': 'missing', 'loc': ('jira_configuration',), 'msg': 'Field required'}]}

    @contextlib.contextmanager
    def session(self, project_id):
        stored = self.stored_meta

        class Query:
            def __init__(self, *_):
                self.toolkit_id = None

            def where(self, toolkit_id):
                self.toolkit_id = toolkit_id
                return self

            def first(self):
                return types.SimpleNamespace(meta=stored[self.toolkit_id]) if self.toolkit_id in stored else None

        yield types.SimpleNamespace(query=Query)

    def get_tool_schemas_provider_hub(self, project_id, user_id):
        return self.provider_hub

    def name_field(self, toolkit_type, for_configuration=False):
        self.static_name_lookups.append(toolkit_type)
        return 'base_url'


@pytest.fixture(scope='module')
def loaded():
    saved = dict(sys.modules)
    env = Env()
    noop = lambda *a, **k: None  # noqa: E731
    for pkg in ('plugins', 'plugins.elitea_core', 'plugins.elitea_core.models', 'plugins.elitea_core.models.pd',
                'plugins.elitea_core.models.enums', 'plugins.elitea_core.utils'):
        package = types.ModuleType(pkg)
        package.__path__ = []
        sys.modules[pkg] = package
    log = types.SimpleNamespace(info=noop, error=noop, warning=noop, debug=noop, exception=noop)
    sys.modules['pylon'] = _module('pylon')
    sys.modules['pylon.core'] = _module('pylon.core')
    sys.modules['pylon.core.tools'] = _module('pylon.core.tools', log=log)
    sys.modules['tools'] = _module(
        'tools', auth=types.SimpleNamespace(current_user=lambda: {'id': USER_ID}), serialize=lambda value: value,
        db=types.SimpleNamespace(get_session=env.session),
        this=types.SimpleNamespace(module=env))
    env.toolkit_settings_validator = env.validator

    class _Permissive(BaseModel):
        model_config = ConfigDict(extra='allow', from_attributes=True)

    stubs = {
        'plugins.elitea_core.models.all': {'Application': type('A', (), {}), 'ApplicationVersion': type('V', (), {})},
        'plugins.elitea_core.models.elitea_tools': {'EliteATool': types.SimpleNamespace(meta='meta', id=_Column())},
        'plugins.elitea_core.models.pd.collection_base': {'AuthorBaseModel': _Permissive},
        'plugins.elitea_core.utils.authors': {'get_authors_data': lambda **k: []},
        'plugins.elitea_core.utils.export_import': {'generate_repeatable_uuid': lambda **k: 'uuid'},
        'plugins.elitea_core.utils.toolkits_utils': {'get_mcp_schemas': lambda project_id, user_id: env.mcp_schemas},
        'plugins.elitea_core.utils.application_tools': {
            'expand_toolkit_settings': env.expand,
            'ValidatorNotSupportedError': type('ValidatorNotSupportedError', (Exception,), {}),
            'ConfigurationExpandError': type('ConfigurationExpandError', (Exception,), {}),
            'raise_validation_error_if_any': _lifted_validation_errors(),
            'find_suggested_toolkit_name_field': env.name_field,
            'find_suggested_toolkit_max_length': lambda **k: None,
        },
    }
    for name, attrs in stubs.items():
        sys.modules[name] = _module(name, **attrs)
    _load('plugins.elitea_core.utils.toolkit_meta', 'utils/toolkit_meta.py')
    _load('plugins.elitea_core.models.enums.all', 'models/enums/all.py')
    tool = _load('plugins.elitea_core.models.pd.tool', 'models/pd/tool.py')
    yield tool, env
    sys.modules.clear()
    sys.modules.update(saved)


@pytest.fixture
def tool_models(loaded):
    tool, env = loaded
    env.mcp_schemas = {}
    env.stored_meta = {}
    env.toolkit_schemas = {}
    env.provider_hub = {}
    env.validator_ok = False
    env.expanded.clear()
    env.validated.clear()
    env.static_name_lookups.clear()
    return tool, env


def _create(tool, meta, selected_tools=('get_issue',), model='ToolCreateModel', toolkit_type='jira', toolkit_id=None,
            settings=None):
    values = {'type': toolkit_type, 'name': 'My Jira', 'meta': dict(meta),
              'settings': settings or {'selected_tools': list(selected_tools)},
              'author_id': USER_ID, 'project_id': PROJECT_ID, 'user_id': USER_ID}
    if toolkit_id is not None:
        values['id'] = toolkit_id
    return getattr(tool, model).model_validate(values)


def _details(tool, meta, selected_tools=('get_issue',), model='ToolValidatedDetails'):
    return getattr(tool, model).model_validate({
        'id': 9, 'type': 'jira', 'name': 'My Jira', 'settings': {'selected_tools': list(selected_tools)},
        'meta': dict(meta), 'author_id': USER_ID, 'created_at': '2026-12-03T00:00:00', 'project_id': PROJECT_ID,
        'user_id': USER_ID})


VALIDATE = [_create, _details]


@pytest.mark.parametrize('validate', VALIDATE)
@pytest.mark.parametrize('meta', [LOCAL, LEGACY])
def test_a_local_mcp_skips_the_built_in_expansion_and_validator(tool_models, validate, meta):
    tool, env = tool_models

    validate(tool, meta)

    assert env.expanded == [] and env.validated == []


@pytest.mark.parametrize('validate', VALIDATE)
def test_a_built_in_of_the_same_name_is_still_validated(tool_models, validate):
    tool, env = tool_models
    env.mcp_schemas = {'jira': _server_schema('get_issue')}

    with pytest.raises(ValidationError):
        validate(tool, {'mcp': True})

    assert env.expanded == ['jira'] and env.validated == ['jira']


@pytest.mark.parametrize('validate', VALIDATE)
def test_an_online_server_accepts_tools_it_has(tool_models, validate):
    tool, env = tool_models
    env.mcp_schemas = {'jira': _server_schema('get_issue', 'create_issue')}

    validate(tool, LOCAL, selected_tools=('get_issue', 'create_issue'))


@pytest.mark.parametrize('model, toolkit_id', [('ToolCreateModel', None), ('ToolAPIUpdateModel', 9)])
def test_an_online_server_refuses_tools_it_no_longer_has_on_a_write(tool_models, model, toolkit_id):
    tool, env = tool_models
    env.mcp_schemas = {'jira': _server_schema('get_issue')}
    env.stored_meta = {9: LOCAL}

    with pytest.raises(ValidationError) as raised:
        _create(tool, LOCAL, selected_tools=('get_issue', 'gone_tool'), model=model, toolkit_id=toolkit_id)

    [error] = raised.value.errors()
    assert error['loc'] == ('settings', 'selected_tools')
    assert "the following tools are no longer available: 'gone_tool'" in error['msg']


def test_the_toolkit_details_a_run_expands_do_not_check_the_servers_tools(tool_models):
    tool, env = tool_models
    env.mcp_schemas = {'jira': _server_schema('renamed_tool')}

    _details(tool, LOCAL, selected_tools=('get_issue',))

    assert env.expanded == [] and env.validated == []


def test_a_create_without_an_id_still_checks_the_servers_tools(tool_models):
    tool, env = tool_models
    env.mcp_schemas = {'jira': _server_schema('renamed_tool')}

    with pytest.raises(ValidationError):
        _create(tool, LOCAL, selected_tools=('get_issue',))


@pytest.mark.parametrize('validate', VALIDATE)
def test_an_offline_server_is_not_checked(tool_models, validate):
    tool, env = tool_models
    env.mcp_schemas = {'other': _server_schema()}

    validate(tool, LOCAL, selected_tools=('anything',))

    assert env.expanded == [] and env.validated == []


def test_the_toolkit_name_of_a_local_mcp_is_its_own_name_not_the_built_ins_field(tool_models):
    tool, env = tool_models
    details = tool.ToolDetails.model_validate({
        'id': 9, 'type': 'jira', 'name': 'My.Jira!', 'settings': {'base_url': 'https://jira.example'},
        'meta': LOCAL, 'author_id': USER_ID, 'created_at': '2026-12-03T00:00:00'})

    assert details.toolkit_name == 'My_Jira'
    assert env.static_name_lookups == []


def test_a_built_in_still_takes_its_toolkit_name_from_its_name_field(tool_models):
    tool, env = tool_models
    details = tool.ToolDetails.model_validate({
        'id': 9, 'type': 'jira', 'name': 'My Jira', 'settings': {'base_url': 'jira_example'},
        'meta': {}, 'author_id': USER_ID, 'created_at': '2026-12-03T00:00:00'})

    assert details.toolkit_name == 'jira_example'
    assert env.static_name_lookups == ['jira']


class TestCreateClaimCheck:
    """A create, an import or an inline agent-version toolkit keeps a local MCP claim only where it can be one."""

    @pytest.mark.parametrize('model', ['ToolCreateModel', 'ToolImportModel'])
    @pytest.mark.parametrize('meta', [LOCAL, LEGACY])
    def test_a_spoofed_claim_on_a_built_in_with_no_server_is_validated_as_the_built_in(self, tool_models, model, meta):
        tool, env = tool_models
        env.toolkit_schemas = {'jira': {}}

        with pytest.raises(ValidationError):
            _create(tool, meta, model=model)

        assert env.expanded == ['jira'] and env.validated == ['jira']

    def test_the_stripped_claim_is_not_saved(self, tool_models):
        tool, env = tool_models
        env.toolkit_schemas = {'jira': {}}
        env.validator_ok = True

        created = _create(tool, LOCAL)

        assert created.meta == {}

    def test_a_built_in_named_server_that_is_registered_keeps_the_claim(self, tool_models):
        tool, env = tool_models
        env.toolkit_schemas = {'jira': {}}
        env.mcp_schemas = {'jira': _server_schema('get_issue')}

        created = _create(tool, LOCAL)

        assert created.meta['local_mcp'] is True
        assert env.expanded == [] and env.validated == []

    def test_a_server_no_built_in_shares_keeps_the_claim_while_offline(self, tool_models):
        tool, env = tool_models
        env.toolkit_schemas = {'jira': {}}

        created = _create(tool, LOCAL, toolkit_type='my_server')

        assert created.meta['local_mcp'] is True
        assert env.expanded == [] and env.validated == []

    def test_an_update_keeps_the_stored_claim_of_an_offline_built_in_named_server(self, tool_models):
        tool, env = tool_models
        env.toolkit_schemas = {'jira': {}}

        updated = _create(tool, LOCAL, model='ToolAPIUpdateModel')

        assert updated.meta['local_mcp'] is True
        assert env.expanded == [] and env.validated == []

    def test_an_update_whose_claim_the_put_stripped_is_validated_as_the_built_in(self, tool_models):
        tool, env = tool_models
        env.toolkit_schemas = {'github': {}}

        with pytest.raises(ValidationError):
            _create(tool, {'categories': ['MCP']}, model='ToolAPIUpdateModel', toolkit_type='github')

        assert env.expanded == ['github'] and env.validated == ['github']


class TestRelinkedToolkit:
    """Save As Version, publish and fork relink a saved toolkit by id: its stored row decides the claim."""

    @pytest.mark.parametrize('registered', [{}, {'github': _server_schema('other_tool')}])
    def test_a_stored_local_row_named_like_a_built_in_keeps_its_marker_whoever_saves(self, tool_models, registered):
        tool, env = tool_models
        env.toolkit_schemas = {'github': {}}
        env.mcp_schemas = registered
        env.stored_meta = {5: LOCAL}

        relinked = _create(tool, LOCAL, toolkit_type='github', toolkit_id=5)

        assert relinked.meta['local_mcp'] is True
        assert env.expanded == [] and env.validated == []

    def test_a_stored_built_in_row_with_a_spoofed_claim_is_validated_as_the_built_in(self, tool_models):
        tool, env = tool_models
        env.toolkit_schemas = {'github': {}}
        env.mcp_schemas = {'github': _server_schema('get_issue')}
        env.stored_meta = {5: {}}

        with pytest.raises(ValidationError):
            _create(tool, LOCAL, toolkit_type='github', toolkit_id=5)

        assert env.expanded == ['github'] and env.validated == ['github']

    def test_an_id_with_no_row_is_decided_as_a_new_toolkit(self, tool_models):
        tool, env = tool_models
        env.toolkit_schemas = {'github': {}}

        with pytest.raises(ValidationError):
            _create(tool, LOCAL, toolkit_type='github', toolkit_id=5)
        kept = _create(tool, LOCAL, toolkit_type='my_server', toolkit_id=5)

        assert env.validated == ['github']
        assert kept.meta['local_mcp'] is True


@pytest.mark.parametrize('model', ['ToolCreateModel', 'ToolImportModel'])
def test_a_new_provider_hub_toolkit_claiming_local_mcp_is_validated_as_the_provider_hub(tool_models, model):
    tool, env = tool_models

    with pytest.raises(ValidationError):
        _create(tool, LOCAL, model=model, toolkit_type='hub', settings={'module': 'hub_loader', 'selected_tools': []})

    assert env.expanded == ['hub'] and env.validated == ['hub']


def test_a_relinked_local_row_is_not_checked_against_the_savers_server(tool_models):
    tool, env = tool_models
    env.mcp_schemas = {'jira': _server_schema('renamed_tool')}
    env.stored_meta = {5: LOCAL}

    relinked = _create(tool, LOCAL, selected_tools=('get_issue',), toolkit_id=5)

    assert relinked.meta['local_mcp'] is True


class TestImportIgnoresAnId:
    """An import (and a create, whose POST drops the id) decides a claim as for a new toolkit, never by a row's id."""

    def test_an_import_with_the_id_of_a_local_row_named_like_a_built_in_is_validated_as_the_built_in(self, tool_models):
        tool, env = tool_models
        env.toolkit_schemas = {'github': {}}
        env.stored_meta = {5: LOCAL}

        with pytest.raises(ValidationError):
            _create(tool, LOCAL, model='ToolImportModel', toolkit_type='github', toolkit_id=5)

        assert env.validated == ['github']

    def test_an_import_with_the_id_of_a_local_row_is_checked_against_the_server(self, tool_models):
        tool, env = tool_models
        env.mcp_schemas = {'jira': _server_schema('renamed_tool')}
        env.stored_meta = {5: LOCAL}

        with pytest.raises(ValidationError):
            _create(tool, LOCAL, model='ToolImportModel', selected_tools=('get_issue',), toolkit_id=5)


@pytest.mark.parametrize('registered, kept', [({}, False), ({'hub': _server_schema('get_issue')}, True)])
def test_a_new_claim_on_a_provider_hub_type_holds_only_with_its_server(tool_models, registered, kept):
    tool, env = tool_models
    env.provider_hub = {'hub': {}}
    env.mcp_schemas = registered
    env.validator_ok = True

    created = _create(tool, LOCAL, toolkit_type='hub')

    assert bool(created.meta.get('local_mcp')) is kept
    assert env.validated == ([] if kept else ['hub'])


def test_a_version_create_with_an_id_that_has_no_row_is_checked_against_the_server(tool_models):
    tool, env = tool_models
    env.mcp_schemas = {'jira': _server_schema('renamed_tool')}

    with pytest.raises(ValidationError) as raised:
        _create(tool, LOCAL, selected_tools=('get_issue',), toolkit_id=7)

    assert "no longer available: 'get_issue'" in raised.value.errors()[0]['msg']


def test_a_local_server_named_like_a_platform_kind_gets_its_toolkit_name(tool_models):
    tool, env = tool_models
    details = tool.ToolDetails.model_validate({
        'id': 9, 'type': 'prompt', 'name': 'Prompt Tools', 'settings': {}, 'meta': LOCAL, 'author_id': USER_ID,
        'created_at': '2026-12-03T00:00:00'})

    assert details.toolkit_name == 'PromptTools'
    assert env.static_name_lookups == []


@pytest.mark.parametrize('toolkit_type', ['prompt', 'application'])
def test_a_platform_kind_row_still_gets_no_toolkit_name(tool_models, toolkit_type):
    tool, env = tool_models
    details = tool.ToolDetails.model_validate({
        'id': 9, 'type': toolkit_type, 'name': 'Prompt Tools', 'settings': {}, 'meta': {}, 'author_id': USER_ID,
        'created_at': '2026-12-03T00:00:00'})

    assert details.toolkit_name is None
    assert env.static_name_lookups == []
