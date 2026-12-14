"""#7779: toolkit settings never keep a raw secret; the save path and the migration share one decision.

Contract under test (new pure module `utils/toolkit_secrets.py`):
    secret_fields_for(type_, schema) -> list[str]
    migrate_settings(type_, settings, fields, store, dry_run=False) -> {'settings', 'migrated', 'review'}
and the save-time wrappers `wrap_provider_hub_secret_fields` (utils/application_tools.py) and
`_create_minimal_toolkit` (rpc/import_wizzard.py), cut out of their real sources.

Run via:
    python tests/run_tests.py unit/test_7779_toolkit_secrets.py -v
"""
import ast
import copy
import importlib.util
import pathlib
import re
import sys
import types
import uuid

import pytest
from fixtures.cut_source import load_cut

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
RAW = 'raw-secret-7779'
REF = re.compile(r'^{{secret\.[A-Za-z0-9_]+}}$')


def _load_core():
    path = PLUGIN_ROOT / 'utils/toolkit_secrets.py'
    assert path.exists(), 'utils/toolkit_secrets.py is the shared decision point and does not exist yet'
    spec = importlib.util.spec_from_file_location('toolkit_secrets_7779', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def core():
    return _load_core()


class Store:
    """`store(value) -> reference`, recording what it was asked to vault."""

    def __init__(self):
        self.values = {}

    def __call__(self, value):
        ref = '{{secret.%s}}' % uuid.uuid4().hex
        self.values[ref] = value
        return ref


def _mcp_schema():
    return {'properties': {'selected_tools': {}}}   # the dynamic MCP schema declares no secret field


# ---- secret_fields_for ---------------------------------------------------------------------------------------

def test_7779_mcp_types_cover_client_secret_and_api_key_although_the_schema_declares_neither(core):
    assert {'client_secret', 'api_key'} <= set(core.secret_fields_for('mcp_context7', _mcp_schema()))
    assert {'client_secret', 'api_key'} <= set(core.secret_fields_for('mcp', _mcp_schema()))


def test_7779_other_types_use_only_the_fields_the_schema_marks_secret(core):
    schema = {'properties': {'api_key': {'secret': True}, 'url': {'type': 'string'}, 'token': {'secret': False}}}
    assert core.secret_fields_for('jira', schema) == ['api_key']
    assert core.secret_fields_for('jira', None) == []


# ---- migrate_settings: AC-1 / AC-3 core, AC-2, AC-5, AC-6 -----------------------------------------------------

def test_7779_a_raw_secret_field_is_replaced_by_the_reference_the_store_returned(core):
    store, settings = Store(), {'api_key': RAW, 'server_name': 'ctx7', 'selected_tools': ['a']}
    result = core.migrate_settings('mcp_context7', settings, ['api_key'], store)
    assert REF.match(result['settings']['api_key'])
    assert store.values[result['settings']['api_key']] == RAW
    assert result['settings']['server_name'] == 'ctx7' and result['settings']['selected_tools'] == ['a']
    assert result['migrated'] == ['api_key']
    assert settings['api_key'] == RAW, 'the input is not mutated'


def test_7779_an_existing_reference_and_empty_values_are_left_alone_and_nothing_is_vaulted(core):
    store = Store()
    settings = {'api_key': '{{secret.abc123}}', 'client_secret': '', 'x': None}
    result = core.migrate_settings('mcp', settings, ['api_key', 'client_secret'], store)
    assert result['settings'] == settings and result['migrated'] == [] and store.values == {}


def test_7779_a_second_pass_over_migrated_settings_changes_nothing(core):
    store = Store()
    first = core.migrate_settings('mcp', {'client_secret': RAW}, ['client_secret'], store)
    second = core.migrate_settings('mcp', first['settings'], ['client_secret'], store)
    assert second['migrated'] == [] and second['settings'] == first['settings'] and len(store.values) == 1


def test_7779_dry_run_reports_the_field_but_vaults_and_changes_nothing(core):
    store, settings = Store(), {'client_secret': RAW, 'url': 'https://x'}
    result = core.migrate_settings('mcp', settings, ['client_secret'], store, dry_run=True)
    assert result['migrated'] == ['client_secret']
    assert result['settings'] == settings and store.values == {}


def test_7779_the_report_part_of_the_result_never_contains_a_value(core):
    settings = {'client_secret': RAW, 'headers': {'Authorization': RAW + '-h'},
                'dsn': 'postgresql://user:' + RAW + '@db:5432/x'}
    result = core.migrate_settings('mcp', settings, ['client_secret'], Store(), dry_run=True)
    report = repr({k: v for k, v in result.items() if k != 'settings'})
    assert RAW not in report


def test_7779_values_that_cannot_be_classified_are_listed_for_review_and_left_unmodified(core):
    settings = {'client_secret': RAW, 'headers': {'Authorization': 'Bearer abc'},
                'dsn': 'postgresql://user:pw@db:5432/x', 'selected_tools': ['a'], 'url': 'https://example.com/mcp'}
    result = core.migrate_settings('mcp', settings, ['client_secret'], Store())
    assert set(result['review']) == {'headers.Authorization', 'dsn'}
    assert result['settings']['headers'] == {'Authorization': 'Bearer abc'}
    assert result['settings']['dsn'] == 'postgresql://user:pw@db:5432/x'


def test_7779_a_non_string_value_in_a_secret_field_is_review_not_a_crash(core):
    settings = {'client_secret': {'nested': RAW}}
    result = core.migrate_settings('mcp', settings, ['client_secret'], Store())
    assert result['review'] == ['client_secret'] and result['settings'] == settings and result['migrated'] == []


def test_7779_a_failing_store_propagates_and_the_input_stays_raw(core):
    def failing(_value):
        raise RuntimeError('vault down')

    settings = {'client_secret': RAW}
    with pytest.raises(RuntimeError):
        core.migrate_settings('mcp', settings, ['client_secret'], failing)
    assert settings['client_secret'] == RAW


# ---- save path: wrap_provider_hub_secret_fields (AC-1) --------------------------------------------------------

class FakeVault:
    stores = {}
    fail = False

    def __init__(self, project=None, project_id=None):
        self.project_id = project if project is not None else project_id

    def get_hidden_secrets(self):
        return dict(FakeVault.stores.setdefault(self.project_id, {}))

    def set_hidden_secrets(self, secrets):
        if FakeVault.fail:
            raise RuntimeError('vault down')
        FakeVault.stores[self.project_id] = dict(secrets)


class FakeSecretString:
    _secret_pattern = REF

    def __init__(self, value):
        self._value = value
        self.vault_client = None

    def store_secret(self):
        name = uuid.uuid4().hex
        secrets = self.vault_client.get_hidden_secrets()
        secrets[name] = self._value
        self.vault_client.set_hidden_secrets(secrets)
        return '{{secret.%s}}' % name


@pytest.fixture
def fake_tools(monkeypatch):
    FakeVault.stores, FakeVault.fail = {}, False
    tools = types.ModuleType('tools')
    tools.SecretString, tools.VaultClient = FakeSecretString, FakeVault
    monkeypatch.setitem(sys.modules, 'tools', tools)
    return tools


def _cut(relative, name, namespace):
    source = (PLUGIN_ROOT / relative).read_text()
    nodes = [n for n in ast.parse(source).body if getattr(n, 'name', None) == name]
    assert nodes, f'{name} not found in {relative}'
    class DropRelativeImports(ast.NodeTransformer):   # no package in the cut: the namespace supplies those names
        def visit_ImportFrom(self, node):
            return ast.Pass() if node.level else node

    nodes = [DropRelativeImports().visit(node) for node in nodes]
    return load_cut(nodes, namespace, relative)[name]


def _wrap_function(core, schema):
    namespace = {
        'find_toolkit_schema_by_type_everywhere': lambda type_, project_id, user_id: (schema, False),
        'secret_fields_for': core.secret_fields_for,
        'migrate_settings': core.migrate_settings,
        'SecretString': FakeSecretString,
        'log': types.SimpleNamespace(warning=lambda *a, **k: None),
    }
    return _cut('utils/application_tools.py', 'wrap_provider_hub_secret_fields', namespace)


def test_7779_saving_an_mcp_context7_toolkit_with_a_raw_api_key_stores_a_reference(core, fake_tools):
    wrap = _wrap_function(core, _mcp_schema())
    settings = {'api_key': RAW, 'server_name': 'ctx7', 'selected_tools': []}
    wrap('mcp_context7', settings, 4)
    assert REF.match(settings['api_key'])
    assert RAW in FakeVault.stores[4].values() and settings['server_name'] == 'ctx7'


def test_7779_saving_a_raw_client_secret_on_an_mcp_toolkit_still_stores_a_reference(core, fake_tools):
    wrap = _wrap_function(core, _mcp_schema())
    settings = {'client_secret': RAW, 'url': 'https://x'}
    wrap('mcp', settings, 4)
    assert REF.match(settings['client_secret']) and settings['url'] == 'https://x'


def test_7779_a_schema_secret_field_of_a_regular_toolkit_is_wrapped_and_a_plain_field_is_not(core, fake_tools):
    wrap = _wrap_function(core, {'properties': {'token': {'secret': True}, 'url': {}}})
    settings = {'token': RAW, 'url': 'https://x'}
    wrap('jira', settings, 4)
    assert REF.match(settings['token']) and settings['url'] == 'https://x'


def test_7779_a_vault_failure_fails_the_save_instead_of_keeping_the_raw_value(core, fake_tools):
    wrap = _wrap_function(core, _mcp_schema())
    FakeVault.fail = True
    with pytest.raises(RuntimeError):
        wrap('mcp_context7', {'api_key': RAW}, 4)


# ---- import fallback: _create_minimal_toolkit (AC-1) ----------------------------------------------------------

def test_7779_the_import_fallback_toolkit_is_saved_with_its_secrets_wrapped(fake_tools):
    inserted, wrapped = [], []

    class FakeTool:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)
            self.id = 77

    class FakeSession:
        def add(self, row):
            inserted.append(copy.deepcopy(row.settings))

        def commit(self):
            pass

    class FakeSessionContext:
        def __enter__(self):
            return FakeSession()

        def __exit__(self, *exc):
            return False

    def fake_wrap(type_, settings, project_id, blank_on_error=False):
        wrapped.append((type_, project_id, blank_on_error))
        for key, value in list(settings.items()):
            if key == 'api_key':
                settings[key] = '{{secret.fake}}'

    namespace = {
        'db': types.SimpleNamespace(get_session=lambda project_id: FakeSessionContext()),
        'EliteATool': FakeTool,
        'wrap_provider_hub_secret_fields': fake_wrap,
        'with_local_mcp': lambda meta, flag: meta,
        'is_local_mcp': lambda meta: False,
        'local_mcp_claim_holds': lambda *args: False,
        'log': types.SimpleNamespace(info=lambda *a, **k: None),
    }
    create = _cut('rpc/import_wizzard.py', '_create_minimal_toolkit', namespace)
    result = create(project_id=4, author_id=1, toolkit_type='mcp_context7', toolkit_name='t',
                    settings={'api_key': RAW}, selected_tools=[])
    assert result == {'id': 77}
    assert wrapped == [('mcp_context7', 4, True)]
    assert inserted and inserted[0]['api_key'] == '{{secret.fake}}'


# ---- review round (2026-12-14) ---------------------------------------------------------------------------------

def test_7779_review_paths_look_inside_lists(core):
    settings = {'headers': [{'Authorization': 'Bearer abc'}], 'url': 'https://example.com'}
    result = core.migrate_settings('mcp', settings, [], Store())
    assert result['review'] == ['headers.0.Authorization']


def test_7779_import_fallback_blanks_the_secret_fields_when_the_vault_is_down_and_keeps_the_toolkit(core, fake_tools):
    wrap = _wrap_function(core, _mcp_schema())
    FakeVault.fail = True
    settings = {'api_key': RAW, 'client_secret': RAW, 'server_name': 'ctx7'}
    wrap('mcp_context7', settings, 4, blank_on_error=True)
    assert settings == {'api_key': '', 'client_secret': '', 'server_name': 'ctx7'}


def test_7779_import_fallback_does_not_touch_the_callers_settings_dict(fake_tools):
    seen = {}

    class FakeTool:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)
            self.id = 1

    class Ctx:
        def __enter__(self):
            return types.SimpleNamespace(add=lambda row: None, commit=lambda: None)

        def __exit__(self, *exc):
            return False

    def fake_wrap(type_, settings, project_id, blank_on_error=False):
        settings['api_key'] = '{{secret.fake}}'
        seen['inner'] = dict(settings)

    namespace = {
        'db': types.SimpleNamespace(get_session=lambda project_id: Ctx()), 'EliteATool': FakeTool,
        'wrap_provider_hub_secret_fields': fake_wrap, 'with_local_mcp': lambda meta, flag: meta,
        'is_local_mcp': lambda meta: False, 'local_mcp_claim_holds': lambda *args: False,
        'log': types.SimpleNamespace(info=lambda *a, **k: None),
    }
    create = _cut('rpc/import_wizzard.py', '_create_minimal_toolkit', namespace)
    original = {'api_key': RAW}
    create(project_id=4, author_id=1, toolkit_type='mcp_context7', toolkit_name='t', settings=original,
           selected_tools=['a'])
    assert seen['inner']['api_key'] == '{{secret.fake}}'
    assert original == {'api_key': RAW}, 'the caller keeps its own dict'


# ---- read side: what is stored vaulted is read un-vaulted by the same rule --------------------------------------

def _expand_function(core, schema, vault):
    namespace = {
        'find_toolkit_schema_by_type_everywhere': lambda type_, project_id, user_id: (schema, False),
        'secret_fields_for': core.secret_fields_for,
        'deepcopy': copy.deepcopy,
        'ValidatorNotSupportedError': ValueError, 'ConfigurationExpandError': RuntimeError,
        'log': types.SimpleNamespace(warning=lambda *a, **k: None),
        'json': __import__('json'), 'context': None, 'RPC_CALL_TIMEOUT': 1,
        '_expand_toolkit_settings': None,
    }
    sys.modules['tools'].VaultClient = lambda project_id: vault
    return _cut('utils/application_tools.py', 'expand_toolkit_settings', namespace)


class ReadVault:
    def get_all_secrets(self):
        return {}

    def unsecret(self, value, secrets=None):
        return RAW if value == '{{secret.abc}}' else value


def test_7779_an_mcp_api_key_and_client_secret_stored_as_references_are_read_back_as_values(core, fake_tools):
    expand = _expand_function(core, _mcp_schema(), ReadVault())
    settings = {'api_key': '{{secret.abc}}', 'client_secret': '{{secret.abc}}', 'server_name': 'ctx7'}
    result = expand('mcp_context7', settings, 4, 1)
    assert result['api_key'] == RAW and result['client_secret'] == RAW and result['server_name'] == 'ctx7'
    assert settings['api_key'] == '{{secret.abc}}', 'the stored settings are not mutated'
