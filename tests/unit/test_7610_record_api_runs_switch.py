"""#7610 - the record_api_runs switch is set on Admin -> Features -> Run History, and the UI reads it from its config."""
import importlib.util
import json
import pathlib
import sys
import types

import pytest
import yaml

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]


@pytest.fixture(scope='module')
def properties():
    return json.loads((PLUGIN_ROOT / 'admin_schema.json').read_text())['properties']


def test_the_run_history_section_holds_the_switch_and_the_retention(properties):
    assert [key for key, field in properties.items() if field.get('section') == 'run_history'] == [
        'record_api_runs', 'record_api_runs_retention_days']


def test_the_switch_writes_the_key_predict_reads_and_defaults_off(properties):
    field = properties['record_api_runs']

    assert field['path'] == 'record_api_runs'  # the key do_predict reads from the descriptor config
    assert (field['type'], field['default'], field['strict_type']) == ('boolean', False, True)
    # do_predict reads the live descriptor config on every call, so a save needs no restart
    assert field['requires_restart'] is False


def test_the_switch_default_matches_the_plugin_config(properties):
    config = yaml.safe_load((PLUGIN_ROOT / 'config.yml').read_text())

    assert config['record_api_runs'] is False
    assert properties['record_api_runs']['default'] is False


@pytest.fixture
def ui_config_method(monkeypatch):
    """get_elitea_ui_config, loaded with no-op pylon decorators; called with a fake module as self."""
    web = types.SimpleNamespace(method=lambda *_a, **_k: (lambda func: func))
    tools = types.ModuleType('pylon.core.tools')
    tools.log = types.SimpleNamespace(warning=lambda *_a, **_k: None)
    tools.web = web
    flask = types.ModuleType('flask')
    flask.url_for = lambda *_a, **_k: '/'  # the default server URL and base URI
    monkeypatch.setitem(sys.modules, 'flask', flask)
    monkeypatch.setitem(sys.modules, 'pylon', types.ModuleType('pylon'))
    monkeypatch.setitem(sys.modules, 'pylon.core', types.ModuleType('pylon.core'))
    monkeypatch.setitem(sys.modules, 'pylon.core.tools', tools)
    # The LiteLLM lookup imports tools.context; without it the method falls back to its default
    monkeypatch.setitem(sys.modules, 'tools', types.ModuleType('tools'))
    # The method imports ..utils.api_run_retention; give it a package with that one pure module
    for name in ('ui_config_7610', 'ui_config_7610.methods', 'ui_config_7610.utils', 'ui_config_7610.models'):
        package = types.ModuleType(name)
        package.__path__ = []
        monkeypatch.setitem(sys.modules, name, package)
    for dotted in ('models.conversation', 'models.message_group', 'utils.running_conversations'):
        monkeypatch.setitem(sys.modules, f'ui_config_7610.{dotted}', types.SimpleNamespace(
            Conversation=None, ConversationMessageGroup=None, is_live_run=None))
    retention_spec = importlib.util.spec_from_file_location(
        'ui_config_7610.utils.api_run_retention', PLUGIN_ROOT / 'utils' / 'api_run_retention.py')
    retention = importlib.util.module_from_spec(retention_spec)
    monkeypatch.setitem(sys.modules, retention_spec.name, retention)
    retention_spec.loader.exec_module(retention)
    spec = importlib.util.spec_from_file_location('ui_config_7610.methods.config', PLUGIN_ROOT / 'methods' / 'config.py')
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module.Method.get_elitea_ui_config


@pytest.mark.parametrize('config, expected', [
    ({}, False),
    ({'record_api_runs': False}, False),
    ({'record_api_runs': True}, True),
])
def test_the_ui_config_carries_the_switch(ui_config_method, config, expected):
    fake = types.SimpleNamespace(descriptor=types.SimpleNamespace(config=config), default_release='latest')

    assert ui_config_method(fake)['record_api_runs'] is expected


@pytest.mark.parametrize('config, expected', [
    ({}, 0),
    ({'record_api_runs_retention_days': 30}, 30),
    ({'record_api_runs_retention_days': 7}, 7),
    ({'record_api_runs_retention_days': 0}, 0),
    ({'record_api_runs_retention_days': -3}, 0),
    ({'record_api_runs_retention_days': 'soon'}, 0),
    ({'record_api_runs_retention_days': 99999}, 3650),
])
def test_the_ui_config_carries_the_retention(ui_config_method, config, expected):
    fake = types.SimpleNamespace(descriptor=types.SimpleNamespace(config=config), default_release='latest')

    assert ui_config_method(fake)['record_api_runs_retention_days'] == expected


def test_the_retention_field_matches_the_plugin_config(properties):
    field = properties['record_api_runs_retention_days']
    config = yaml.safe_load((PLUGIN_ROOT / 'config.yml').read_text())

    assert field['path'] == 'record_api_runs_retention_days'
    # Off until an admin opts in: turning it on deletes runs people already have
    assert (field['type'], field['default'], field['minimum'], field['maximum']) == ('integer', 0, 0, 3650)
    assert field['value_schema'] == {'type': 'integer', 'minimum': 0, 'maximum': 3650}
    assert config['record_api_runs_retention_days'] == field['default']
    assert field['requires_restart'] is False  # the sweep reads it on every run


def test_the_nightly_sweep_is_a_platform_schedule():
    import ast
    tree = ast.parse((PLUGIN_ROOT / 'module.py').read_text())
    rows = [
        {k.value: v.value for k, v in zip(node.keys, node.values)
         if isinstance(k, ast.Constant) and isinstance(v, ast.Constant)}
        for node in ast.walk(tree) if isinstance(node, ast.Dict)
    ]
    row = next(r for r in rows if r.get('name') == 'api_run_retention')

    assert (row['rpc_func'], row['cron'], row['active']) == ('elitea_core_sweep_api_runs', '23 3 * * *', True)
    rpc = (PLUGIN_ROOT / 'rpc' / 'api_run_retention.py').read_text()
    assert '@web.rpc("elitea_core_sweep_api_runs"' in rpc
