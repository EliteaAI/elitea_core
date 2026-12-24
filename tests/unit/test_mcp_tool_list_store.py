"""The tools listed after a saved sign-in are stored only on a toolkit that still has the requested connection and that
the caller could save themselves; nothing but the list changes."""
import importlib.util
import pathlib
import sys
import types
from contextlib import contextmanager
from unittest import mock

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'plugin_mcp_tool_list_store'
URL = 'https://mcp.example.test/mcp'
TEAM_LOGIN = {'elitea_title': 'bot', 'private': False}
PRIVATE_LOGIN = {'elitea_title': 'mine', 'private': True}
DISCOVERED = [{'name': 'ping', 'description': 'Pings', 'inputSchema': {'type': 'object'}}]
STORED = [{'label': 'ping', 'value': 'ping', 'args_schema': {'type': 'object'}, 'description': 'Pings'}]


def _module(name, **attrs):
    module = types.ModuleType(name)
    module.__dict__.update(attrs)
    sys.modules[name] = module
    return module


def _load(name):
    spec = importlib.util.spec_from_file_location(f'{PKG}.utils.{name}', PLUGIN_ROOT / f'utils/{name}.py')
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class Env:
    def __init__(self):
        self.status = 200
        self.folder_error = None
        self.shared_error = None
        self.personal = False
        self.commits = 0
        self.row = types.SimpleNamespace(type='mcp', meta={}, settings={
            'url': URL, 'headers': None, 'mcp_login_configuration': dict(TEAM_LOGIN),
            'selected_tools': ['old'], 'available_mcp_tools': []})

    @contextmanager
    def session(self, _project_id):
        query = mock.MagicMock()
        query.filter.return_value.with_for_update.return_value.first.return_value = self.row
        yield types.SimpleNamespace(query=lambda *_: query, commit=self.commit)

    def commit(self):
        self.commits += 1

    def store(self, tools=None, **requested):
        settings = {'url': URL, 'mcp_login_configuration': dict(TEAM_LOGIN), **requested}
        return self.module.store_discovered_tools(2, 3, 9, settings, DISCOVERED if tools is None else tools)


@pytest.fixture
def env(isolated_sys_modules):
    env = Env()
    for name in (PKG, f'{PKG}.utils', f'{PKG}.models', 'pylon', 'pylon.core'):
        _module(name).__path__ = []
    _module('pylon.core.tools', log=mock.MagicMock())
    _module('tools', db=types.SimpleNamespace(with_project_schema_session=env.session))
    _module(f'{PKG}.models.elitea_tools', EliteATool=mock.MagicMock())
    _module(f'{PKG}.utils.folder_access', TOOLKIT_ENTITY_TYPES=(), entity_access_error=lambda *a, **k: env.folder_error)
    _module(f'{PKG}.utils.permissions', ProjectPermissionChecker=lambda _project_id: types.SimpleNamespace(
        check_permissions=lambda _permissions: ({}, env.status)))
    _module(f'{PKG}.utils.project_settings_access', is_own_personal_project=lambda *_: env.personal)
    _module(f'{PKG}.utils.web_search', shared_toolkit_error=lambda *a, **k: env.shared_error)
    env.tokens = _load('stored_oauth_tokens')
    _load('mcp_tool_list')
    env.module = _load('mcp_tool_list_store')
    return env


def test_only_the_list_changes(env):
    before = dict(env.row.settings)

    assert env.store() is True

    assert env.row.settings == {**before, 'available_mcp_tools': STORED}
    assert env.commits == 1


@pytest.mark.parametrize('requested', [
    {'url': 'https://other.example.test/mcp'},
    {'headers': {'X-Tenant': 'other'}},
    {'mcp_login_configuration': {'elitea_title': 'another', 'private': False}},
])
def test_a_toolkit_with_another_connection_is_left_alone(env, requested):
    assert env.store(**requested) is False
    assert env.commits == 0


@pytest.mark.parametrize('refusal', [
    {'status': 403}, {'folder_error': ('read only', 403)}, {'shared_error': 'shared'}, {'row': None},
])
def test_a_toolkit_the_caller_could_not_save_is_left_alone(env, refusal):
    vars(env).update(refusal)

    assert env.store() is False
    assert env.commits == 0


@pytest.mark.parametrize('personal, stored', [(False, False), (True, True)])
def test_a_private_login_is_stored_only_in_the_callers_own_project(env, personal, stored):
    env.personal = personal
    env.row.settings['mcp_login_configuration'] = dict(PRIVATE_LOGIN)

    assert env.store(mcp_login_configuration=dict(PRIVATE_LOGIN)) is stored


def test_an_empty_listing_does_not_erase_the_stored_tools(env):
    assert env.store(tools=[]) is False


def test_a_storage_failure_is_reported_as_not_stored(env):
    env.commit = mock.Mock(side_effect=RuntimeError('database'))

    assert env.store() is False


@pytest.mark.parametrize('type_, server_url, stored', [
    ('mcp_Epam LevelUP', URL, True),
    ('mcp_Epam LevelUP', 'https://moved.example.test/mcp', False),
    ('mcp_other', URL, False),
], ids=['same server', 'URL changed in the admin config', 'another type'])
def test_a_preconfigured_toolkit_is_matched_by_the_url_of_the_admin_config(env, monkeypatch, type_, server_url, stored):
    monkeypatch.setattr(env.tokens, '_catalogue_servers', lambda: {'epam_levelup': {'url': server_url}})
    env.row.type = type_
    del env.row.settings['url']

    assert env.store(toolkit_type='mcp_Epam LevelUP') is stored
