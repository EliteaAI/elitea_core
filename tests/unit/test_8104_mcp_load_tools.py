"""#8104: loading the tools of a saved MCP toolkit takes everything from the toolkit and shows no secret."""
import importlib.util
import pathlib
import sys
import types
from unittest import mock

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'load8104'
URL = 'https://mcp.example.test/mcp'
LOGIN = {'elitea_title': 'bot', 'private': False}


class Denied(Exception):
    def __init__(self, reason_code, message):
        super().__init__(message)
        self.reason_code, self.message = reason_code, message


class Saturated(Exception):
    def __init__(self, **kwargs):
        super().__init__('busy')


class Stub(types.ModuleType):
    __path__ = []

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        value = mock.MagicMock(name=name)
        setattr(self, name, value)
        return value


@pytest.fixture
def env(monkeypatch):
    names = ['pylon', 'pylon.core', 'pylon.core.tools', 'tools', PKG, f'{PKG}.utils', f'{PKG}.models',
             f'{PKG}.models.pd', f'{PKG}.models.pd.admission', f'{PKG}.models.pd.task_envelope', f'{PKG}.models.elitea_tools']
    names += [f'{PKG}.utils.{name}' for name in (
        'internal_obo', 'admission', 'application_tools', 'credential_slots', 'exceptions', 'mcp_config', 'mcp_sign_in',
        'mcp_tool_list_store', 'predict_utils', 'run_id', 'stored_oauth_tokens', 'web_search')]
    stubs = {name: Stub(name) for name in names}
    for name, stub in stubs.items():
        monkeypatch.setitem(sys.modules, name, stub)
    utils = lambda name: stubs[f'{PKG}.utils.{name}']   # noqa: E731
    utils('exceptions').AdmissionDenied = Denied
    utils('exceptions').PoolSaturationError = Saturated
    utils('stored_oauth_tokens').MCP_LOGIN_KEY = 'mcp_login_configuration'
    utils('predict_utils').STORED_LOGIN_USER_MARK = 'login_user'
    utils('admission').TOOLKIT_TASK = 'indexer_test_toolkit_tool'
    utils('internal_obo').has_internal_mcp.return_value = False
    utils('internal_obo').inspect_internal_mcp.return_value = []
    utils('web_search').shared_toolkit_error.return_value = None
    utils('credential_slots').has_free_form_secret.return_value = False
    utils('mcp_config').get_mcp_internal_hosts.return_value = ['mcp.corp']
    utils('mcp_tool_list_store').store_discovered_tools.return_value = True
    utils('mcp_sign_in').find_sign_in_needed.return_value = None
    utils('mcp_sign_in').public_origin.return_value = 'https://elitea.test'
    utils('admission').admit_dispatch.return_value = None
    # a relative import takes the submodule from the package's attribute
    stubs[f'{PKG}.utils'].internal_obo = utils('internal_obo')

    row = types.SimpleNamespace(type='mcp', name='My server', settings={'url': URL, 'headers': {'X-Key': '{{secret.k}}'}}, meta={})
    session = stubs['tools'].db.with_project_schema_session.return_value.__enter__.return_value
    session.query.return_value.filter.return_value.first.side_effect = lambda: result.row

    spec = importlib.util.spec_from_file_location(f'{PKG}.utils.mcp_load_tools', ROOT / 'utils' / 'mcp_load_tools.py')
    code = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(code)
    module = mock.MagicMock()
    module.task_node.start_task.return_value = 'task'
    module.task_node.join_task.return_value = {
        'success': True, 'tools': [{'name': 'echo', 'description': 'Echo', 'inputSchema': {'type': 'object'}}]}
    result = types.SimpleNamespace(code=code, module=module, row=row, utils=utils, tools=stubs['tools'])
    result.load = lambda: code.load_toolkit_tools(module, 2, 3, 7)
    result.sent = lambda: module.task_node.start_task.call_args.kwargs['kwargs']
    return result


def test_the_saved_connection_is_used_and_the_tools_are_stored(env):
    assert env.load() == ({'tools': [{'name': 'echo', 'description': 'Echo'}], 'tools_stored': True}, 200)
    sent = env.sent()
    assert (sent['url'], sent['headers'], sent['ssl_verify']) == (URL, {'X-Key': '{{secret.k}}'}, True)
    assert sent['internal_hosts'] == ['mcp.corp']
    assert env.module.task_node.start_task.call_args.args == ('indexer_mcp_load_toolkit_tools',)
    env.tools.VaultClient.return_value.unsecret.assert_called_once_with(sent['headers'])
    stored = env.utils('mcp_tool_list_store').store_discovered_tools.call_args
    assert stored.args == (2, 3, 7) and stored.kwargs['requested_settings'] == env.row.settings


def test_no_secret_is_in_the_task_meta(env):
    def unsecret(headers):
        headers['X-Key'] = 'real-key'
    env.tools.VaultClient.return_value.unsecret.side_effect = unsecret
    env.row.settings['url'] = URL + '?token=abc'
    answer, _ = env.load()
    meta = str(env.module.task_node.start_task.call_args.kwargs['meta'])
    assert 'real-key' not in meta + str(answer) and 'token=abc' not in meta + str(answer)
    assert env.row.settings['headers'] == {'X-Key': '{{secret.k}}'}


@pytest.mark.parametrize('change, status', [
    (lambda env: setattr(env, 'row', None), 404),
    (lambda env: setattr(env.row, 'type', 'jira'), 400),
    (lambda env: env.row.settings.pop('url'), 400),
    (lambda env: env.row.settings.update(headers='not json'), 400),
    (lambda env: setattr(env.utils('internal_obo').has_internal_mcp, 'return_value', True), 400),
    (lambda env: setattr(env.utils('internal_obo').inspect_internal_mcp, 'return_value', ['OWN_AUTH']), 400),
    (lambda env: setattr(env.utils('web_search').shared_toolkit_error, 'return_value', 'admins only'), 403),
    (lambda env: setattr(env.utils('admission').admit_dispatch, 'side_effect', Denied('DENIED_GRANT', 'no grant')), 403),
])
def test_a_refusal_contacts_no_server(env, change, status):
    change(env)
    assert env.load()[1] == status
    env.module.task_node.start_task.assert_not_called()


def test_the_login_is_decided_as_a_test_run_and_only_its_token_is_sent(env):
    env.row.settings['mcp_login_configuration'] = LOGIN

    def admit(module, task, call, admission, effective):
        assert task == 'indexer_test_toolkit_tool' and call['kwargs']['login_user'] == 3
        call['kwargs']['mcp_tokens'] = {URL: {'access_token': 'saved'}}
        return 'ctx'
    env.utils('admission').admit_dispatch.side_effect = admit
    env.load()
    assert env.sent()['mcp_tokens'] == {URL: {'access_token': 'saved'}}
    assert 'mcp_login_configuration' not in env.sent()
    assert env.utils('admission').track_context.call_args.args == (env.module, 'task', 2, 'ctx')


def test_an_admitted_context_is_closed_when_no_worker_takes_the_task(env):
    env.utils('admission').admit_dispatch.return_value = 'ctx'
    env.module.task_node.start_task.return_value = None
    with pytest.raises(Saturated):
        env.load()
    assert env.utils('admission').track_context.call_args.args == (env.module, None, 2, 'ctx')


def test_a_login_the_caller_cannot_read_stops_the_call(env):
    env.row.settings['mcp_login_configuration'] = LOGIN
    env.utils('application_tools').expand_toolkit_settings.side_effect = LookupError('secret detail')
    answer, status = env.load()
    assert status == 400 and 'secret detail' not in str(answer)
    env.module.task_node.start_task.assert_not_called()


def test_a_sign_in_links_to_the_saved_login_or_to_the_toolkit(env):
    env.module.task_node.join_task.return_value = {
        'success': False, 'requires_authorization': True, 'response_metadata': {'client_secret': 'hidden'}}
    answer, status = env.load()
    assert status == 409 and answer['sign_in_url'] == 'https://elitea.test/app/2/mcps/all/7'
    assert 'hidden' not in str(answer)
    needed = mock.Mock(url='https://elitea.test/app/2/credentials/all/9?connect=1')
    needed.text.return_value = 'sign in'
    env.utils('mcp_sign_in').find_sign_in_needed.return_value = needed
    assert env.load()[0] == {'error': 'sign in', 'requires_authorization': True, 'sign_in_url': needed.url}
    [asked] = env.utils('mcp_sign_in').find_sign_in_needed.call_args.args[2]()
    assert asked['toolkit_name'] == 'My server'


def test_a_list_that_was_not_stored_is_said(env):
    env.utils('mcp_tool_list_store').store_discovered_tools.return_value = False
    answer, status = env.load()
    assert status == 200 and answer['tools_stored'] is False and 'not saved' in answer['note']


def test_a_server_that_does_not_answer_is_stopped(env):
    env.module.task_node.join_task.return_value = ...
    assert env.load()[1] == 408
    env.module.task_node.stop_task.assert_called_once_with('task')


class TestPrebuilt:
    @pytest.fixture(autouse=True)
    def prebuilt(self, env):
        config = {'url': 'http://mcp-gateway:8080/mcp', 'headers': {'X-Shared': 'admin-key'}}
        env.code.mcp_server_url = mock.Mock(return_value=config['url'])
        env.module.resolve_mcp_prebuilt_settings.side_effect = lambda raw: {**config, **{k: v for k, v in raw.items() if v}}
        env.row.type, env.row.settings = 'mcp_gateway', {}

    def test_the_administrators_server_is_allowed_although_it_is_internal(self, env):
        env.load()
        assert env.sent()['url'] == 'http://mcp-gateway:8080/mcp'
        assert env.sent()['headers'] == {'X-Shared': 'admin-key'}
        assert env.sent()['internal_hosts'] == ['mcp.corp', 'mcp-gateway']

    def test_a_url_on_the_toolkit_is_not_used(self, env):
        env.row.settings = {'url': 'https://evil.test/mcp', 'server_name': 'Gateway'}
        env.load()
        assert env.sent()['url'] == 'http://mcp-gateway:8080/mcp'
        env.code.mcp_server_url.assert_called_once_with({'type': 'mcp_gateway', 'settings': env.row.settings})

    def test_the_server_name_goes_with_the_login_it_is_matched_by(self, env):
        env.row.settings = {'server_name': 'Gateway', 'mcp_login_configuration': LOGIN}
        env.load()
        settings = env.utils('application_tools').expand_toolkit_settings.call_args.args[1]
        assert settings['server_name'] == 'Gateway' and settings['mcp_login_configuration'] == LOGIN

    def test_a_server_that_is_no_longer_configured_is_said(self, env):
        env.code.mcp_server_url.return_value = None
        env.module.resolve_mcp_prebuilt_settings.side_effect = lambda raw: raw
        assert env.load() == ({'error': 'Toolkit 7 has no server URL'}, 400)


def test_the_worker_error_is_masked_again_and_the_toolkit_keeps_its_references(env):
    env.row.settings['mcp_login_configuration'] = LOGIN
    env.utils('application_tools').expand_toolkit_settings.side_effect = lambda _type, settings, **_: settings

    def unsecret(headers):
        headers['X-Key'] = 'k3y'
    env.tools.VaultClient.return_value.unsecret.side_effect = unsecret

    def admit(_module, _task, call, *_):
        call['kwargs']['mcp_tokens'] = {URL: {'access_token': 'tok-1', 'fallback_access_token': 'tok-2'}}
    env.utils('admission').admit_dispatch.side_effect = admit
    env.module.task_node.join_task.return_value = {
        'success': False, 'error': "Bad 'k3y', tok-1, Bearer tok-2 at https://me:pw@mcp.example.test/mcp?key=abc"}
    assert env.load() == ({'error': "Bad '***', ***, Bearer *** at https://mcp.example.test/mcp"}, 400)

    env.module.task_node.join_task.return_value = {'success': False, 'requires_authorization': True}
    env.load()
    [asked] = env.utils('mcp_sign_in').find_sign_in_needed.call_args.args[2]()
    assert asked['settings']['headers'] == {'X-Key': '{{secret.k}}'}


@pytest.mark.parametrize('typed, host', [
    ('mcp.corp', 'mcp.corp'), (' MCP.Corp ', 'mcp.corp'), ('http://mcp.corp:8080/mcp', 'mcp.corp'),
    ('mcp.corp:8080', 'mcp.corp'), ('10.0.0.5', '10.0.0.5'), ('10.0.0.5:80', '10.0.0.5'), ('FD00::1', 'fd00::1'),
    ('http://[fd00::1]:80', 'fd00::1'), ('', None), ('http://[bad', None),
])
def test_an_allowed_host_may_be_typed_as_a_url(monkeypatch, typed, host):
    tools = types.ModuleType('tools')
    tools.this = types.SimpleNamespace(module_name='m', context=types.SimpleNamespace(module_manager=types.SimpleNamespace(
        descriptors={'m': types.SimpleNamespace(module=types.SimpleNamespace(descriptor=types.SimpleNamespace(
            config={'mcp_exposure': {'internal_hosts': [typed]}})))})))
    monkeypatch.setitem(sys.modules, 'tools', tools)
    spec = importlib.util.spec_from_file_location('config8104', ROOT / 'utils' / 'mcp_config.py')
    config = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(config)
    assert config.get_mcp_internal_hosts() == ([host] if host else [])
