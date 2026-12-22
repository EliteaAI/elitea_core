"""A linked MCP login owns the toolkit's OAuth client and scopes (#8001).

A client left on the toolkit reached the sign-in through the connection check and the chat prompt, and won over the
linked credential and over automatic registration. The real settings expansion, save models and OAuth proxy run here.
"""
import contextlib
import copy
import types

import pytest

from .test_5694_toolkit_reference_expansion import application_tools_module  # noqa: F401  (fixture reuse)
from .test_6688_oauth_proxy_resource_indicator import PKG, PLUGIN_ROOT, _load, _module, proxy  # noqa: F401  (fixture reuse)
from .test_7305_toolkit_create_drops_schedules import tool_models  # noqa: F401  (fixture reuse)

LOGIN_KEY = 'mcp_login_configuration'
LOGIN = {'elitea_title': 'bot', 'private': False}
OWN_CLIENT = {'client_id': 'toolkit-client', 'client_secret': 'toolkit-secret', 'scopes': ['toolkit-scope']}
TOOLKIT = {'url': 'https://mcp.example.test/mcp', **OWN_CLIENT}
SCHEMA = {'properties': {LOGIN_KEY: {'configuration_types': ['mcp_login']}}}


def _oauth_fields(settings):
    return {key: settings[key] for key in OWN_CLIENT if key in settings}


@pytest.fixture
def expand(application_tools_module, monkeypatch):  # noqa: F811
    """Run the real expansion with the credential data the configurations plugin would return."""
    def run(login_reference, credential_data):
        monkeypatch.setattr(application_tools_module, 'find_toolkit_schema_by_type_everywhere',
                            lambda *args: (SCHEMA, True))
        monkeypatch.setattr(application_tools_module, '_expand_toolkit_settings',
                            lambda reference, *args: {**reference, **credential_data} if reference else reference)
        return application_tools_module.expand_toolkit_settings(
            'mcp', {**copy.deepcopy(TOOLKIT), LOGIN_KEY: login_reference}, 2, 3)
    return run


@pytest.mark.parametrize('credential_data, expected', [
    ({}, {}),
    ({'client_id': 'registered', 'used_dcr': True, 'scopes': 'read'}, {'scopes': ['read']}),
    ({'client_id': 'configured', 'scopes': 'read offline_access'},
     {'client_id': 'configured', 'scopes': ['read', 'offline_access']}),
], ids=['no client', 'registered automatically', 'configured'])
def test_the_runtime_gets_the_client_of_the_linked_login(expand, credential_data, expected):
    settings = expand(LOGIN, credential_data)

    assert _oauth_fields(settings) == expected
    assert settings['url'] == TOOLKIT['url']


@pytest.mark.parametrize('login_reference', [None, {}])
def test_the_runtime_keeps_the_toolkit_client_without_a_linked_login(expand, login_reference):
    assert _oauth_fields(expand(login_reference, {})) == OWN_CLIENT


@pytest.mark.parametrize('model', ['ToolCreateModel', 'ToolImportModel', 'ToolAPIUpdateModel'])
@pytest.mark.parametrize('login_reference, expected', [
    (LOGIN, {}),
    ({'configuration_uuid': 'u1'}, {}),
    (None, OWN_CLIENT),
    ({'elitea_title': ''}, OWN_CLIENT),
], ids=['linked by title', 'linked by uuid', 'not linked', 'empty reference'])
def test_a_save_stores_the_toolkit_client_only_without_a_linked_login(
        tool_models, model, login_reference, expected):  # noqa: F811
    tool = getattr(tool_models, model).model_validate({
        'type': 'mcp', 'name': 'Remote', 'settings': {**TOOLKIT, LOGIN_KEY: login_reference}, 'meta': {},
        'author_id': 3, 'project_id': 2, 'user_id': 3})

    assert _oauth_fields(tool.settings) == expected


@pytest.mark.parametrize('login_reference, client_id, expected_secret', [
    (LOGIN, 'configured', None),
    (None, 'toolkit-client', 'toolkit-secret'),
], ids=['linked', 'not linked'])
def test_a_chat_sign_in_sends_the_toolkit_secret_only_without_a_linked_login(
        proxy, saved_login, login_reference, client_id, expected_secret):  # noqa: F811
    row = types.SimpleNamespace(settings={**TOOLKIT, LOGIN_KEY: login_reference})
    found = types.SimpleNamespace(filter=lambda *args: types.SimpleNamespace(first=lambda: row))
    session = types.SimpleNamespace(query=lambda *args: found)
    proxy.handler.EliteATool = types.SimpleNamespace(id=7)
    proxy.handler.db = types.SimpleNamespace(
        with_project_schema_session=lambda project_id: contextlib.nullcontext(session))
    proxy.handler.auth = types.SimpleNamespace(
        resolve_permissions=lambda **kwargs: {'models.applications.tool.patch'})
    proxy.request.json = {'token_endpoint': 'https://auth.example.test/oauth/token', 'code': 'c',
                          'redirect_uri': 'http://localhost/cb', 'toolkit_id': 7, 'client_id': client_id}

    _body, status = proxy.api.post(2)

    assert status == 200
    sent = proxy.posted[0][1]
    assert (sent['client_id'], sent.get('client_secret')) == (client_id, expected_secret)


SERVER = 'https://mcp.example.test/mcp'
TOKEN_ENDPOINT = 'https://auth.example.test/oauth/token'
CREDENTIAL = {'url': SERVER, 'client_id': 'configured', 'scopes': 'read', 'configuration_uuid': 'u1',
              'configuration_project_id': 9, 'configuration_type': 'mcp_login'}
TOOLKIT_PROJECT, CALLER = 2, 3
STORED = {'project_id': 9, 'configuration_uuid': 'u1', 'expected_type': 'mcp_login'}


@pytest.fixture
def saved_login(proxy, monkeypatch):  # noqa: F811
    """The real saved-login helpers next to the proxy; only the server's own metadata is a fake."""
    _load(monkeypatch, f'{PKG}.utils.stored_oauth_tokens', PLUGIN_ROOT / 'utils' / 'stored_oauth_tokens.py')
    _module(monkeypatch, f'{PKG}.utils.stored_login_exchange', is_server_saved=lambda credential_type: True)
    module = _load(monkeypatch, f'{PKG}.utils.mcp_saved_login', PLUGIN_ROOT / 'utils' / 'mcp_saved_login.py')
    monkeypatch.setattr(module, 'discovered_token_endpoints', lambda url: {TOKEN_ENDPOINT})
    return module


@pytest.fixture
def sign_in(proxy, saved_login, monkeypatch):  # noqa: F811
    """Post a sign-in through the real proxy; the credential store is a fake."""
    row = types.SimpleNamespace(settings={**TOOLKIT, LOGIN_KEY: LOGIN})
    found = types.SimpleNamespace(filter=lambda *args: types.SimpleNamespace(first=lambda: row))
    session = types.SimpleNamespace(query=lambda *args: found)
    proxy.handler.EliteATool = types.SimpleNamespace(id=7)
    proxy.handler.db = types.SimpleNamespace(
        with_project_schema_session=lambda project_id: contextlib.nullcontext(session))
    proxy.handler.auth = types.SimpleNamespace(
        resolve_permissions=lambda **kwargs: set(), current_user=lambda: {'id': CALLER})

    def run(body, credential=None, visible=True):
        credential = {**CREDENTIAL, **(credential or {})}

        def expand(payload, current_project_id, user_id=None, **_kwargs):
            if not visible or (current_project_id, user_id) != (TOOLKIT_PROJECT, CALLER):
                raise LookupError('not visible')
            payload.update(credential)

        rpc = types.SimpleNamespace(configurations_get_by_uuid_in_project=lambda **kwargs: (
            {'data': {'client_secret': 'login-secret'}} if kwargs == STORED else None))
        monkeypatch.setattr(saved_login, '_rpc', lambda: rpc)
        proxy.handler.expand_configuration = expand
        proxy.request.json = {'token_endpoint': TOKEN_ENDPOINT, 'client_id': 'configured', 'code': 'c',
                              'redirect_uri': 'http://localhost/cb', **body}
        body, status = proxy.api.post(TOOLKIT_PROJECT)
        assert status == 200, body
        return proxy.posted[0][1].get('client_secret')
    return run


BY_TOOLKIT = {'toolkit_id': 7}
BY_CREDENTIAL = {'configuration_uuid': 'u1', 'configuration_project_id': 9, 'credential_type': 'mcp_login'}
REFRESH = {'grant_type': 'refresh_token', 'refresh_token': 'r', 'code': None}


@pytest.mark.parametrize('body', [BY_TOOLKIT, BY_CREDENTIAL, {**BY_TOOLKIT, **REFRESH}],
                         ids=['toolkit', 'credential', 'refresh'])
def test_a_browser_sign_in_with_the_client_of_the_login_gets_its_stored_secret(sign_in, body):
    assert sign_in(body) == 'login-secret'


@pytest.mark.parametrize('reference', [BY_TOOLKIT, BY_CREDENTIAL], ids=['toolkit', 'credential'])
@pytest.mark.parametrize('body, credential', [
    ({'client_id': 'another-client'}, {}),
    ({'token_endpoint': 'https://attacker.example.test/token'}, {}),
    ({'resource': 'https://other.example.test/mcp'}, {}),
    ({'used_dcr': True}, {}),
    ({}, {'used_dcr': True}),
], ids=['another client', 'endpoint not advertised', 'another server', 'registered now', 'registered earlier'])
def test_the_stored_secret_of_the_login_is_withheld(sign_in, reference, body, credential):
    assert sign_in({**reference, **body}, credential) is None


def test_the_stored_secret_is_withheld_from_a_user_who_cannot_see_the_login(sign_in):
    assert sign_in(BY_TOOLKIT, visible=False) is None


def test_a_typed_secret_wins_over_the_stored_one(sign_in):
    assert sign_in({**BY_TOOLKIT, 'client_secret': 'typed'}) == 'typed'
