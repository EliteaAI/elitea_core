"""Load Tools with a saved login: the login reaches the worker as a token for its own server, never as a reference, and
only the owner of a socket may have results sent to it."""
import ast
import pathlib
import types
from unittest import mock

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
URL = 'https://mcp.example.test/mcp'
REFERENCE = {'elitea_title': 'bot', 'private': False}


def _function(relative, name, namespace):
    source = (PLUGIN_ROOT / relative).read_text()
    node = next(n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.FunctionDef) and n.name == name)
    node.decorator_list = []
    node.returns = None
    for argument in node.args.args:
        argument.annotation = None
    exec(compile(ast.Module([node], []), relative, 'exec'), namespace)  # pylint: disable=W0122
    return namespace[name]


class TestTokensWithSavedLogin:
    def resolve(self, expand, inject):
        resolver = _function('utils/predict_utils.py', 'mcp_tokens_with_saved_login', {
            'expand_toolkit_settings': expand, 'inject_stored_logins': inject, 'log': mock.MagicMock(),
            'MCP_LOGIN_KEY': 'mcp_login_configuration'})
        self.browser_tokens = {URL: {'access_token': 'browser'}}
        return resolver(URL, REFERENCE, self.browser_tokens, 2, 3)

    def test_the_login_is_added_at_once_even_when_runs_defer_it(self):
        def inject(payload, project_id, user_id, defer=True):
            assert (project_id, user_id, defer) == (2, 3, False)
            assert payload['tools'] == [{'type': 'mcp', 'settings': {'url': URL, 'expanded': True}}]
            payload['mcp_tokens'][URL] = {'access_token': 'browser', 'fallback_access_token': 'saved'}

        expand = mock.Mock(return_value={'url': URL, 'expanded': True})

        assert self.resolve(expand, inject) == {URL: {'access_token': 'browser', 'fallback_access_token': 'saved'}}
        assert self.browser_tokens == {URL: {'access_token': 'browser'}}
        expand.assert_called_once_with(
            'mcp', {'url': URL, 'mcp_login_configuration': REFERENCE}, project_id=2, user_id=3)

    def test_an_unknown_login_falls_back_to_the_browser_tokens(self):
        assert self.resolve(mock.Mock(side_effect=ValueError('no such login')), mock.Mock()) == {
            URL: {'access_token': 'browser'}}


class TestDispatch:
    def dispatch(self, **data):
        resolver = mock.Mock(return_value={URL: {'access_token': 'saved'}})
        module = mock.MagicMock()
        _function('rpc/application.py', 'mcp_sync_tools_sio', {
            'uuid4': lambda: 'id', 'get_event_room': mock.Mock(), 'log': mock.MagicMock(), 'VaultClient': mock.Mock(),
            'auth': types.SimpleNamespace(current_user=lambda **_: {'id': 3}, sio_users={}),
            'mcp_tokens_with_saved_login': resolver, 'SioEvents': mock.MagicMock(),
            'strip_platform_fields': lambda data: [],
        })(module, None, {'url': URL, 'project_id': 2, 'mcp_tokens': None, **data}, 'mcp_sync_tools',
           await_task_timeout=-1)
        return resolver, module.task_node.start_task.call_args.kwargs['kwargs']

    def test_the_worker_gets_the_token_and_not_the_reference(self):
        resolver, sent = self.dispatch(mcp_login_configuration=REFERENCE)

        resolver.assert_called_once_with(URL, REFERENCE, None, 2, 3, None)
        assert sent['mcp_tokens'] == {URL: {'access_token': 'saved'}}
        assert 'mcp_login_configuration' not in sent

    def test_without_a_saved_login_nothing_is_looked_up(self):
        resolver, sent = self.dispatch(mcp_login_configuration=None)

        resolver.assert_not_called()
        assert sent['mcp_tokens'] is None and 'mcp_login_configuration' not in sent


class TestApi:
    def post(self, body, sid_owner=3, result=None, await_response='true'):
        self.store = mock.Mock(return_value=True)
        self.module = mock.MagicMock()
        self.module.mcp_sync_tools_sio.return_value = {'task_id': 't', 'result': result}
        handler = _function('api/v2/mcp_sync_tools.py', 'post', {
            'is_mcp_exposure_enabled': lambda: True, 'log': mock.MagicMock(), 'serialize': lambda value: value,
            'request': types.SimpleNamespace(json=body, args={'await_response': await_response}),
            'auth': types.SimpleNamespace(
                current_user=lambda auth_data=None: {'id': sid_owner if auth_data else 3}, sio_users={'s1': 'holder'}),
            'McpSyncToolsInputModel': types.SimpleNamespace(model_validate=self.validated),
            'ValidationError': ValueError, 'SioValidationError': KeyError, 'PoolSaturationError': KeyError,
            'store_discovered_tools': self.store, '__name__': 'plugin.api.v2.mcp_sync_tools',
            '__package__': 'plugin.api.v2',
        })
        with mock.patch.dict('sys.modules', {
            'plugin': mock.MagicMock(__path__=[]), 'plugin.api': mock.MagicMock(__path__=[]),
            'plugin.api.v2': mock.MagicMock(__path__=[]), 'plugin.utils': mock.MagicMock(__path__=[]),
            'plugin.utils.internal_tools': types.SimpleNamespace(
                resolve_internal_mcp_settings=lambda raw, *_: raw)}):
            return handler(types.SimpleNamespace(module=self.module), 2)

    @staticmethod
    def validated(raw):
        fields = {'url': None, 'sid': None, 'ssl_verify': True, 'toolkit_id': None, **raw}
        return types.SimpleNamespace(
            **fields, model_dump=lambda exclude: {k: v for k, v in fields.items() if k not in exclude})

    def test_the_listed_tools_are_stored_on_the_named_toolkit(self):
        body = {'url': URL, 'toolkit_id': 9}

        response, status = self.post(body, result={'success': True, 'tools': [{'name': 'ping'}]})

        assert status == 200 and response['result']['tools_stored'] is True
        self.store.assert_called_once_with(2, 3, 9, requested_settings=body, tools=[{'name': 'ping'}])
        assert 'toolkit_id' not in self.module.mcp_sync_tools_sio.call_args.args[1]

    @pytest.mark.parametrize('body, result', [
        ({'url': URL}, {'success': True, 'tools': []}),
        ({'url': URL, 'toolkit_id': 9}, {'success': False, 'requires_authorization': True}),
    ])
    def test_nothing_is_stored_without_a_toolkit_or_a_listing(self, body, result):
        self.post(body, result=result)

        self.store.assert_not_called()

    @pytest.mark.parametrize('sid, owner, status', [('s1', 3, 200), ('s1', 4, 403), ('unknown', 3, 403)])
    def test_results_go_only_to_the_callers_own_socket(self, sid, owner, status):
        _, actual = self.post({'url': URL, 'sid': sid}, sid_owner=owner, await_response='false')

        assert actual == status
        assert self.module.mcp_sync_tools_sio.called is (status == 200)
