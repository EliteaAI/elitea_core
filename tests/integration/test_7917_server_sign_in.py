"""#7917: a saved sign-in of any OAuth credential type is exchanged on the server and returns no token.

Scenarios: the real proxy handler and the real exchange module run against a recorded token endpoint;
the configurations RPCs are faked. Checked: the response carries only {account, saved}; the client comes from
the app or the credential, never the browser; a non-admin on a team credential gets 403; the back doors (plain
exchange and refresh grant naming a server-saved credential) are closed; Atlassian's site must match.
"""
import json
import sys
import types

import pytest

from .test_6688_oauth_proxy_resource_indicator import PKG, PLUGIN_ROOT, _load, _module, proxy  # noqa: F401

pytestmark = pytest.mark.integration

ENTRA = 'https://login.microsoftonline.com/tenant-1/oauth2/v2.0/token'
ATLASSIAN = 'https://auth.atlassian.com/oauth/token'
TOKEN_SHAPED = ('access_token', 'refresh_token', 'id_token')


class Rpc:
    def __init__(self, target, can_manage=True, saved=True):
        self.target, self.can_manage, self.saved_result = target, can_manage, saved
        self.saved, self.cleared = [], []

    def configurations_can_manage_stored_login(self, project_id, user_id):
        return self.can_manage

    def configurations_sign_in_target(self, project_id, configuration_uuid, expected_type):
        t = self.target
        return t if t and t['uuid'] == configuration_uuid and t['type'] == expected_type else None

    def configurations_save_stored_login(self, **kwargs):
        self.saved.append(kwargs)
        return self.saved_result

    def configurations_clear_stored_login(self, **kwargs):
        self.cleared.append(kwargs)
        return True

    def configurations_oauth_login_types(self):
        return ['teams', 'outlook', 'sharepoint', 'ms_graph', 'jira', 'confluence']


def _id_token(account):
    import base64
    body = base64.urlsafe_b64encode(json.dumps({'preferred_username': account}).encode()).decode().rstrip('=')
    return f'h.{body}.s'


@pytest.fixture
def sign_in(proxy, monkeypatch):
    state = types.SimpleNamespace(rpc=None, gets=[], resources=[])
    sys.modules['pylon.core.tools'].log = types.SimpleNamespace(debug=print, error=print, warning=print, info=print)
    _module(monkeypatch, f'{PKG}.utils.stored_oauth_tokens', CACHE_PREFIX='oauth:stored:at:',
            canonical_resource=lambda u: u, catalogue_oauth_client=lambda url: None,
            is_catalogue_url=lambda url: False)
    saved_mod = _load(monkeypatch, f'{PKG}.utils.mcp_saved_login', PLUGIN_ROOT / 'utils' / 'mcp_saved_login.py')
    forgotten = []
    monkeypatch.setattr(saved_mod, 'forget_cached_tokens', forgotten.append)
    exchange = _load(monkeypatch, f'{PKG}.utils.stored_login_exchange',
                     PLUGIN_ROOT / 'utils' / 'stored_login_exchange.py')
    monkeypatch.setattr(exchange, 'forget_cached_tokens', forgotten.append)
    monkeypatch.setattr(exchange, '_rpc', lambda timeout=10: state.rpc)
    _module(monkeypatch, f'{PKG}.utils.stored_login_store', oauth_login_types=lambda: state.rpc.configurations_oauth_login_types())

    class Resp:
        ok = True

        def json(self):
            return state.resources

    def get(url, **kwargs):
        state.gets.append((url, kwargs['headers']['Authorization']))
        return Resp()
    monkeypatch.setattr(exchange, 'run_post_login.__defaults__', None, raising=False)
    requests_stub = types.SimpleNamespace(get=get)
    monkeypatch.setitem(sys.modules, 'requests', sys.modules.get('requests') or requests_stub)
    monkeypatch.setattr(exchange, 'POST_LOGIN_HOOKS', {
        name: (lambda hook: lambda token, data, _get: hook(token, data, get))(hook)
        for name, hook in exchange.POST_LOGIN_HOOKS.items()})

    issued = {'access_token': 'at-secret', 'refresh_token': 'rt-secret', 'id_token': _id_token('bot@x'),
              'token_type': 'Bearer', 'expires_in': 3600}

    class Issued:
        ok, text = True, ''

        def json(self):
            return dict(issued)
    oauth_utils = sys.modules[f'{PKG}.utils.mcp_oauth']
    monkeypatch.setattr(oauth_utils.requests, 'post', lambda url, data=None, **_: (
        proxy.posted.append((url, dict(data))), Issued())[1])
    proxy.handler.auth = types.SimpleNamespace(current_user=lambda: {'id': 3}, decorators=proxy.handler.auth.decorators)
    state.proxy, state.forgotten, state.issued = proxy, forgotten, issued
    return state


def teams_target(**data):
    return {'id': 9, 'uuid': 'u-teams', 'type': 'teams', 'project_id': 2, 'app': None,
            'data': {'oauth_discovery_endpoint': 'https://login.microsoftonline.com/tenant-1', 'client_id': 'own',
                     'client_secret': 'own-secret', 'scopes': ['Team.ReadBasic.All'], **data}}


def jira_cloud_target(base_url='https://acme.atlassian.net'):
    return {'id': 7, 'uuid': 'u-jira', 'type': 'jira', 'project_id': 2, 'data': {'base_url': base_url},
            'app': {'provider': 'atlassian_cloud', 'client_id': 'app-client', 'client_secret': 'app-secret',
                    'token_endpoint': ATLASSIAN, 'scopes': ['read:jira-work', 'offline_access'],
                    'post_login': 'atlassian_accessible_resources'}}


def _post(state, **body):
    state.proxy.request.json = {'grant_type': 'authorization_code', 'code': 'code-1',
                                'redirect_uri': 'http://127.0.0.1/cb', 'save_login': True, **body}
    return state.proxy.api.post(2)


def _no_tokens(result):
    body = result[0]
    text = json.dumps(body)
    return not any(key in body for key in TOKEN_SHAPED) and 'at-secret' not in text and 'rt-secret' not in text


def test_microsoft_sign_in_saves_and_returns_no_token(sign_in):
    sign_in.rpc = Rpc(teams_target())
    result = _post(sign_in, token_endpoint=ENTRA, credential_type='teams', configuration_uuid='u-teams',
                   client_id='browser-sent', client_secret='browser-secret')

    assert result == ({'account': 'bot@x', 'saved': True}, 200)
    assert _no_tokens(result)
    url, form = sign_in.proxy.posted[0]
    assert (url, form['client_id'], form['client_secret']) == (ENTRA, 'own', 'own-secret')
    assert form['scope'].split()[0] == 'offline_access'
    [save] = sign_in.rpc.saved
    assert save['fields'] == {'refresh_token': 'rt-secret'} and save['login_meta'] == {'account': 'bot@x'}
    assert sign_in.forgotten == ['u-teams']


def test_a_browser_chosen_endpoint_is_refused_before_the_secret_leaves(sign_in):
    sign_in.rpc = Rpc(teams_target())
    result = _post(sign_in, token_endpoint='https://evil.example/token', credential_type='teams',
                   configuration_uuid='u-teams')
    assert result[1] == 403 and sign_in.proxy.posted == []


def test_a_viewer_cannot_sign_in_on_a_team_credential(sign_in):
    sign_in.rpc = Rpc(teams_target(), can_manage=False)
    result = _post(sign_in, token_endpoint=ENTRA, credential_type='teams', configuration_uuid='u-teams')
    assert result[1] == 403 and sign_in.proxy.posted == [] and sign_in.rpc.saved == []


def test_atlassian_cloud_keeps_the_matching_site(sign_in):
    sign_in.rpc = Rpc(jira_cloud_target())
    sign_in.resources = [{'id': 'other', 'url': 'https://partner.atlassian.net'},
                         {'id': 'cloud-1', 'url': 'https://ACME.atlassian.net/'}]
    result = _post(sign_in, token_endpoint=ATLASSIAN, credential_type='jira', configuration_uuid='u-jira')

    assert result == ({'account': 'bot@x', 'saved': True}, 200)
    form = sign_in.proxy.posted[0][1]
    assert (form['client_id'], form['client_secret']) == ('app-client', 'app-secret')
    assert 'offline_access' not in (form.get('scope') or '')  # Atlassian rotates without it
    assert sign_in.gets[0][1] == 'Bearer at-secret'
    assert sign_in.rpc.saved[0]['login_meta'] == {'account': 'bot@x', 'cloud_id': 'cloud-1'}


def test_atlassian_without_a_matching_site_saves_nothing(sign_in):
    sign_in.rpc = Rpc(jira_cloud_target())
    sign_in.resources = [{'id': 'other', 'url': 'https://partner.atlassian.net'}]
    result = _post(sign_in, token_endpoint=ATLASSIAN, credential_type='jira', configuration_uuid='u-jira')
    assert result == ({'error': 'site_mismatch', 'error_description': 'This account has no access to acme.atlassian.net'}, 403)
    assert sign_in.rpc.saved == []


def test_an_unknown_post_login_step_fails_loudly(sign_in):
    target = jira_cloud_target()
    target['app']['post_login'] = 'not_a_hook'
    sign_in.rpc = Rpc(target)
    result = _post(sign_in, token_endpoint=ATLASSIAN, credential_type='jira', configuration_uuid='u-jira')
    assert result[1] == 500 and sign_in.rpc.saved == []


def test_no_refresh_token_saves_nothing(sign_in):
    sign_in.rpc = Rpc(teams_target())
    del sign_in.issued['refresh_token']
    result = _post(sign_in, token_endpoint=ENTRA, credential_type='teams', configuration_uuid='u-teams')
    assert result[1] == 422 and sign_in.rpc.saved == [] and _no_tokens(result)


def test_a_concurrent_change_is_a_conflict_with_no_token(sign_in):
    sign_in.rpc = Rpc(teams_target(), saved=False)
    result = _post(sign_in, token_endpoint=ENTRA, credential_type='teams', configuration_uuid='u-teams')
    assert result[1] == 409 and _no_tokens(result)


def test_a_refresh_of_a_saved_credential_is_refused(sign_in):
    sign_in.rpc = Rpc(teams_target())
    result = _post(sign_in, token_endpoint=ENTRA, save_login=False, credential_type='jira',
                   configuration_uuid='u-jira', grant_type='refresh_token', refresh_token='x')
    assert result[1] == 403 and sign_in.proxy.posted == []


# Review finding: a Viewer's chat sign-in and the Default-app sign-in of these types are browser-only logins
@pytest.mark.parametrize('body', [
    {'save_login': False, 'credential_type': 'teams', 'oauth_app_id': 'app-1'},
    {'save_login': False, 'credential_type': 'outlook', 'grant_type': 'refresh_token', 'refresh_token': 'x'},
])
def test_browser_only_logins_of_these_types_still_work(sign_in, body, monkeypatch):
    sign_in.rpc = Rpc(teams_target())
    unknown = type('OAuthAppUnavailable', (LookupError,), {})
    def resolve(*_):
        raise unknown('The app is not offered here')
    _module(monkeypatch, 'oauthproxy_6688_root.configurations.oauth_apps', resolve_app_client=resolve)
    result = _post(sign_in, token_endpoint=ENTRA, **body)
    assert result[1] != 403


def test_a_failed_registry_read_still_knows_the_types(sign_in):
    exchange = sys.modules[f'{PKG}.utils.stored_login_exchange']
    def boom():
        raise TimeoutError('rpc')
    assert exchange.is_server_saved('outlook', login_types=boom) is True
    assert exchange.is_server_saved('github', login_types=boom) is True  # #7923
    assert exchange.is_server_saved('gitlab', login_types=boom) is True  # #7924
    assert exchange.is_server_saved('bitbucket', login_types=boom) is True  # #7925
    assert exchange.is_server_saved('figma', login_types=boom) is True  # #7926
    assert exchange.is_server_saved('testrail', login_types=boom) is False


def test_a_browser_only_exchange_still_returns_its_token(sign_in):
    sign_in.rpc = Rpc(None)
    sign_in.proxy.request.json = {'token_endpoint': 'https://mcp.example/token', 'code': 'c',
                                  'redirect_uri': 'http://127.0.0.1/cb', 'client_id': 'dcr', 'used_dcr': True}
    result = sign_in.proxy.api.post(2)
    assert result[1] == 200 and result[0]['access_token'] == 'at-secret'


def test_log_out_of_a_provider_credential_clears_it(sign_in, monkeypatch):
    sign_in.rpc = Rpc(teams_target())
    cleared = []
    sign_in.proxy.api.module = types.SimpleNamespace(context=types.SimpleNamespace(
        rpc_manager=types.SimpleNamespace(timeout=lambda _t: types.SimpleNamespace(
            configurations_clear_stored_login=lambda **kw: cleared.append(kw)))))
    sign_in.proxy.request.args = {'configuration_uuid': 'u-teams', 'credential_type': 'teams'}
    monkeypatch.setattr(sign_in.proxy.handler, 'request', sign_in.proxy.request)
    assert sign_in.proxy.api.delete(2) == ({'ok': True}, 200)
    assert cleared == [{'project_id': 2, 'configuration_uuid': 'u-teams', 'expected_type': 'teams'}]


def test_a_viewer_cannot_log_out_of_a_team_credential(sign_in, monkeypatch):
    sign_in.rpc = Rpc(teams_target(), can_manage=False)
    sign_in.proxy.request.args = {'configuration_uuid': 'u-teams', 'credential_type': 'teams'}
    monkeypatch.setattr(sign_in.proxy.handler, 'request', sign_in.proxy.request)
    assert sign_in.proxy.api.delete(2)[1] == 403


# #7919: Atlassian returns no id_token, so the account name is read from the provider's who-am-I endpoint
class _Reply:
    def __init__(self, body, ok=True):
        self.body, self.ok = body, ok

    def json(self):
        return self.body


def _exchange():
    return sys.modules[f'{PKG}.utils.stored_login_exchange']


def test_cloud_account_comes_from_the_site_api_of_the_token(sign_in):
    calls = []
    get = lambda url, **kw: (calls.append((url, kw)), _Reply({'displayName': 'Jane', 'emailAddress': 'j@x'}))[1]
    account = _exchange().lookup_account('atlassian_cloud_me', 'at', 'jira', {'cloud_id': 'c1'}, {}, get)
    assert account == 'j@x'
    url, kw = calls[0]
    assert url == 'https://api.atlassian.com/ex/jira/c1/rest/api/3/myself'
    assert kw['headers']['Authorization'] == 'Bearer at' and kw['allow_redirects'] is False


def test_dc_account_is_read_at_the_app_instance_never_the_credential_url(sign_in):
    calls = []
    get = lambda url, **kw: (calls.append(url), _Reply({'name': 'admin', 'displayName': 'Admin'}))[1]
    app = {'instance_url': 'https://jira.corp.test/'}
    assert _exchange().lookup_account('atlassian_dc_myself', 'at', 'confluence', {}, app, get) == 'Admin'
    assert calls == ['https://jira.corp.test/rest/api/user/current']
    assert _exchange().lookup_account('atlassian_dc_myself', 'at', 'jira', {}, {}, get) is None


@pytest.mark.parametrize('reply', [_Reply({}, ok=False), _Reply(['not a dict']), ValueError('boom')])
def test_a_failed_account_lookup_leaves_the_name_empty(sign_in, reply):
    def get(url, **kw):
        if isinstance(reply, Exception):
            raise reply
        return reply
    assert _exchange().lookup_account('atlassian_cloud_me', 'at', 'jira', {'cloud_id': 'c1'}, {}, get) is None
    assert _exchange().lookup_account('atlassian_cloud_me', 'at', 'jira', {}, {}, get) is None
    assert _exchange().lookup_account(None, 'at', 'jira', {'cloud_id': 'c1'}, {}, get) is None


def test_cloud_sign_in_without_id_token_saves_the_looked_up_account(sign_in, monkeypatch):
    sign_in.issued.pop('id_token')
    target = jira_cloud_target()
    target['app']['account_lookup'] = 'atlassian_cloud_me'
    sign_in.rpc = Rpc(target)
    sign_in.resources = [{'id': 'cloud-1', 'url': 'https://acme.atlassian.net'}]
    looked = []
    real = _exchange().lookup_account
    monkeypatch.setattr(_exchange(), 'lookup_account', lambda *a, **k: (looked.append(a), real(
        *a, get=lambda url, **kw: _Reply({'emailAddress': 'jane@acme'})))[1])
    result = _post(sign_in, token_endpoint=ATLASSIAN, credential_type='jira', configuration_uuid='u-jira')

    assert result == ({'account': 'jane@acme', 'saved': True}, 200) and _no_tokens(result)
    assert sign_in.rpc.saved[0]['login_meta'] == {'account': 'jane@acme', 'cloud_id': 'cloud-1'}
    assert looked[0][0] == 'atlassian_cloud_me'


# --- #7923: GitHub account comes from /user on the app's own API host ------------------------------------------------

def test_github_account_is_the_login_read_at_the_app_api_host(sign_in):
    calls = []
    get = lambda url, **kw: (calls.append(url), _Reply({'login': 'octocat', 'name': 'Mona'}))[1]
    assert _exchange().lookup_account('github_user', 'ghu', 'github', {}, {'provider': 'github'}, get) == 'octocat'
    ghes = {'provider': 'github_enterprise', 'instance_url': 'https://ghe.corp.test/'}
    assert _exchange().lookup_account('github_user', 'ghu', 'github', {}, ghes, get) == 'octocat'
    assert calls == ['https://api.github.com/user', 'https://ghe.corp.test/api/v3/user']
    # An Enterprise app without an instance never guesses a host
    assert _exchange().lookup_account('github_user', 'ghu', 'github', {}, {'provider': 'github_enterprise'}, get) is None


# --- #7924: GitLab account is the username from /api/v4/user on the app's own host -----------------------------------

def test_gitlab_account_is_the_username_read_at_the_app_host(sign_in):
    calls = []
    get = lambda url, **kw: (calls.append(url), _Reply({'username': 'plageat', 'name': 'Mikhail'}))[1]
    assert _exchange().lookup_account('gitlab_user', 'glo', 'gitlab', {}, {'provider': 'gitlab'}, get) == 'plageat'
    managed = {'provider': 'gitlab_self_managed', 'instance_url': 'https://gitlab.corp.test/'}
    assert _exchange().lookup_account('gitlab_user', 'glo', 'gitlab', {}, managed, get) == 'plageat'
    assert calls == ['https://gitlab.com/api/v4/user', 'https://gitlab.corp.test/api/v4/user']
    # A self-managed app without an instance never guesses a host
    assert _exchange().lookup_account('gitlab_user', 'glo', 'gitlab', {}, {'provider': 'gitlab_self_managed'}, get) is None


# --- #7925: Bitbucket Cloud answers with username; Data Center names the user only in the X-AUSERNAME header --------

def test_bitbucket_account_on_cloud_and_data_center(sign_in):
    calls = []
    cloud = lambda url, **kw: (calls.append(url), _Reply({'username': 'plageat90', 'display_name': 'M C'}))[1]
    assert _exchange().lookup_account('bitbucket_cloud_user', 'at', 'bitbucket', {}, {}, cloud) == 'plageat90'
    plain = types.SimpleNamespace(ok=True, headers={'X-AUSERNAME': 'jane%40corp.test'}, text='jane@corp.test')
    dc = lambda url, **kw: (calls.append(url), plain)[1]
    app = {'provider': 'atlassian_dc', 'instance_url': 'https://bitbucket.corp.test/'}
    assert _exchange().lookup_account('atlassian_dc_myself', 'at', 'bitbucket', {}, app, dc) == 'jane@corp.test'
    assert calls == ['https://api.bitbucket.org/2.0/user', 'https://bitbucket.corp.test/plugins/servlet/applinks/whoami']


# --- #7926: Figma names the account by email ------------------------------------------------------------------------

def test_figma_account_is_the_email(sign_in):
    calls = []
    get = lambda url, **kw: (calls.append(url), _Reply({'id': '1', 'handle': 'Jane', 'email': 'jane@corp.test'}))[1]
    assert _exchange().lookup_account('figma_me', 'at', 'figma', {}, {}, get) == 'jane@corp.test'
    assert calls == ['https://api.figma.com/v1/me']


# --- #7923 D12: a GitHub OAuth App token has no refresh token; it is kept, never sent back ---------------------------

def _github_target(refresh_optional=True):
    return {'id': 7, 'uuid': 'u-gh', 'type': 'github', 'project_id': 5, 'data': {'base_url': 'https://api.github.com'},
            'app': {'provider': 'github', 'client_id': 'c', 'client_secret': 's', 'refresh_optional': refresh_optional,
                    'token_endpoint': 'https://github.com/login/oauth/access_token', 'account_lookup': None}}


def test_github_oauth_app_token_without_refresh_is_saved_as_an_access_kind(sign_in):
    sign_in.rpc = Rpc(_github_target())
    result = _exchange().save_signed_in_login(5, sign_in.rpc.target, {'access_token': 'gho_x', 'login': 'octo'}, None)
    assert result == {'account': None, 'saved': True}
    saved = sign_in.rpc.saved[0]
    assert saved['fields'] == {'refresh_token': 'gho_x'} and saved['login_meta']['token_kind'] == 'access'


def test_a_refreshing_login_is_saved_as_before(sign_in):
    sign_in.rpc = Rpc(_github_target())
    _exchange().save_signed_in_login(5, sign_in.rpc.target, {'access_token': 'ghu', 'refresh_token': 'ghr', 'login': 'o'},
                                     None)
    saved = sign_in.rpc.saved[0]
    assert saved['fields'] == {'refresh_token': 'ghr'} and saved['login_meta'].get('token_kind') is None


def test_no_refresh_token_is_still_refused_where_the_provider_needs_one(sign_in):
    sign_in.rpc = Rpc(_github_target(refresh_optional=False))
    with pytest.raises(_exchange().SavedLoginRefused):
        _exchange().save_signed_in_login(5, sign_in.rpc.target, {'access_token': 'ghu', 'login': 'o'}, None)
    assert sign_in.rpc.saved == []
