"""#7988: a plain MCP with a configured Authorization header runs unattended, by the SDK's rule.

The cases mirror elitea-sdk tests/runtime/utils/test_6691_oauth_header_merge.py so the copy
in toolkit_meta cannot drift from the runtime without a failing test.
"""
import importlib.util
import pathlib

import pytest

_spec = importlib.util.spec_from_file_location(
    'toolkit_meta_7988', pathlib.Path(__file__).resolve().parents[3] / 'utils' / 'toolkit_meta.py')
_meta = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_meta)
has_configured_authorization = _meta.has_configured_authorization
mcp_runs_unattended = _meta.mcp_runs_unattended

URL = 'https://mcp.example.com/mcp'


@pytest.mark.parametrize('headers', [
    {'Authorization': 'Bearer real-token'},
    {'authorization': 'ghp_real'},  # bare token without a scheme
    {'AUTHORIZATION': 'Bearer {{secret.github_pat}}'},  # unresolved secret still counts as configured
    {'Authorization': '{{ secret.pat }}'},
    {'Authorization': 'Bearer x}{y'},
    '{"Authorization": "Bearer t"}',  # headers stored as a JSON string
])
def test_configured_authorization(headers):
    assert has_configured_authorization(headers) is True


@pytest.mark.parametrize('headers', [
    {'Authorization': ''}, {'Authorization': 'Bearer '}, {'Authorization': '  token '}, {'Authorization': 'bearer'},
    {'Authorization': None},
    {'Authorization': 'Bearer {github_token}'}, {'Authorization': '{token}'},  # unfilled prebuilt param
    {'X-Tenant': 't', 'X-Api-Key': 'k', 'Accept': 'application/json'},  # side headers only
    {}, None, '', 'not json', '["Authorization"]',
])
def test_not_configured_authorization(headers):
    assert has_configured_authorization(headers) is False


@pytest.mark.parametrize('settings,expected', [
    ({'url': URL, 'headers': {'Authorization': 'Bearer {{secret.pat}}'}}, True),  # PAT header
    ({'url': URL, 'headers': {'X-Tenant': 't'}}, True),  # side headers, no OAuth: unchanged
    ({'url': URL, 'headers': {'X-Tenant': 't'}, 'client_id': 'app'}, False),  # OAuth fields only
    ({'url': URL, 'headers': {'Authorization': 'Bearer {{secret.pat}}'}, 'client_id': 'app',
      'client_secret': 's', 'scopes': ['repo']}, True),  # OAuth fields plus a header: runtime uses the header
    ({'url': URL, 'headers': {'Authorization': 'Bearer '}, 'client_id': 'app'}, False),
    ({'url': URL, 'headers': {'Authorization': 'Bearer {token}'}, 'mcp_login_configuration': 'login'}, False),
])
def test_plain_mcp_follows_the_header_rule(settings, expected):
    assert mcp_runs_unattended('mcp', settings) is expected


def test_prebuilt_mcp_keeps_the_saved_login_rule():
    # OAuth for a prebuilt server can come from the admin config or a 401, so the header does not decide
    assert mcp_runs_unattended('mcp_github', {'url': URL, 'headers': {'Authorization': 'Bearer t'}}) is False
