"""#8053: a file an API tool returns reaches the MCP client as its original bytes.

The WSGI adapter is exercised for real (a fake WSGI app stands in for the platform API); the response is
assembled by the real tools/call handler.
"""
import base64
import hashlib
import importlib.util
import json
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
RAW = PLUGIN_ROOT / 'utils' / 'mcp_raw_file.py'

PNG = b'\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\xff\xfe\x80'          # not valid UTF-8
ZIP = b'PK\x03\x04\x14\x00\x00\x00\x08\x00\xff\xfe\xfd'
JSON_FORMATTED = b'{\n    "b": 1,\n    "a": [1,   2]\n}\n'              # JSON that json.dumps would reformat
UTF8 = 'Привіт, світ — ünïcode\n'.encode()
EMPTY = b''


@pytest.fixture()
def raw():
    spec = importlib.util.spec_from_file_location('mcp_raw_file_under_test', RAW)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _headers(name, mimetype):
    return [('Content-Type', mimetype), ('Content-Disposition', f'inline; filename="{name}"')]


@pytest.mark.parametrize('data,name,mimetype', [
    (PNG, 'logo.png', 'image/png'),
    (ZIP, 'bundle.zip', 'application/zip'),
    (EMPTY, 'empty.bin', 'application/octet-stream'),
])
def test_binary_files_round_trip_as_a_base64_resource(raw, data, name, mimetype):
    path = f'/api/v2/artifacts/artifacts/default/1/bucket/dir/{name}'
    assert raw.is_file_response(_headers(name, mimetype))
    file = raw.file_from_response(_headers(name, mimetype), data, path)
    text, resource = raw.to_content(file)
    assert base64.b64decode(resource.resource.blob) == data            # byte for byte
    assert resource.resource.mimeType == mimetype
    assert hashlib.sha256(data).hexdigest() in text.text
    assert f'{len(data)} bytes' in text.text


REAL_SEND_FILE_HEADERS = [      # what Flask's send_file sets, measured with Flask 3.1 (inline; filename=...)
    ('a.txt', 'text/plain'), ('a.md', 'text/markdown'), ('a.json', 'application/json'), ('a.csv', 'text/csv'),
    ('a.log', 'text/plain'), ('a.xml', 'application/xml'), ('a.py', 'text/x-python'), ('a.html', 'text/html'),
]


@pytest.mark.parametrize('name,mimetype', REAL_SEND_FILE_HEADERS)
def test_a_text_file_reaches_an_agent_as_one_plain_text_block(raw, name, mimetype):
    data = UTF8 if mimetype.startswith('text/') else JSON_FORMATTED
    file = raw.file_from_response(_headers(name, mimetype), data, f'/api/v2/artifacts/artifacts/default/1/b/{name}')
    content = raw.to_content(file)
    assert len(content) == 1 and content[0].type == 'text'
    assert content[0].text.encode() == data                        # original characters, nothing added, not parsed


def test_formatted_json_keeps_its_formatting_as_text(raw):
    file = raw.file_from_response(_headers('d.json', 'application/json'), JSON_FORMATTED, '/x/d.json')
    assert raw.to_content(file)[0].text == JSON_FORMATTED.decode()


@pytest.mark.parametrize('name,mimetype', [('a.yaml', 'application/octet-stream'), ('noext', 'application/octet-stream')])
def test_a_generic_type_is_binary_the_safe_side(raw, name, mimetype):
    file = raw.file_from_response(_headers(name, mimetype), b'a: 1\n', f'/x/{name}')
    assert [c.type for c in raw.to_content(file)] == ['text', 'resource']


def test_a_text_type_that_is_not_utf8_still_travels_as_bytes(raw):
    latin1 = 'caf\xe9'.encode('latin-1')
    file = raw.file_from_response(_headers('a.txt', 'text/plain'), latin1, '/x/a.txt')
    content = raw.to_content(file)
    assert [c.type for c in content] == ['text', 'resource']
    assert base64.b64decode(content[1].resource.blob) == latin1


def test_a_zero_byte_text_file_is_an_empty_text_block(raw):
    file = raw.file_from_response(_headers('e.txt', 'text/plain'), b'', '/x/e.txt')
    assert raw.to_content(file)[0].text == ''


def test_a_json_api_answer_is_not_a_file(raw):
    assert not raw.is_file_response([('Content-Type', 'application/json')])


def test_nested_key_with_spaces_and_unicode_keeps_its_name_and_uri(raw):
    path = '/api/v2/artifacts/artifacts/default/1/bucket/отчёт 2026/final report ü.zip'
    file = raw.file_from_response(_headers('x', 'application/zip'), b'PK\xff', path)
    assert file.name == 'final report ü.zip'
    _, resource = raw.to_content(file)
    assert str(resource.resource.uri).startswith('elitea-file:///')
    assert ' ' not in str(resource.resource.uri)                       # percent-encoded, still the same object


def test_a_file_above_the_limit_is_refused_not_truncated(raw):
    big = raw.RawFile(b'\0' * (raw.MAX_FILE_BYTES + 1), 'application/zip', 'big.zip', '/x/big.zip')
    message = raw.too_large_error(big)
    assert 'big.zip' in message and str(raw.MAX_FILE_BYTES) in message
    assert raw.too_large_error(raw.RawFile(b'\0' * raw.MAX_FILE_BYTES, 'a/b', 'ok', '/x/ok')) is None


def test_the_file_bytes_do_not_reach_a_log_line(raw):
    assert 'PNG' not in repr(raw.RawFile(PNG, 'image/png', 'logo.png', '/x/logo.png'))


# -- the adapter and the tools/call response, with the real mcp_service ------------------------------------

def _load_service(monkeypatch, app):
    """mcp_service.py loaded standalone, as in test_7214; only what the file path touches is real."""
    for name in ('plugins', 'plugins.elitea_core', 'plugins.elitea_core.utils'):
        mod = sys.modules.get(name) or types.ModuleType(name)
        mod.__path__ = []
        monkeypatch.setitem(sys.modules, name, mod)
    log = types.SimpleNamespace(**{k: (lambda *a, **kw: None) for k in ('info', 'warning', 'error', 'debug', 'exception')})
    monkeypatch.setitem(sys.modules, 'pylon', sys.modules.get('pylon') or types.ModuleType('pylon'))
    monkeypatch.setitem(sys.modules, 'pylon.core', sys.modules.get('pylon.core') or types.ModuleType('pylon.core'))
    monkeypatch.setitem(sys.modules, 'pylon.core.tools', types.SimpleNamespace(log=log))
    this = types.SimpleNamespace(module=types.SimpleNamespace(
        context=types.SimpleNamespace(app_router=types.SimpleNamespace(map={'/api/': app}))))
    monkeypatch.setitem(sys.modules, 'tools', types.SimpleNamespace(
        db=None, auth=types.SimpleNamespace(current_user=lambda: {'id': 1}), this=this,
        openapi_registry=types.SimpleNamespace(get_mcp_api_tools=lambda *a, **k: [],
                                               get_combined_spec=lambda full=True: {'paths': {}}),
        sanitize_property_name=lambda n: n))
    stubs = {
        'models.all': {'ApplicationVersion': type('AV', (), {})},
        'utils.application_tools': {'toolkits_listing': lambda **k: {'rows': []}},
        'utils.application_utils': {'list_applications_api': lambda *a, **k: {}},
        'utils.toolkit_meta': {'is_local_mcp': lambda m: False},
        'utils.toolkits_utils': {'get_listed_mcp_schemas': lambda *a, **k: {}, 'get_toolkit_schemas': lambda *a, **k: {},
                                 'schema_for_toolkit_row': lambda *a, **k: {}},
        'utils.exceptions': {'AdmissionDenied': type('AD', (Exception,), {}),
                             'InputGuardrailBlockedError': type('IG', (Exception,), {}),
                             'PoolSaturationError': type('PS', (Exception,), {})},
        'utils.internal_tools': {'MCP_CURRENT_PROJECT_SUFFIXES': set(), 'MCP_PROJECT_SCOPED_SUFFIXES': ()},
        'utils.mcp_session': {'SseSession': type('S', (), {})},
        'utils.mcp_versioning': {'INTERNAL_MCP_ENVIRON_KEY': 'elitea.internal_mcp_request'},
        'utils.pipeline_execution': {'TriggerType': types.SimpleNamespace(MCP='mcp', API='api')},
    }
    for suffix, attrs in stubs.items():
        mod = types.ModuleType(f'plugins.elitea_core.{suffix}')
        mod.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, mod.__name__, mod)
    for name, path in (('plugins.elitea_core.utils.mcp_raw_file', RAW),
                       ('plugins.elitea_core.utils.mcp_service', PLUGIN_ROOT / 'utils' / 'mcp_service.py')):
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
    return module


def _wsgi_app(status, headers, body):
    def app(environ, start_response):
        start_response(status, headers)
        return [body]
    return app


@pytest.mark.parametrize('data,name,mimetype', [
    (PNG, 'logo.png', 'image/png'), (ZIP, 'bundle.zip', 'application/zip'),
    (JSON_FORMATTED, 'data.json', 'application/json'), (EMPTY, 'empty.bin', 'application/octet-stream'),
])
def test_the_adapter_keeps_the_bytes_of_a_file_response(monkeypatch, data, name, mimetype):
    svc = _load_service(monkeypatch, _wsgi_app('200 OK', _headers(name, mimetype), data))
    status, body = svc.McpApiToolExecutor._execute_wsgi_request({'PATH_INFO': f'/api/v2/a/b/{name}'})
    parsed = svc.McpApiToolExecutor._parse_response(status, body)
    assert parsed['result'].data == data


def test_an_ordinary_json_answer_is_still_parsed(monkeypatch):
    svc = _load_service(monkeypatch, _wsgi_app('200 OK', [('Content-Type', 'application/json')], b'{"rows": [1]}'))
    status, body = svc.McpApiToolExecutor._execute_wsgi_request({'PATH_INFO': '/api/v2/x'})
    assert svc.McpApiToolExecutor._parse_response(status, body) == {'result': {'rows': [1]}}


def test_an_error_response_with_a_disposition_header_stays_text(monkeypatch):
    svc = _load_service(monkeypatch, _wsgi_app('400 Bad Request', _headers('x', 'application/json'), b'{"error": "File was not found"}'))
    status, body = svc.McpApiToolExecutor._execute_wsgi_request({'PATH_INFO': '/api/v2/x'})
    assert svc.McpApiToolExecutor._parse_response(status, body) == {'error': 'File was not found'}


def test_text_types_are_defined_once_and_application_csv_is_text():
    src = RAW.read_text()
    assert src.count('TEXT_TYPES = (') == 1 and src.count('def is_text_type') == 1


def test_application_csv_is_text(raw):
    assert raw.is_text_type('application/csv')


def test_a_binary_file_under_a_run_token_is_a_readable_refusal_not_a_crash(monkeypatch):
    svc = _load_service(monkeypatch, _wsgi_app('200 OK', _headers('logo.png', 'image/png'), PNG))
    svc._run_token_claims = lambda: {'uid': 1}
    status, body = svc.McpApiToolExecutor._execute_wsgi_request({'PATH_INFO': '/api/v2/x/logo.png'})
    assert status == 415 and 'binary' in body
    assert svc.McpApiToolExecutor._parse_response(status, body)['error'].startswith('This file is binary')


def test_a_non_utf8_answer_that_is_not_a_file_still_raises_as_before(monkeypatch):
    svc = _load_service(monkeypatch, _wsgi_app('200 OK', [('Content-Type', 'application/json')], b'\xff\xfe'))
    svc._run_token_claims = lambda: {'uid': 1}
    with pytest.raises(UnicodeDecodeError):
        svc.McpApiToolExecutor._execute_wsgi_request({'PATH_INFO': '/api/v2/x'})


def test_under_a_run_token_a_file_takes_the_text_path_so_it_is_redacted(monkeypatch):
    svc = _load_service(monkeypatch, _wsgi_app('200 OK', _headers('d.json', 'application/json'), b'{"a": 1}'))
    svc._run_token_claims = lambda: {'uid': 1}
    status, body = svc.McpApiToolExecutor._execute_wsgi_request({'PATH_INFO': '/api/v2/x/d.json'})
    assert body == '{"a": 1}'                                     # str: redact_for_run reads it as JSON, as before


def test_tools_call_returns_a_text_file_as_one_text_block(monkeypatch):
    svc = _load_service(monkeypatch, _wsgi_app('200 OK', _headers('n.txt', 'text/plain'), UTF8))
    dispatched = []
    service = svc.McpService.__new__(svc.McpService)
    service.session = types.SimpleNamespace(project_id=1, tags=[], entity_category=None, scope_project_id=None,
                                            dispatch_message=dispatched.append)
    service._McpService__get_exposed_version_by_tool_name = lambda n: None
    service._McpService__is_dispatched_to_agent_first = lambda e: False
    service._McpService__get_toolkit_by_name = lambda n: None
    service._McpService__get_api_tool_by_name = lambda n: {'method': 'get', 'path': '/api/v2/a/b/n.txt', 'parameters': [], 'label': 'dl'}
    service._McpService__session_default_path_params = lambda: {}
    service._McpService__session_scoped_path_params = lambda: {}
    svc.McpApiToolExecutor._build_wsgi_environ = staticmethod(lambda m, u, *_: {'PATH_INFO': u})
    service._McpService__handle_call_tool_request(types.SimpleNamespace(id=1, params=types.SimpleNamespace(name='dl', arguments={})))
    result = json.loads(dispatched[0])['result']
    assert result['isError'] is False
    assert [c['type'] for c in result['content']] == ['text']
    assert result['content'][0]['text'].encode() == UTF8


def test_tools_call_returns_the_resource_and_marks_no_error(monkeypatch):
    svc = _load_service(monkeypatch, _wsgi_app('200 OK', _headers('logo.png', 'image/png'), PNG))
    dispatched = []
    service = svc.McpService.__new__(svc.McpService)
    service.session = types.SimpleNamespace(project_id=1, tags=[], entity_category=None, scope_project_id=None,
                                            dispatch_message=dispatched.append)
    service._McpService__get_exposed_version_by_tool_name = lambda n: None
    service._McpService__is_dispatched_to_agent_first = lambda e: False
    service._McpService__get_toolkit_by_name = lambda n: None
    service._McpService__get_api_tool_by_name = lambda n: {'method': 'get', 'path': '/api/v2/a/b/logo.png', 'parameters': [], 'label': 'dl'}
    service._McpService__session_default_path_params = lambda: {}
    service._McpService__session_scoped_path_params = lambda: {}
    svc.McpApiToolExecutor._build_wsgi_environ = staticmethod(lambda m, u, *_: {'PATH_INFO': u})
    request = types.SimpleNamespace(id=1, params=types.SimpleNamespace(name='dl', arguments={}))
    service._McpService__handle_call_tool_request(request)
    result = json.loads(dispatched[0])['result']
    assert result['isError'] is False
    kinds = [c['type'] for c in result['content']]
    assert kinds == ['text', 'resource']
    assert base64.b64decode(result['content'][1]['resource']['blob']) == PNG


# -- what a skill file write sends ------------------------------------------------------------------------

SKILL_FILE_TOOL = {
    'method': 'put', 'label': 'put_file', 'path': '/api/v2/elitea_core/skill_file/{version_id}/{path}',
    'parameters': [{'name': 'version_id', 'in': 'path'}, {'name': 'path', 'in': 'path'}],
    'args_schema': {'properties': {'content': {'type': 'string'}, 'data': {'type': 'object'}}},
}


def _sent(monkeypatch, arguments):
    seen = {}

    def app(environ, start_response):
        seen.update(path=environ['PATH_INFO'], body=json.loads(environ['wsgi.input'].read()))
        start_response('200 OK', [('Content-Type', 'application/json')])
        return [b'{}']
    svc = _load_service(monkeypatch, app)
    monkeypatch.setitem(sys.modules, 'flask', types.SimpleNamespace(
        g=types.SimpleNamespace(), request=types.SimpleNamespace(headers={}, cookies={})))
    svc._run_token_claims = lambda: None
    svc._record_audit_only_material = lambda *_args: None
    return svc.McpApiToolExecutor.execute(SKILL_FILE_TOOL, arguments), seen


def test_a_skill_file_in_a_folder_is_reached(monkeypatch):
    result, seen = _sent(monkeypatch, {'version_id': 7, 'path': 'references/guide.md', 'content': 'x'})
    assert 'error' not in result
    assert seen['path'] == '/api/v2/elitea_core/skill_file/7/references/guide.md'


@pytest.mark.parametrize('path', ['../8/secret.md', 'a/../../b', 'a//b', '/a', 'a\\b', 'a?x=1'])
def test_a_path_that_leaves_its_place_is_still_refused(monkeypatch, path):
    result, seen = _sent(monkeypatch, {'version_id': 7, 'path': path, 'content': 'x'})
    assert 'plain path segment' in result['error'] and not seen


def test_the_text_of_a_json_file_stays_text_and_an_object_sent_as_text_is_still_decoded(monkeypatch):
    _result, seen = _sent(monkeypatch, {
        'version_id': 7, 'path': 'data.json', 'content': '{"a": [1]}', 'data': '{"b": 2}'})
    assert seen['body'] == {'content': '{"a": [1]}', 'data': {'b': 2}}


def test_a_write_with_only_path_arguments_still_sends_a_json_body(monkeypatch):
    result, seen = _sent(monkeypatch, {'version_id': 7, 'path': 'a.md'})
    assert 'error' not in result and seen['body'] == {}
