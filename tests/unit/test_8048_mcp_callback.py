"""#8048: a run started over MCP takes no callback, also when the client sends one the tool does not list."""
import importlib.util
import pathlib
import sys
import types

import pytest
from pydantic import BaseModel

ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'plugins.elitea_core'
MCP = {'elitea.internal_mcp_request': True}
HOOK = 'https://example.com/hook'


@pytest.fixture(params=['predict', 'pipeline_run'])
def post(request, monkeypatch):
    def stub(name, **attrs):
        module = types.ModuleType(name)
        module.__path__ = []
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)

    def real(name):
        spec = importlib.util.spec_from_file_location(f'{PKG}.{name}', ROOT / (name.replace('.', '/') + '.py'))
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, spec.name, module)
        spec.loader.exec_module(module)
        return module

    def through(*_args, **_kwargs):
        return lambda handler: handler

    class Body(BaseModel):
        callback_url: str | None = None
        callback_headers: dict | None = None
        async_mode: bool = False
        return_chat_history: bool = False

    for name in ('plugins', PKG, f'{PKG}.api', f'{PKG}.api.v2', f'{PKG}.models', f'{PKG}.models.pd', f'{PKG}.utils'):
        stub(name)
    http = types.SimpleNamespace(args={}, data=b'')
    stub('flask', request=http)
    stub('pylon'); stub('pylon.core'); stub('pylon.core.tools', log=types.SimpleNamespace(exception=print))
    stub('tools', register_openapi=through, config=types.SimpleNamespace(ADMINISTRATION_MODE='a', DEFAULT_MODE='d'),
         auth=types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=through), current_user=lambda: {'id': 7}),
         api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, with_modes=lambda params: params,
                                         endpoint_metrics=lambda handler: handler))
    stub(f'{PKG}.models.pd.predict', ApplicationPredictRequest=Body, ApplicationPredictMcpRequest=Body)
    stub(f'{PKG}.models.pd.pipeline_run', PipelineRunMcpRequest=Body, PipelineRunRequest=Body)
    stub(f'{PKG}.utils.constants', PROMPT_LIB_MODE='prompt_lib')
    stub(f'{PKG}.utils.predict_utils', PredictPayloadError=type('PredictPayloadError', (Exception,), {}))
    stub(f'{PKG}.utils.exceptions', **{name: type(name, (Exception,), {}) for name in (
        'AdmissionDenied', 'PoolSaturationError', 'BudgetDoorClosedError', 'InputGuardrailBlockedError')})
    stub(f'{PKG}.utils.folder_access', require_folder_access=through, APPLICATION_ENTITY_TYPES=[])
    real('utils.mcp_versioning')
    api = real(f'api.v2.{request.param}').PromptLibAPI()
    started = []

    def run(**kwargs):
        started.append(kwargs)
        return {'task_id': 't1'}
    event = types.SimpleNamespace(clear=lambda: None, set=lambda: None)
    api.module = types.SimpleNamespace(do_predict=run, do_pipeline_run=run, callback_tasks={},
                                       not_starting_task_event=event)

    def _post(body, environ):
        http.json, http.environ = body, environ
        answer = api.post(3, 5) if request.param == 'predict' else api.post(3)
        return answer, started, api.module.callback_tasks
    return _post


def test_an_mcp_call_with_a_callback_starts_nothing(post):
    (body, code), started, callbacks = post({'callback_url': HOOK, 'callback_headers': {'a': 'b'}}, MCP)
    assert code == 400 and 'callback_url' in body['error']
    assert started == [] and callbacks == {}


@pytest.mark.parametrize('body', [{'async_mode': True}, {'async_mode': True, 'callback_url': None}])
def test_an_mcp_call_without_one_runs_in_the_background(post, body):
    answer, started, callbacks = post(body, MCP)
    assert answer == ({'task_id': 't1'}, 200) and callbacks == {}
    assert started[0]['predict_wait'] is False


def test_an_http_caller_keeps_the_callback(post):
    answer, started, callbacks = post({'callback_url': HOOK, 'callback_headers': {'a': 'b'}}, {})
    assert answer == ({'task_id': 't1'}, 200) and started[0]['predict_wait'] is False
    assert callbacks == {'t1': {'callback_url': HOOK, 'callback_headers': {'a': 'b'}}}
