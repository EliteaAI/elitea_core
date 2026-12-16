"""EL-7889: Configure pipeline node with AI asks for its answer through the structured path.

The endpoint loads into a synthetic package (pattern of test_7011_generate_schedule_draft_api.py). The request and
response models and draft_llm_utils are real; prompt assembly and the node-type list are stubbed.
"""
import importlib.util
import json
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'cfgnodepkg_7889_test'
PROJECT = 2
# Today's answer shape: the node fields sit flat beside ``summary``
FLAT_ANSWER = {'summary': 'Summarizes the issues.', 'input': ['issues'], 'output': ['summary'],
               'transition': 'END'}


class _Request:
    json = None


class _Handler:
    def __init__(self, result):
        self.calls, self._result = [], result

    def predict_sio_llm(self, **kwargs):
        self.calls.append(kwargs)
        return self._result


def _answer(text):
    return {'result': {'chat_history': [{'role': 'assistant', 'content': text}]}}


def _load_real(name, relative_path):
    spec = importlib.util.spec_from_file_location(f'{PKG}.{name}', PLUGIN_ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[f'{PKG}.{name}'] = module
    spec.loader.exec_module(module)
    return module


def _module(name, **attrs):
    module = types.ModuleType(name)
    module.__dict__.update(attrs)
    sys.modules[name] = module
    return module


@pytest.fixture
def endpoint():
    saved = {name: sys.modules.get(name) for name in ('flask', 'tools', 'pylon', 'pylon.core', 'pylon.core.tools')}
    for pkg_name, path in (('', None), ('.api', None), ('.api.v2', None), ('.models', None), ('.utils', None),
                           ('.models.pd', PLUGIN_ROOT / 'models' / 'pd')):
        _module(PKG + pkg_name).__path__ = [str(path)] if path else []

    _module('flask', request=_Request)
    log = types.SimpleNamespace(**{k: (lambda *a, **kw: None) for k in ('debug', 'info', 'warning', 'exception')})
    core_tools = _module('pylon.core.tools', log=log)
    _module('pylon.core', tools=core_tools)
    _module('pylon', core=sys.modules['pylon.core'])

    class _Rpc:
        def timeout(self, _seconds):
            return self

        def configurations_get_default_model(self, project_id, section='llm'):
            return {'model_name': 'gpt-5-mini'}

    _module('tools',
            api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, with_modes=lambda p: p,
                                            endpoint_metrics=lambda func: func),
            config=types.SimpleNamespace(ADMINISTRATION_MODE='administration', DEFAULT_MODE='default'),
            auth=types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=lambda spec: (lambda f: f)),
                                       current_user=lambda: {'id': 7}),
            register_openapi=lambda *a, **k: (lambda func: func),
            rpc_tools=types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(rpc=_Rpc())))
    _module(f'{PKG}.utils.constants', PROMPT_LIB_MODE='prompt_lib')
    _module(f'{PKG}.utils.exceptions', PoolSaturationError=type('PoolSaturationError', (Exception,), {}))
    _module(f'{PKG}.utils.predict_utils', PredictPayloadError=type('PredictPayloadError', (Exception,), {}))
    _module(f'{PKG}.utils.service_prompt_utils', get_service_prompt=lambda key: 'Configure the node.')
    _module(f'{PKG}.utils.utils', get_public_project_id=lambda: 1,
            extract_json_from_text=lambda text: text[text.find('{'):text.rfind('}') + 1] or text)
    _module(f'{PKG}.utils.pipeline_prompt_utils',
            build_node_configure_system_prompt=lambda template, reference, **kw: template)
    _module(f'{PKG}.utils.pipeline_validator', KNOWN_NODE_TYPES=frozenset({'llm'}))
    _load_real('models.pd.predict_llm', 'models/pd/predict_llm.py')
    _load_real('models.pd.configure_node', 'models/pd/configure_node.py')
    _load_real('utils.error_text', 'utils/error_text.py')
    _load_real('utils.draft_llm_utils', 'utils/draft_llm_utils.py')
    yield _load_real('api.v2.configure_pipeline_node', 'api/v2/configure_pipeline_node.py')
    for name in list(sys.modules):
        if name.startswith(PKG):
            del sys.modules[name]
    for name, mod in saved.items():
        if mod is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = mod


def _post(module, result):
    module.request.json = {'node_type': 'llm', 'user_description': 'summarize the issues'}
    handler = module.PromptLibAPI()
    handler.module = _Handler(result)
    payload, status = handler.post(PROJECT)
    return payload, status, handler.module


def test_el_7889_output_schema_is_an_open_object(endpoint):
    """No declared field: the SDK then treats the schema as open and never sends it through Anthropic's
    ``json_schema``, which would force ``additionalProperties: false`` and drop the flat node fields."""
    from jsonschema import Draft202012Validator

    payload, status, model = _post(endpoint, _answer(json.dumps(FLAT_ANSWER)))

    assert status == 200, payload
    schema = model.calls[0]['output_schema']
    assert schema['type'] == 'object' and not schema.get('properties')
    assert schema.get('additionalProperties') is True
    assert not schema.get('required')
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(FLAT_ANSWER)


def test_el_7889_summary_stays_optional(endpoint):
    answer = {k: v for k, v in FLAT_ANSWER.items() if k != 'summary'}
    payload, status, _model = _post(endpoint, _answer(json.dumps(answer)))

    assert status == 200
    assert payload['summary'] == 'Configured llm node.'


def test_el_7889_the_flat_answer_is_split_as_today(endpoint):
    payload, status, _model = _post(endpoint, _answer(json.dumps(FLAT_ANSWER)))

    assert status == 200
    assert payload == {'summary': 'Summarizes the issues.',
                       'node_config': {'input': ['issues'], 'output': ['summary'], 'transition': 'END'}}


def test_el_7889_prose_after_the_retries_keeps_todays_422(endpoint):
    payload, status, _model = _post(endpoint, _answer('Here is how I would configure it.'))

    assert status == 422
    assert payload['error'] == 'LLM returned unparseable output.'
