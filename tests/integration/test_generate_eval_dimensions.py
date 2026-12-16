"""Integration tests for the AI eval-dimension-generation endpoint.

Mirrors ``generate_application_draft.py``'s "Build with AI" contract: one LLM call producing a
JSON draft, validated and returned — nothing persisted. These tests pin the wire shape and the
same error-mapping (400/404/422/500/503) the agent-draft endpoint already has, since the new
endpoint deliberately copies that pipeline.

The handler is loaded into a synthetic package so its relative imports resolve against fakes;
the point is the request/response contract and error handling, not real LLM output.
"""
import importlib.util
import json
import pathlib
import re
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]

PKG = 'evalpkg_generate_dimensions_test'


class _PredictPayloadError(Exception):
    pass


class _PoolSaturationError(Exception):
    def __init__(self, pool='eval', retry_after=5):
        self.pool = pool
        self.retry_after = retry_after
        super().__init__(f"Pool '{pool}' saturated")


def _extract_json_from_text(text):
    match = re.search(r"```(?:json)?\s*(\{.*\})\s*```", text, re.DOTALL)
    if match:
        return match.group(1)
    start = text.find("{")
    end = text.rfind("}") + 1
    if start != -1 and end > start:
        return text[start:end]
    return text


class _Request:
    json = {}


class _Handler:
    """Stand-in for the flask-app-injected ``self.module`` on APIModeHandler."""

    def __init__(self, predict_result=None, predict_exc=None):
        self.calls = []
        self._result = predict_result
        self._exc = predict_exc

    def predict_sio_llm(self, **kwargs):
        self.calls.append(kwargs)
        if self._exc:
            raise self._exc
        return self._result


def _thinking_result(text):
    return {'result': {'thinking_steps': [{'text': text}]}}


def _continued_result(answer):
    """A run the SDK continued: the merged answer in chat_history, fragments in the trace."""
    return {'result': {
        'chat_history': [{'role': 'assistant', 'content': answer}],
        'thinking_steps': [
            {'text': '...fragment, no JSON here', 'generation_info': {'finish_reason': 'length'}},
            {'text': '...tail fragment', 'generation_info': {'finish_reason': 'stop'}},
        ],
    }}


def _install_package():
    pkg = types.ModuleType(PKG)
    pkg.__path__ = []
    api_pkg = types.ModuleType(f'{PKG}.api')
    api_pkg.__path__ = []
    v2_pkg = types.ModuleType(f'{PKG}.api.v2')
    v2_pkg.__path__ = [str(PLUGIN_ROOT / 'api' / 'v2')]
    models_pkg = types.ModuleType(f'{PKG}.models')
    models_pkg.__path__ = []
    pd_pkg = types.ModuleType(f'{PKG}.models.pd')
    pd_pkg.__path__ = [str(PLUGIN_ROOT / 'models' / 'pd')]
    utils_pkg = types.ModuleType(f'{PKG}.utils')
    utils_pkg.__path__ = []

    # ORM vocab stub — same lightweight sibling pattern as test_evaluation_dataset_models.py
    vocab = types.ModuleType(f'{PKG}.models.evaluation')

    class EvalTier:
        platform = 'platform'; project = 'project'; agent_adhoc = 'agent_adhoc'

    class EvalEngine:
        ai = 'ai'; human = 'human'; code = 'code'

    class EvalScaleType:
        binary = 'binary'; ordinal = 'ordinal'; continuous = 'continuous'

    class EvalPolarity:
        higher_better = 'higher_better'; lower_better = 'lower_better'

    class EvalCaseSource:
        manual = 'manual'; import_ = 'import'; conversation = 'conversation'

    class EvalRunTrigger:
        offline_batch = 'offline_batch'; on_demand = 'on_demand'

    vocab.EvalTier = EvalTier
    vocab.EvalEngine = EvalEngine
    vocab.EvalScaleType = EvalScaleType
    vocab.EvalPolarity = EvalPolarity
    vocab.EvalCaseSource = EvalCaseSource
    vocab.EvalRunTrigger = EvalRunTrigger

    predict_llm = types.ModuleType(f'{PKG}.models.pd.predict_llm')

    from pydantic import BaseModel as _BaseModel
    from typing import Optional as _Optional

    class LLMSettingsRequest(_BaseModel):
        # Mirrors models/pd/predict_llm.py — the defaults are the point: they arrive whether or
        # not the caller asked for them
        model_name: _Optional[str] = None
        model_project_id: _Optional[int] = None
        temperature: _Optional[float] = 0.7
        max_tokens: _Optional[int] = 2048

    predict_llm.LLMSettingsRequest = LLMSettingsRequest

    class _ServicePromptTemplateError(Exception):
        pass

    generate_app_utils = types.ModuleType(f'{PKG}.utils.generate_application_utils')
    generate_app_utils.fetch_application_instructions = lambda *a, **k: {
        'application_name': 'Support Bot', 'version_id': 1, 'instructions': 'Answer support tickets politely.',
    }
    # Records its kwargs so tests can assert on what the endpoint resolved (notably
    # existing_dimension_names); the real builder is unit-tested in
    # unit/test_eval_dimensions_prompt.py.
    def _build_prompt(template, **kw):
        generate_app_utils.last_build_kwargs = kw
        return template.format(
            application_name=kw.get('application_name', ''),
            instructions=kw.get('instructions', ''),
        )

    generate_app_utils.last_build_kwargs = None
    generate_app_utils.build_eval_dimensions_system_prompt = _build_prompt
    generate_app_utils.ServicePromptTemplateError = _ServicePromptTemplateError

    service_prompt_utils = types.ModuleType(f'{PKG}.utils.service_prompt_utils')
    service_prompt_utils.get_service_prompt = lambda key: 'generate dimensions for {application_name}: {instructions}'

    eval_library_utils = types.ModuleType(f'{PKG}.utils.evaluation_library_utils')
    # Non-empty and spanning both writable tiers: the endpoint must forward names from
    # agent_adhoc too, since (tier, name) is project-wide for either tier.
    _Dim = type('Dim', (), {})

    def _dim(name, tier):
        d = _Dim()
        d.name = name
        d.tier = tier
        return d

    eval_library_utils.list_dimensions = lambda *a, **k: [
        _dim('Politeness', 'project'),
        _dim('Groundedness', 'agent_adhoc'),
    ]

    predict_utils = types.ModuleType(f'{PKG}.utils.predict_utils')
    predict_utils.PredictPayloadError = _PredictPayloadError

    exceptions = types.ModuleType(f'{PKG}.utils.exceptions')
    exceptions.PoolSaturationError = _PoolSaturationError

    utils_utils = types.ModuleType(f'{PKG}.utils.utils')
    utils_utils.extract_json_from_text = _extract_json_from_text
    utils_utils.get_public_project_id = lambda: 1

    constants = types.ModuleType(f'{PKG}.utils.constants')
    constants.PROMPT_LIB_MODE = 'prompt_lib'

    flask = types.ModuleType('flask')
    flask.request = _Request

    pylon_core_tools = types.ModuleType('pylon.core.tools')
    pylon_core_tools.log = types.SimpleNamespace(
        debug=lambda *a, **k: None, warning=lambda *a, **k: None,
        exception=lambda *a, **k: None, info=lambda *a, **k: None)
    pylon_core = types.ModuleType('pylon.core')
    pylon_core.tools = pylon_core_tools
    pylon = types.ModuleType('pylon')
    pylon.core = pylon_core

    default_model = {'model_name': 'gpt-5-mini'}

    class _RpcCaller:
        def timeout(self, _):
            return self

        def configurations_get_default_model(self, project_id, section='llm'):
            return dict(default_model)

        def configurations_get_available_models(self, project_id, section='llm', include_shared=True):
            return {(project_id, default_model['model_name']): {}}

        def configurations_get_configuration_model(self, project_id, model_name):
            return {}

    class _RpcMixin:
        rpc = _RpcCaller()

    rpc_tools = types.SimpleNamespace(RpcMixin=_RpcMixin)

    class _ApiTools:
        class APIModeHandler:
            pass

        class APIBase:
            pass

        @staticmethod
        def with_modes(params):
            return params

        @staticmethod
        def endpoint_metrics(func):
            return func

    tools = types.ModuleType('tools')
    tools.api_tools = _ApiTools()
    tools.config = types.SimpleNamespace(ADMINISTRATION_MODE='administration', DEFAULT_MODE='default')
    tools.auth = types.SimpleNamespace(
        decorators=types.SimpleNamespace(check_api=lambda *a, **k: (lambda f: f)),
        current_user=lambda: {'id': 7},
    )
    tools.register_openapi = lambda *a, **k: (lambda f: f)
    tools.rpc_tools = rpc_tools

    for name, mod in {
        PKG: pkg,
        f'{PKG}.api': api_pkg,
        f'{PKG}.api.v2': v2_pkg,
        f'{PKG}.models': models_pkg,
        f'{PKG}.models.pd': pd_pkg,
        f'{PKG}.models.evaluation': vocab,
        f'{PKG}.models.pd.predict_llm': predict_llm,
        f'{PKG}.utils': utils_pkg,
        f'{PKG}.utils.generate_application_utils': generate_app_utils,
        f'{PKG}.utils.service_prompt_utils': service_prompt_utils,
        f'{PKG}.utils.evaluation_library_utils': eval_library_utils,
        f'{PKG}.utils.predict_utils': predict_utils,
        f'{PKG}.utils.exceptions': exceptions,
        f'{PKG}.utils.utils': utils_utils,
        f'{PKG}.utils.constants': constants,
        # pd/evaluation.py imports the expected_trajectory normalizer; the conftest registered it.
        f'{PKG}.utils.evaluation_expected_trajectory':
            sys.modules['plugins.elitea_core.utils.evaluation_expected_trajectory'],
        'flask': flask,
        'pylon': pylon,
        'pylon.core': pylon_core,
        'pylon.core.tools': pylon_core_tools,
        'tools': tools,
    }.items():
        sys.modules[name] = mod

    # Loaded for real (no relative imports of their own) — draft_llm_utils owns this endpoint's
    # failure reporting, eval_draft_target_utils what the caller gets back as a target
    for util_name in ('error_text', 'draft_llm_utils', 'eval_draft_target_utils'):
        full_util = f'{PKG}.utils.{util_name}'
        util_spec = importlib.util.spec_from_file_location(
            full_util, PLUGIN_ROOT / 'utils' / f'{util_name}.py')
        util_module = importlib.util.module_from_spec(util_spec)
        sys.modules[full_util] = util_module
        util_spec.loader.exec_module(util_module)

    full = f'{PKG}.api.v2.generate_eval_dimensions'
    spec = importlib.util.spec_from_file_location(
        full, PLUGIN_ROOT / 'api' / 'v2' / 'generate_eval_dimensions.py')
    module = importlib.util.module_from_spec(spec)
    sys.modules[full] = module
    spec.loader.exec_module(module)
    return module, generate_app_utils, service_prompt_utils, default_model


@pytest.fixture
def api():
    saved = {name: sys.modules.get(name) for name in ('flask', 'tools', 'pylon')}
    module, generate_app_utils, service_prompt_utils, default_model = _install_package()
    yield module, generate_app_utils, service_prompt_utils, default_model, _Request
    for name in list(sys.modules):
        if name.startswith(PKG):
            del sys.modules[name]
    for name, mod in saved.items():
        if mod is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = mod


_VALID_DRAFT = {
    'dimensions': [
        {
            'name': 'Politeness',
            'description': 'Response stays courteous and professional.',
            'evidence_scope': {'input': True, 'output': True},
            'weight': 1.0,
        },
    ]
}


def test_happy_path_returns_validated_draft(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(_VALID_DRAFT)))

    payload, status = handler.post(1)

    assert status == 200
    assert payload['version_id'] == 1
    assert payload['dimensions'][0]['name'] == 'Politeness'
    assert payload['dimensions'][0]['tier'] == 'agent_adhoc'
    assert payload['dimensions'][0]['evidence_scope'] == {'input': True, 'output': True}
    assert handler.module.calls[0]['data']['project_id'] == 1


def test_missing_application_returns_404(api):
    module, *_rest = api
    module.fetch_application_instructions = lambda *a, **k: None
    module.request.json = {'application_id': 999}
    handler = module.PromptLibAPI()
    handler.module = _Handler()

    payload, status = handler.post(1)

    assert status == 404
    assert 'not found' in payload['error']


def test_unconfigured_service_prompt_returns_500(api):
    module, *_rest = api
    module.get_service_prompt = lambda key: ''
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler()

    payload, status = handler.post(1)

    assert status == 500
    assert 'not configured' in payload['error']


def test_no_default_model_configured_returns_400(api):
    module, _generate_app_utils, _service_prompt_utils, default_model, _Request = api
    default_model.clear()
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler()

    payload, status = handler.post(1)

    assert status == 400
    assert 'default LLM model' in payload['error']


def test_predict_payload_error_returns_400(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_exc=_PredictPayloadError('bad payload'))

    payload, status = handler.post(1)

    assert status == 400
    assert payload['error'] == 'bad payload'


def test_pool_saturation_returns_503(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_exc=_PoolSaturationError(pool='eval_runs', retry_after=9))

    payload, status = handler.post(1)

    assert status == 503
    assert payload['retry_after'] == 9


def test_empty_llm_response_returns_500(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(''))

    payload, status = handler.post(1)

    assert status == 500
    assert 'empty response' in payload['error']


def test_unknown_model_is_rejected_before_the_llm_call(api):
    module, *_rest = api
    module.request.json = {'application_id': 1, 'llm_settings': {'model_name': 'nonexistent-xyz'}}
    handler = module.PromptLibAPI()
    handler.module = _Handler()

    payload, status = handler.post(1)

    assert status == 400
    assert 'nonexistent-xyz' in payload['error']
    assert handler.module.calls == []


def test_worker_failure_reports_the_real_reason(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result={'result': {
        'chat_history': [],
        'error': 'Traceback (most recent call last):\nBadRequestError: no such model',
        'human_readable': 'An unexpected error occurred while processing your request',
    }})

    payload, status = handler.post(1)

    assert status == 500
    assert 'An unexpected error occurred' in payload['error']
    assert 'BadRequestError: no such model' in payload['error']


def test_caller_supplied_model_gets_the_full_token_budget(api):
    """The pydantic defaults (2048 / 0.7) are wrong for a multi-dimension JSON-only draft."""
    module, _generate_app_utils, _service_prompt_utils, default_model, _Request = api
    module.request.json = {
        'application_id': 1,
        'llm_settings': {'model_name': default_model['model_name']},
    }
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(_VALID_DRAFT)))

    _payload, _status = handler.post(1)

    sent = handler.module.calls[0]['data']['llm_settings']
    assert sent['max_tokens'] == 4096
    assert sent['temperature'] == 0.3


def test_explicit_llm_settings_values_are_respected(api):
    module, _generate_app_utils, _service_prompt_utils, default_model, _Request = api
    module.request.json = {
        'application_id': 1,
        'llm_settings': {'model_name': default_model['model_name'], 'temperature': 0.9, 'max_tokens': 512},
    }
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(_VALID_DRAFT)))

    _payload, _status = handler.post(1)

    sent = handler.module.calls[0]['data']['llm_settings']
    assert sent['max_tokens'] == 512
    assert sent['temperature'] == 0.9


def test_default_model_path_also_pins_the_deterministic_temperature(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(_VALID_DRAFT)))

    _payload, _status = handler.post(1)

    assert handler.module.calls[0]['data']['llm_settings']['temperature'] == 0.3


def test_truncated_json_returns_422_with_truncation_hint(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    truncated = json.dumps(_VALID_DRAFT)[:-5]  # cut off the closing braces
    handler.module = _Handler(predict_result=_thinking_result(truncated))

    payload, status = handler.post(1)

    assert status == 422
    assert 'truncated' in payload['error']


def test_schema_invalid_draft_returns_422(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    bad_draft = {'dimensions': [{'name': 'Politeness', 'weight': -1}]}  # weight must be >= 0
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(bad_draft)))

    payload, status = handler.post(1)

    assert status == 422
    assert payload['error'] == 'Generated draft failed validation'


def test_duplicate_names_in_draft_returns_422(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    dupe_draft = {
        'dimensions': [
            {'name': 'Politeness', 'description': 'x', 'evidence_scope': {'output': True}, 'weight': 1.0},
            {'name': 'politeness', 'description': 'y', 'evidence_scope': {'output': True}, 'weight': 1.0},
        ]
    }
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(dupe_draft)))

    payload, status = handler.post(1)

    assert status == 422
    assert payload['error'] == 'Generated draft failed validation'


def test_default_tier_is_agent_adhoc(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(_VALID_DRAFT)))

    payload, status = handler.post(1)

    assert status == 200
    assert payload['dimensions'][0]['tier'] == 'agent_adhoc'


def test_agent_adhoc_drafts_are_stamped_with_the_requested_agent(api):
    """agent_id is server-owned, like version_id.

    Drafts default to tier=agent_adhoc, which *requires* agent_id — but the LLM is never told
    the agent's ID and must not be trusted with it. Without the server stamping it, every single
    generation fails validation. A model-invented value is overwritten, not merged.
    """
    module, *_rest = api
    module.request.json = {'application_id': 42}
    handler = module.PromptLibAPI()
    draft = {'dimensions': [dict(_VALID_DRAFT['dimensions'][0], agent_id=999)]}
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(draft)))

    payload, status = handler.post(1)

    assert status == 200
    assert payload['dimensions'][0]['agent_id'] == 42


def test_project_tier_draft_carries_no_agent_id(api):
    """The mirror constraint: agent_id must *not* be set unless tier is agent_adhoc, so an item
    the model promoted to the shared project library cannot keep a stale agent scope."""
    module, *_rest = api
    module.request.json = {'application_id': 42}
    handler = module.PromptLibAPI()
    draft = {'dimensions': [
        dict(_VALID_DRAFT['dimensions'][0], tier='project', agent_id=999),
    ]}
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(draft)))

    payload, status = handler.post(1)

    assert status == 200
    assert payload['dimensions'][0]['tier'] == 'project'
    assert payload['dimensions'][0]['agent_id'] is None


def _post_single_draft(api, **fields):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    draft = {'dimensions': [dict(_VALID_DRAFT['dimensions'][0], **fields)]}
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(draft)))
    return handler.post(1)


def test_proposed_target_reaches_both_the_dimension_and_the_binding(api):
    payload, status = _post_single_draft(api, default_target=80, default_target_operator='>=')

    assert status == 200
    dim = payload['dimensions'][0]
    assert (dim['default_target'], dim['default_target_operator']) == (80.0, '>=')
    assert (dim['target'], dim['target_operator']) == (80.0, '>=')


def test_out_of_scale_target_is_dropped_not_rejected(api):
    """A percentage on a 1-5 scale must not cost the user the whole generation."""
    payload, status = _post_single_draft(
        api, scale_type='ordinal', scale_min=1, scale_max=5,
        default_target=80, default_target_operator='>=', target=80, target_operator='>=',
    )

    assert status == 200
    dim = payload['dimensions'][0]
    assert dim['default_target'] is None and dim['default_target_operator'] is None
    assert dim['target'] is None and dim['target_operator'] is None


def test_operator_outside_the_backend_set_is_dropped_not_rejected(api):
    """Without the sanitizer an operator like '≥' fails model validation → 422 for the whole draft."""
    payload, status = _post_single_draft(api, default_target=80, default_target_operator='≥')

    assert status == 200
    assert payload['dimensions'][0]['default_target'] is None


def test_validation_failure_payload_is_json_serializable(api):
    """A 422 must survive flask's JSON encoder.

    ``ValidationError.errors()`` defaults to embedding the raised exception object under
    ``ctx``, which json.dumps cannot encode — so the intended 422 died in the serializer and the
    caller saw an opaque 500. Only validators that raise ValueError (i.e. model_validator, not
    field constraints) populate ctx, so this uses the duplicate-name check to reproduce it.
    """
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    dupe_draft = {'dimensions': [
        {'name': 'Politeness', 'description': 'x', 'evidence_scope': {'output': True}, 'weight': 1.0},
        {'name': 'politeness', 'description': 'y', 'evidence_scope': {'output': True}, 'weight': 1.0},
    ]}
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(dupe_draft)))

    payload, status = handler.post(1)

    assert status == 422
    json.dumps(payload)


def test_existing_names_span_both_writable_tiers(api):
    """Regression guard: drafts default to agent_adhoc, and (tier, name) is unique per tier,
    so filtering the do-not-repropose list down to the project tier would exclude exactly the
    namespace drafts land in."""
    module, generate_app_utils, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(_VALID_DRAFT)))

    _payload, status = handler.post(1)

    assert status == 200
    assert generate_app_utils.last_build_kwargs['existing_dimension_names'] == [
        'Politeness', 'Groundedness',
    ]


def test_malformed_template_returns_500(api):
    module, generate_app_utils, *_rest = api

    def _raise(*a, **k):
        raise generate_app_utils.ServicePromptTemplateError('boom')

    module.build_eval_dimensions_system_prompt = _raise
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler()

    payload, status = handler.post(1)

    assert status == 500
    assert 'malformed' in payload['error']


def test_dimension_library_read_failure_returns_500(api):
    module, *_rest = api

    def _boom(*a, **k):
        raise RuntimeError('db down')

    module.list_dimensions = _boom
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler()

    payload, status = handler.post(1)

    assert status == 500
    assert 'dimension library' in payload['error']


def test_the_merged_answer_is_asked_for_and_read_from_the_result_channel(api):
    """#6416 Issue A on this endpoint: the trace holds continuation fragments, not the answer."""
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_continued_result(json.dumps(_VALID_DRAFT)))

    payload, _status = handler.post(1)

    assert handler.module.calls[0]['return_chat_history'] is True
    assert payload.get('error') != 'LLM returned unparseable output'


def test_a_continued_run_is_not_blamed_on_max_tokens(api):
    """length,length,stop is a complete answer; the trace fragment must not read as truncation."""
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_continued_result('not json at all'))

    payload, status = handler.post(1)

    assert status == 422
    assert payload['error'] == 'LLM returned unparseable output'


def test_agent_tools_reach_the_prompt_builder(api):
    """#6809 item 7: the agent's tools go to the builder so drafts can judge tool use."""
    module, generate_app_utils, *_rest = api
    tools = [{'toolkit': 'repo', 'type': 'github', 'names': ['read_file']}]
    generate_app_utils.fetch_application_instructions = lambda *a, **k: {
        'application_name': 'Support Bot', 'version_id': 1, 'instructions': 'x', 'tools': tools,
    }
    module.fetch_application_instructions = generate_app_utils.fetch_application_instructions
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    trajectory_draft = {'dimensions': [{
        'name': 'Tool choice', 'description': 'Picks the right tool.',
        'evidence_scope': {'trajectory': True}, 'weight': 1.0,
    }]}
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(trajectory_draft)))

    payload, status = handler.post(1)

    assert status == 200
    assert generate_app_utils.last_build_kwargs['agent_tools'] == tools
    assert payload['dimensions'][0]['evidence_scope'] == {'trajectory': True}


def test_an_agent_without_tools_passes_an_empty_list(api):
    module, generate_app_utils, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(_VALID_DRAFT)))

    _payload, status = handler.post(1)

    assert status == 200
    assert generate_app_utils.last_build_kwargs['agent_tools'] == []


# EL-7889: the draft is asked for through the structured path (forced tool / JSON schema + retries)

def test_el_7889_output_schema_is_the_response_model_without_server_fields(api):
    from jsonschema import Draft202012Validator

    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_thinking_result(json.dumps(_VALID_DRAFT)))

    _payload, status = handler.post(1)

    assert status == 200
    schema = handler.module.calls[0]['output_schema']
    assert set(schema['properties']) == {'dimensions'}
    assert 'version_id' not in schema.get('required', [])
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(_VALID_DRAFT)


def test_el_7889_prose_after_the_retries_keeps_todays_422(api):
    module, *_rest = api
    module.request.json = {'application_id': 1}
    handler = module.PromptLibAPI()
    handler.module = _Handler(predict_result=_continued_result('I am the support agent, how can I help?'))

    payload, status = handler.post(1)

    assert status == 422
    assert payload['error'] == 'LLM returned unparseable output'
    assert 'output_schema' in handler.module.calls[0]
