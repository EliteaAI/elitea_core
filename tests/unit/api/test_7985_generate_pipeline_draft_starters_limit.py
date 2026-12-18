"""#7985 - the pipeline draft endpoint hands the conversation starters limit to the prompt and the response check.

Runs the real handler with the model call, the database and the prompt builders replaced, and looks at
what it passes on: the admin limit for a new pipeline, and for an edit the larger of that limit and the
number of starters the version already has (the same rule as saving, so an AI edit never forces a version
above the limit to lose starters).
"""
import importlib.util
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[3]

PKG = 'draftpkg_7985_pipeline_limit'
ADMIN_LIMIT = 4


class _Request:
    json = {}


class _Req(types.SimpleNamespace):
    @property
    def is_edit_mode(self):
        return self.pipeline_id is not None and self.version_id is not None


def _load(name, rel_path):
    spec = importlib.util.spec_from_file_location(name, PLUGIN_ROOT / rel_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _module(name, **attrs):
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    sys.modules[name] = mod
    return mod


class _Recorder:
    def __init__(self):
        self.builder_calls = []
        self.response_context = None
        self.edit_config = None
        self.admin_limit = ADMIN_LIMIT


def _install(recorder):
    _module('flask', request=_Request)
    _module('pylon', __path__=[])
    _module('pylon.core', __path__=[])
    _module('pylon.core.tools', log=types.SimpleNamespace(
        warning=lambda *a, **k: None, exception=lambda *a, **k: None,
        debug=lambda *a, **k: None, info=lambda *a, **k: None))

    tools_module = _module('tools', this=types.SimpleNamespace())

    for sub in ('', '.api', '.api.v2', '.models', '.models.pd', '.utils'):
        pkg = types.ModuleType(f'{PKG}{sub}')
        pkg.__path__ = []
        sys.modules[f'{PKG}{sub}'] = pkg

    class Request:
        @staticmethod
        def model_validate(payload):
            return _Req(
                user_description='make a pipeline',
                llm_settings=None,
                pipeline_id=payload.get('pipeline_id'),
                version_id=payload.get('version_id'),
            )

    class Response:
        def __init__(self, data):
            self.data = data

        @classmethod
        def model_validate(cls, parsed, context=None):
            recorder.response_context = context
            return cls(parsed)

        def model_dump(self, **_kwargs):
            return self.data

    _module(f'{PKG}.models.pd.generate_pipeline_draft',
            GeneratePipelineDraftRequest=Request, GeneratePipelineDraftResponse=Response)
    _module(f'{PKG}.utils.constants', PROMPT_LIB_MODE='prompt_lib')

    starters = _load(f'{PKG}.utils.conversation_starters_utils', 'utils/conversation_starters_utils.py')
    starters.get_max_conversation_starters = lambda: recorder.admin_limit

    class DraftSettingsError(Exception):
        pass

    _module(f'{PKG}.utils.draft_llm_utils',
            DraftSettingsError=DraftSettingsError,
            answer_was_cut_short=lambda *a, **k: False,
            apply_offered_origins=lambda *a, **k: None,
            describe_parse_failure=lambda *a, **k: '',
            describe_predict_failure=lambda *a, **k: '',
            extract_answer=lambda *a, **k: '',
            llm_schema=lambda *a, **k: {},
            resolve_draft_llm_settings=lambda *a, **k: {},
            timeout_response=lambda *a, **k: None)
    _module(f'{PKG}.utils.predict_utils', PredictPayloadError=type('PredictPayloadError', (Exception,), {}))
    _module(f'{PKG}.utils.exceptions', PoolSaturationError=type('PoolSaturationError', (Exception,), {}))
    _module(f'{PKG}.utils.generate_application_utils',
            fetch_project_resources=lambda *a, **k: ([], [], [], [], []),
            fetch_application_for_edit=lambda *a, **k: recorder.edit_config,
            offer_attached_resources=lambda config, agents, pipelines, skills, _max: (agents, pipelines, skills))

    def build_create(template, reference, project_id, *args, max_conversation_starters=None):
        recorder.builder_calls.append(('create', max_conversation_starters))
        return 'prompt'

    def build_edit(template, reference, project_id, current_config, *args, max_conversation_starters=None):
        recorder.builder_calls.append(('edit', max_conversation_starters))
        return 'prompt'

    _module(f'{PKG}.utils.pipeline_prompt_utils',
            build_pipeline_system_prompt=build_create, build_edit_pipeline_system_prompt=build_edit)
    _module(f'{PKG}.utils.pipeline_validator',
            fix_deprecated_end_node=lambda y: y, fix_missing_node_bindings=lambda y: y,
            validate_pipeline_yaml=lambda *a, **k: None)
    _module(f'{PKG}.utils.service_prompt_utils', get_service_prompt=lambda key: f'template {key}')
    _module(f'{PKG}.utils.skill_utils', get_max_skills_per_agent=lambda: 5)
    _module(f'{PKG}.utils.utils', extract_json_from_text=lambda text: text)

    tools_module.__dict__.update(
        api_tools=types.SimpleNamespace(
            APIModeHandler=type('APIModeHandler', (), {}),
            APIBase=type('APIBase', (), {}),
            with_modes=lambda params: params,
            endpoint_metrics=lambda func: func,
        ),
        auth=types.SimpleNamespace(
            current_user=lambda: {'id': 7},
            resolve_permissions=lambda **_k: {
                'models.applications.applications.create', 'models.applications.applications.update'},
            decorators=types.SimpleNamespace(check_api=lambda *a, **k: (lambda f: f)),
        ),
        config=types.SimpleNamespace(ADMINISTRATION_MODE='administration', DEFAULT_MODE='default'),
        register_openapi=lambda **_k: (lambda f: f),
    )
    return _load(f'{PKG}.api.v2.generate_pipeline_draft', 'api/v2/generate_pipeline_draft.py')


@pytest.fixture
def handler(isolated_sys_modules):
    recorder = _Recorder()
    module = _install(recorder)
    api = module.PromptLibAPI()
    api.module = types.SimpleNamespace()
    api._generate_once = lambda *a, **k: module._Attempt.done({'pipeline_yaml': 'nodes: []'})
    return api, recorder


def _post(api, payload):
    _Request.json = payload
    return api.post(project_id=3)


def test_new_pipeline_gets_the_admin_limit(handler):
    api, recorder = handler

    body, status = _post(api, {})

    assert status == 200
    assert recorder.builder_calls == [('create', ADMIN_LIMIT)]
    assert recorder.response_context == {'max_conversation_starters': ADMIN_LIMIT}
    assert body == {'pipeline_yaml': 'nodes: []'}


def test_edit_below_the_limit_keeps_the_admin_limit(handler):
    api, recorder = handler
    recorder.edit_config = {'conversation_starters': ['one', 'two']}

    _post(api, {'pipeline_id': 1, 'version_id': 2})

    assert recorder.builder_calls == [('edit', ADMIN_LIMIT)]
    assert recorder.response_context == {'max_conversation_starters': ADMIN_LIMIT}


def test_edit_of_a_version_above_the_limit_keeps_all_its_starters(handler):
    api, recorder = handler
    recorder.edit_config = {'conversation_starters': [f'starter {i}' for i in range(7)]}

    _post(api, {'pipeline_id': 1, 'version_id': 2})

    assert recorder.builder_calls == [('edit', 7)]
    assert recorder.response_context == {'max_conversation_starters': 7}


def test_empty_starters_do_not_raise_the_limit(handler):
    api, recorder = handler
    recorder.edit_config = {'conversation_starters': ['', '   ', None] + [''] * 6}

    _post(api, {'pipeline_id': 1, 'version_id': 2})

    assert recorder.builder_calls == [('edit', ADMIN_LIMIT)]


def test_an_admin_limit_change_applies_to_the_next_request(handler):
    api, recorder = handler
    recorder.admin_limit = 6

    _post(api, {})

    assert recorder.builder_calls == [('create', 6)]
    assert recorder.response_context == {'max_conversation_starters': 6}


def test_a_missing_pipeline_is_not_found_before_any_prompt_is_built(handler):
    api, recorder = handler
    recorder.edit_config = None

    _, status = _post(api, {'pipeline_id': 1, 'version_id': 2})

    assert status == 404
    assert recorder.builder_calls == []
