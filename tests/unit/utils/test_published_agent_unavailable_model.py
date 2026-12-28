import __future__
import ast
from types import SimpleNamespace as NS
from typing import Optional
from unittest.mock import MagicMock

import pytest
from fixtures.helpers import load_module_with_stubs

CHAT_PROJECT_ID = 2
PUBLIC_PROJECT_ID = 1
DEFAULT_MODEL = (CHAT_PROJECT_ID, 'project-default')
PUBLIC_DEFAULT_MODEL = (PUBLIC_PROJECT_ID, 'public-default')
AVAILABLE_OVERRIDE = (PUBLIC_PROJECT_ID, 'shared-model')
AUTO = {'mode': 'auto', 'profile_ref': {'id': 'quality', 'revision': 1}, 'scope_mode': 'agent_task',
        'reasoning': {'mode': 'auto'}}


VERSION_SETTINGS = {'model_name': 'version-model', 'model_project_id': 1}


def load_function(path, name, namespace):
    """Compile one function from its source so the test needs no Pylon import."""
    function, = [node for node in ast.walk(ast.parse(path.read_text()))
                 if isinstance(node, ast.FunctionDef) and node.name == name]
    function.decorator_list = []
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(path), 'exec',
                 flags=__future__.annotations.compiler_flag), namespace)
    return namespace[name]


@pytest.fixture
def chat(models_path):
    """Resolve a chat turn with the real precedence and availability code over a fake model catalogue."""
    llm = load_module_with_stubs(models_path / 'pd/llm.py', 'published_unavailable_llm')
    rpc_tools = MagicMock()
    rpc = rpc_tools.RpcMixin.return_value.rpc.timeout.return_value
    rpc.configurations_get_available_models.return_value = {
        DEFAULT_MODEL: {'supports_reasoning': False}, AVAILABLE_OVERRIDE: {'supports_reasoning': True},
        PUBLIC_DEFAULT_MODEL: {'supports_reasoning': False},
    }
    defaults = {CHAT_PROJECT_ID: DEFAULT_MODEL, PUBLIC_PROJECT_ID: PUBLIC_DEFAULT_MODEL}
    rpc.configurations_get_default_model.side_effect = lambda project_id, **_: {
        'model_name': defaults[project_id][1], 'model_project_id': defaults[project_id][0],
    }
    plugin = models_path.parent
    validate = load_function(plugin / 'utils/application_utils.py', 'validate_and_resolve_llm_settings', {
        'Optional': Optional, 'LLMSettingsModel': llm.LLMSettingsModel, 'rpc_tools': rpc_tools, 'log': MagicMock(),
        'llm_settings_family_conflict': llm.llm_settings_family_conflict,
        '_normalize_llm_settings_family': llm._normalize_llm_settings_family,
    })
    resolve = load_function(plugin / 'rpc/chat_all.py', '_resolve_application_llm_settings', {
        'PublishStatus': NS(published='published'), 'get_public_project_id': lambda: PUBLIC_PROJECT_ID,
        'merge_llm_selection_override': llm.merge_llm_selection_override,
        'validate_and_resolve_llm_settings': validate,
    })

    def run(stored=None, requested=None, agent_project_id=PUBLIC_PROJECT_ID, version_settings=VERSION_SETTINGS):
        def model(settings):
            return llm.LLMSettingsModel(**settings) if settings else None
        return resolve(
            version_details={'status': 'published', 'llm_settings': version_settings},
            entity_settings=NS(llm_settings=model(stored)),
            predict_payload=NS(llm_settings=model(requested), project_id=CHAT_PROJECT_ID),
            agent_project_id=agent_project_id,
        )
    run.rpc = rpc
    run.validate = validate
    return run


GONE = {'model_name': 'gone', 'model_project_id': 1, 'reasoning_effort': 'medium', 'max_tokens': -1}


@pytest.mark.parametrize('stored,requested', [(GONE, None), (None, GONE), (GONE, GONE), (None, None)])
def test_unavailable_model_runs_on_the_chat_project_default(chat, stored, requested):
    result = chat(stored, requested)
    assert (result['model_project_id'], result['model_name']) == DEFAULT_MODEL
    assert result['reasoning_effort'] is None and result['temperature'] is not None
    assert chat.rpc.configurations_get_available_models.call_args.kwargs['project_id'] == CHAT_PROJECT_ID


def test_available_override_still_wins(chat):
    stored = {**GONE, 'model_name': AVAILABLE_OVERRIDE[1]}
    assert chat(stored)['model_name'] == AVAILABLE_OVERRIDE[1]
    chat.rpc.configurations_get_default_model.assert_not_called()


def test_auto_override_is_kept(chat):
    assert chat({'selection': AUTO})['selection'] == AUTO


def test_missing_default_keeps_the_requested_model(chat):
    chat.rpc.configurations_get_default_model.side_effect = lambda **_: {}
    assert chat(GONE)['model_name'] == 'gone'


def test_unpublished_agent_is_not_re_resolved(chat):
    assert chat(None, GONE, agent_project_id=CHAT_PROJECT_ID)['model_name'] == 'gone'
    chat.rpc.configurations_get_available_models.assert_not_called()



@pytest.fixture
def version_settings_seen_by_chat(chat, models_path):
    """Run the version's model from the chat turn through the RPC wrapper to the resolver."""
    plugin = models_path.parent
    details_path = plugin / 'utils/application_utils.py'
    expand, = [node for node in ast.parse(details_path.read_text()).body if isinstance(node, ast.FunctionDef)
               and node.name == 'get_application_version_details_expanded']
    resolution, = [node for node in ast.walk(expand) if isinstance(node, ast.Assign)
                   and getattr(getattr(node.value, 'func', None), 'id', None) == 'validate_and_resolve_llm_settings']

    def expand_version(**arguments):
        namespace = {'validate_and_resolve_llm_settings': chat.validate,
                     'result': {'llm_settings': VERSION_SETTINGS}, **arguments}
        exec(compile(ast.Module(body=[resolution], type_ignores=[]), str(details_path), 'exec'), namespace)
        return namespace['result']

    rpc_wrapper = load_function(
        plugin / 'rpc/application.py', 'get_application_version_details_expanded',
        {'ApplicationVersionNonFoundError': LookupError, 'ApplicationToolExpandedError': LookupError,
         'ValidationError': LookupError, 'log': MagicMock()},
    )
    rpc_wrapper.__globals__['get_application_version_details_expanded'] = expand_version
    seen = {}

    def answer_rpc_and_stop_turn(**arguments):
        seen.update(rpc_wrapper(None, **arguments))
        return {'error': 'stop here'}

    build_turn = load_function(plugin / 'rpc/chat_all.py', 'generate_application_version_payload', {
        'this': NS(module=NS(get_application_version_details_expanded=answer_rpc_and_stop_turn)),
        'PayloadGenerationError': InterruptedError,
    })
    message = NS(sent_to=NS(entity_meta={'project_id': PUBLIC_PROJECT_ID, 'id': 60}),
                 author_participant=NS(entity_meta={'id': 3}))
    with pytest.raises(InterruptedError):
        build_turn(None, message, NS(project_id=CHAT_PROJECT_ID), NS(version_id=112))
    return seen['llm_settings']


def test_version_model_gone_from_public_runs_on_the_chat_project_default(chat, version_settings_seen_by_chat):
    result = chat(version_settings=version_settings_seen_by_chat)
    assert (result['model_project_id'], result['model_name']) == DEFAULT_MODEL
