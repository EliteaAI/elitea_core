"""EL-7985: pipeline draft prompts carry the conversation starter limit."""
import importlib.util
import pathlib
import sys
import types

UTILS_DIR = pathlib.Path(__file__).resolve().parents[3] / 'utils'
PACKAGE_NAME = 'pipeline_prompt_pkg_under_test'


def _load_prompt_utils():
    """Load the module with a stub for the sibling that needs pylon at import time."""
    package = types.ModuleType(PACKAGE_NAME)
    package.__path__ = [str(UTILS_DIR)]
    sys.modules[PACKAGE_NAME] = package

    sibling = types.ModuleType(f'{PACKAGE_NAME}.generate_application_utils')
    sibling.format_resource_sections = (
        lambda project_id, toolkits, mcp, agents, pipelines, skills: {
            'toolkits': '', 'mcp': '', 'agents': '', 'pipelines': '', 'skills': '',
        }
    )
    sys.modules[sibling.__name__] = sibling

    spec = importlib.util.spec_from_file_location(
        f'{PACKAGE_NAME}.pipeline_prompt_utils', UTILS_DIR / 'pipeline_prompt_utils.py')
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


prompt_utils = _load_prompt_utils()

GENERATE_TEMPLATE = 'limit={max_conversation_starters} {toolkits} {{literal}}'
EDIT_TEMPLATE = 'limit={max_conversation_starters} {current_config} {skills} {{literal}}'
CREATE_ARGS = dict(reference='REF', project_id=1, toolkits=[], mcp=[], agents=[], pipelines=[], skills=[])


def test_generate_prompt_uses_default_limit():
    filled = prompt_utils.build_pipeline_system_prompt(GENERATE_TEMPLATE, **CREATE_ARGS)
    assert 'limit=4' in filled
    assert '{literal}' in filled
    assert filled.startswith('REF')


def test_generate_prompt_uses_given_limit():
    filled = prompt_utils.build_pipeline_system_prompt(
        GENERATE_TEMPLATE, max_conversation_starters=6, **CREATE_ARGS)
    assert 'limit=6' in filled


def test_edit_prompt_uses_given_limit():
    filled = prompt_utils.build_edit_pipeline_system_prompt(
        EDIT_TEMPLATE, current_config={'name': 'x'}, max_conversation_starters=7, **CREATE_ARGS)
    assert 'limit=7' in filled
    assert '"name": "x"' in filled
