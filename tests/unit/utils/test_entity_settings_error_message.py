import ast

import pytest
from pydantic import ValidationError
from fixtures.helpers import load_module_with_stubs

CONFLICT = {'model_name': 'any', 'temperature': 0.6, 'reasoning_effort': 'medium'}


@pytest.fixture
def describe(models_path):
    """Return the user-facing text for settings the write model rejects."""
    llm = load_module_with_stubs(models_path / 'pd/llm.py', 'error_message_llm')
    helpers = load_module_with_stubs(models_path.parent / 'utils/entity_settings_utils.py', 'error_message_helpers')

    def run(settings):
        with pytest.raises(ValidationError) as rejected:
            llm.LLMSettingsWriteModel.model_validate(settings)
        return helpers.describe_validation_error(rejected.value)
    return run


def test_model_level_reason_has_no_library_details(describe):
    assert describe(CONFLICT) == (
        "temperature is not allowed together with a reasoning_effort (other than 'none') "
        '— reasoning models reject a custom temperature'
    )


def test_field_errors_name_each_field(describe):
    message = describe({'temperature': 5, 'max_tokens': 'many'})
    first, second = message.split('; ')
    assert first.startswith('temperature: ') and second.startswith('max_tokens: ')


def test_endpoint_never_returns_a_raw_validation_error(models_path):
    tree = ast.parse((models_path.parent / 'api/v2/entity_settings.py').read_text())
    handlers = [node for node in ast.walk(tree) if isinstance(node, ast.ExceptHandler)
                and getattr(node.type, 'id', None) == 'ValidationError']
    called = [{call.func.id for call in ast.walk(handler) if isinstance(call, ast.Call)} for handler in handlers]
    assert called == [{'describe_validation_error'}] * 3
