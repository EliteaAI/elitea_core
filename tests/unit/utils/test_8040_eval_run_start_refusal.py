"""#8040: a start that raises must resolve the run row, not leave it in ``created``."""
import importlib.util
import pathlib
import sys
import types
from unittest.mock import MagicMock

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[3]
PACKAGE = 'pkg8040'


def _load(monkeypatch, relative_path, name):
    spec = importlib.util.spec_from_file_location(name, PLUGIN_ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def api(monkeypatch):
    def stub(name, **attributes):
        module = types.ModuleType(name)
        module.__path__ = []
        module.__dict__.update(attributes)
        monkeypatch.setitem(sys.modules, name, module)

    passthrough = lambda *args, **kwargs: (lambda func: func)
    auth = MagicMock()
    auth.decorators.check_api = passthrough
    auth.current_user.return_value = {'id': 3}
    api_tools = types.SimpleNamespace(
        APIModeHandler=object, APIBase=object, endpoint_metrics=lambda func: func,
        with_modes=lambda urls: urls)
    stub('flask', request=types.SimpleNamespace(json={}))
    stub('tools', api_tools=api_tools, config=MagicMock(), db=MagicMock(), auth=auth,
         register_openapi=passthrough)
    for name in ('', '.api', '.api.v2', '.models', '.models.pd', '.utils'):
        stub(PACKAGE + name)
    data = types.SimpleNamespace(
        trigger_type='offline_batch', suite_id=1, dataset_id=2,
        application_version_id=4, judge_model={'model_name': 'judge'})
    summary = MagicMock()
    summary.model_validate.return_value.model_dump.return_value = {'id': 11}
    stub(f'{PACKAGE}.models.pd.evaluation', EvalRunSummaryModel=summary,
         EvalRunCreateModel=types.SimpleNamespace(model_validate=lambda _: data))
    run = types.SimpleNamespace(id=11, snapshot={}, application_version_id=4)
    stub(f'{PACKAGE}.utils.evaluation_run_utils', list_runs=MagicMock(),
         create_batch_run=MagicMock(return_value=run), create_on_demand_run=MagicMock(),
         launch_run=MagicMock(), mark_run_unstarted=MagicMock(return_value=run))
    stub(f'{PACKAGE}.utils.evaluation_run_orchestration', TRIGGER_ON_DEMAND='on_demand')
    stub(f'{PACKAGE}.utils.evaluation_library_utils', EvalLibraryError=type('EvalLibraryError', (Exception,), {}))
    stub(f'{PACKAGE}.utils.publish_utils', get_validation_llm_settings=MagicMock())
    stub(f'{PACKAGE}.utils.constants', PROMPT_LIB_MODE='prompt_lib')
    exceptions = _load(monkeypatch, 'utils/exceptions.py', f'{PACKAGE}.utils.exceptions')
    module = _load(monkeypatch, 'api/v2/eval_runs.py', f'{PACKAGE}.api.v2.eval_runs')
    handler = module.PromptLibAPI()
    handler.module = MagicMock()
    return module, handler, exceptions


def test_budget_refusal_closes_the_run_and_says_why(api):
    module, handler, exceptions = api
    refusal = exceptions.BudgetDoorClosedError(scope='member', project_id=7)
    module.launch_run.side_effect = refusal

    body, status = handler.post(7)

    assert status == 429
    assert (body['error'], body['code']) == (refusal.message, 'member_budget_exceeded')
    module.mark_run_unstarted.assert_called_once_with(7, 11, refusal.message)


def test_any_other_start_failure_closes_the_run_and_still_raises(api):
    module, handler, _ = api
    module.launch_run.side_effect = RuntimeError('boom')

    with pytest.raises(RuntimeError):
        handler.post(7)

    module.mark_run_unstarted.assert_called_once_with(7, 11, 'boom')
