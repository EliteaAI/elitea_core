"""#8044: the handlers listed here must stay exposed as MCP tools, and the ones deliberately left off must stay off.

Static check on the decorator source, so it needs no running platform.
"""
import ast
import pathlib
import re

import pytest

API = pathlib.Path(__file__).resolve().parents[2] / 'api' / 'v2'

EXPOSED = {
    'skill': ['post', 'delete'], 'skill_default_version': ['patch'], 'skill_file': ['get', 'patch'],
    'skill_import': ['post'], 'mcp_exposed_versions': ['get'],
    'skill_categories': ['get'], 'versions': ['get'], 'version': ['delete'], 'attach_public_skill': ['post'],
    'agents_with_skill': ['get'], 
    'application': ['put', 'delete'], 'version_tags': ['patch'], 'skill_version_tags': ['patch'], 'default_version': ['patch'], 'tool': ['delete'],
    'messages': ['get'], 'message': ['get', 'patch', 'delete'], 'conversation': ['delete'],
    'regenerate': ['post'], 'pipeline_run': ['post'], 'predict': ['post'], 'task': ['delete'],
    'run_history_facets': ['get'], 'toolkit_load_tools': ['post'],
}
KEPT_OFF = {'publish': ['post'], 'unpublish': ['post'], 'publish_validate': ['post'],   # tenant-wide catalog
            'publish_skill': ['post'], 'unpublish_skill': ['post'], 'publish_skill_validate': ['post'],
            'credential_form': ['post'],   # carries secret values
            'index_config': ['put'],   # replaces the whole configuration, which no MCP tool can read first
            'mcp_sync_tools': ['post']}   # SSRF: the server would open a connection to a URL the model chose


def _flag(module, method):
    lines = (API / f'{module}.py').read_text().split('\n')
    i = next(k for k, l in enumerate(lines) if re.match(rf'    def {method}\(', l))
    start = next(n for n in range(i - 1, max(0, i - 80), -1) if '@register_openapi(' in lines[n])
    block = '\n'.join(lines[start:i])
    return bool(re.search(r'mcp_tool\s*=\s*True', block))


@pytest.mark.parametrize('module,method', [(m, x) for m, ms in EXPOSED.items() for x in ms])
def test_exposed(module, method):
    assert _flag(module, method)


@pytest.mark.parametrize('module,method', [(m, x) for m, ms in KEPT_OFF.items() for x in ms])
def test_kept_off(module, method):
    assert not _flag(module, method)


def test_reading_updating_and_deleting_an_agent_register_the_same_route():
    """Without the override the update tool gets the `version_name` route, which its handler rejects, on some starts."""
    calls = [node for node in ast.walk(ast.parse((API / 'application.py').read_text()))
             if isinstance(node, ast.Call) and getattr(node.func, 'id', '') == 'register_openapi']
    routes = [keyword.value.value for call in calls for keyword in call.keywords
              if keyword.arg == 'path_suffix_override']
    assert routes == ['<string:mode>/<int:project_id>/<int:application_id>'] * 3 and len(calls) == 3


# Documented endpoints that say nothing about MCP, by reason. A new endpoint does not belong here: give its
# register_openapi an explicit mcp_tool=True, or mcp_tool=False with the reason in a comment.
NO_FLAG = {
    'evaluation: its own epic (#8044, out of scope)': (
        'analyze_monitoring.post', 'eval_binding.get', 'eval_binding.put', 'eval_binding.delete',
        'eval_bindings.get', 'eval_bindings.post', 'eval_bindings.put', 'eval_case_executions.get',
        'eval_dataset.get', 'eval_dataset.put', 'eval_dataset.delete', 'eval_dataset_case.put',
        'eval_dataset_case.delete', 'eval_dataset_cases.get', 'eval_dataset_cases.post', 'eval_dataset_import.post',
        'eval_dataset_promote.post', 'eval_datasets.get', 'eval_datasets.post', 'eval_default_dataset.get',
        'eval_default_dataset.put', 'eval_dimension.get', 'eval_dimension.put', 'eval_dimension.delete',
        'eval_dimensions.get', 'eval_dimensions.post', 'eval_history_consent.get', 'eval_history_consent.put',
        'eval_human_scores.get', 'eval_human_scores.post', 'eval_monitoring.get', 'eval_monitoring_agents.get',
        'eval_monitoring_agents.post', 'eval_monitoring_agents.put', 'eval_monitoring_agents.delete',
        'eval_monitoring_run.post', 'eval_platform_catalog.get', 'eval_platform_catalog.post',
        'eval_project_default_dataset.get', 'eval_project_default_dataset.put', 'eval_results.get', 'eval_run.get',
        'eval_run.delete', 'eval_run_cancel.post', 'eval_run_compare.get', 'eval_runs.get', 'eval_runs.post',
        'eval_suite.get', 'eval_suite.put', 'eval_suite.delete', 'eval_suite_case_exclusions.get',
        'eval_suite_case_exclusions.put', 'eval_suite_estimate.get', 'eval_suites.get', 'eval_suites.post',
    ),
    'budgets, admin settings and auth proxies: a model must not change policy or touch auth (#8044, out of scope)': (
        'budget_warning.get', 'capability_discovery_settings.get', 'capability_discovery_settings.put',
        'discovery_check.get', 'discovery_checks.get', 'mcp_dcr_proxy.post', 'mcp_oauth_proxy.post',
        'mcp_oauth_proxy.delete', 'project_budget.get', 'project_budget.put', 'project_budgets.get',
        'toolkit_discovery_switch.get', 'toolkit_discovery_switch.put', 'user_budget.get', 'user_budget.put',
        'user_budgets.get', 'version_discovery_switch.get', 'version_discovery_switch.put',
    ),
    'public or anonymous access to a chat': (
        'shared_chat_attachment.get', 'shared_chat_link.delete', 'shared_chat_links.post', 'shared_chat_links.get',
        'shared_chat_view.get', 'shared_chat_view_unlock.post',
    ),
    'called by an outside system or by the UI only, not by a model': (
        'agent_categories.get', 'attachments.post', 'attachments.delete', 'author.get', 'canvas.get', 'canvas.put',
        'canvases.get', 'canvases.post', 'context_analytics.get', 'context_strategy.put', 'conversation_export.get',
        'conversation_import.post', 'conversation_import.put', 'conversation_import.delete',
        'conversation_summaries.post', 'conversation_summaries.get', 'export_import.get', 'hooks.post',
        'inject.post', 'pipeline_trigger.get', 'pipeline_trigger.put', 'pipeline_trigger.post', 'vectorstore.post',
        'vectorstore.delete', 'webhook.post',
    ),
    'not decided yet': (
        'folder.patch', 'folder.delete', 'messages.delete', 'predict_llm.post', 'public_skill_file.get',
        'public_skill_files.get',
    ),
}


def _registered():
    """(name.method, {keyword: node}) of every ``register_openapi`` handler of api/v2."""
    for path in sorted(API.glob('*.py')):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.FunctionDef):
                for call in node.decorator_list:
                    if isinstance(call, ast.Call) and getattr(call.func, 'id', None) == 'register_openapi':
                        yield f'{path.stem}.{node.name}', {k.arg: k.value for k in call.keywords}, node


def test_every_documented_endpoint_says_whether_it_is_an_mcp_tool():
    silent = {name for name, keywords, _node in _registered() if 'mcp_tool' not in keywords}
    listed = {name for names in NO_FLAG.values() for name in names}
    assert silent - listed == set(), 'add mcp_tool=True or mcp_tool=False to these'
    assert listed - silent == set(), 'these are gone or decided: remove them from NO_FLAG'


def test_the_permission_check_of_every_mcp_tool_runs_before_anything_else():
    """An MCP call goes through the route itself, so a user without the permission is refused as over HTTP; this pins
    that the check exists, names a permission and is the outermost wrapper of the handler."""
    for name, keywords, node in _registered():
        if getattr(keywords.get('mcp_tool'), 'value', None) is not True:
            continue
        gate = node.decorator_list[1]
        assert ast.unparse(gate.func) == 'auth.decorators.check_api', name
        spec = dict(zip([ast.literal_eval(key) for key in gate.args[0].keys], gate.args[0].values))
        assert ast.literal_eval(spec['permissions']), name
