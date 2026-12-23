"""#8044 review: what a model may not delete through MCP. The rules are pure; the handlers are checked for where the
guard runs (MCP only, before the delete)."""
import importlib.util
import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


g = _load('mcp_delete_guard_under_test', 'utils/mcp_delete_guard.py')
t = _load('toolkit_delete_guard_under_test', 'utils/toolkit_delete_guard.py')


def test_an_unreferenced_agent_may_be_deleted():
    assert g.application_refusal(0, 0, 0) is None


@pytest.mark.parametrize('args,word', [((2, 0, 0), 'toolkit'), ((0, 3, 0), 'schedule'), ((0, 0, 1), 'mandate')])
def test_an_agent_in_use_is_refused_with_the_count(args, word):
    message = g.application_refusal(*args)
    assert word in message and str(max(args)) in message


def test_a_skill_attached_to_agents_is_refused_a_free_one_is_not():
    assert g.skill_refusal(0) is None
    assert '2 agent' in g.skill_refusal(2)


def test_a_version_delete_with_a_replacement_is_refused_because_it_repoints_other_agents():
    assert 'replacement' in g.version_refusal(True, 0, 0)
    assert g.version_refusal(False, 0, 0) is None


def test_toolkit_schedules_and_mandates_block_a_toolkit_delete():
    assert 'schedule' in t.delete_refusal(False, 0, 0, index_schedules=2)
    assert 'mandate' in t.delete_refusal(False, 0, 0, live_mandates=1)
    assert t.delete_refusal(False, 0, 0, 0, 0) is None


def test_shared_and_links_still_come_first():
    assert 'shared' in t.delete_refusal(True, 1, 1, 1, 1)
    assert 'linked' in t.delete_refusal(False, 1, 1, 1, 1)


def _body(file, marker):
    src = (ROOT / 'api' / 'v2' / file).read_text()
    return src[src.index(marker):]


@pytest.mark.parametrize('file,anchor,guard,action', [
    ('tool.py', '    def delete(self, project_id, tool_id):', 'toolkit_delete_refusal(', 'delete_toolkit('),
    ('skill.py', '        # Delete the entire skill.', 'skill_delete_refusal(', 'delete_skill(\n'),
    ('version.py', '    def delete(self, project_id: int, application_id: int, version_id: int = None):',
     'version_delete_refusal(', 'self.module.delete_application_version('),
    ('application.py', '        if _is_mcp_call():\n            from ...utils.mcp_delete_guard import application_delete_refusal',
     'application_delete_refusal(', 'self.module.delete_application(project_id, application_id)'),
])
def test_the_guard_runs_for_mcp_only_and_before_the_delete(file, anchor, guard, action):
    body = _body(file, anchor)
    assert any(m in body[:1200] for m in ('INTERNAL_MCP_ENVIRON_KEY', '_is_mcp_call()'))
    assert body.index(guard) < body.index(action)


def test_the_application_version_branch_is_guarded_too():
    body = _body('application.py', "        if version_name:")
    assert body.index('version_delete_refusal(') < body.index('self.module.delete_application_version(')


@pytest.mark.parametrize('file', ['tool.py', 'skill.py', 'version.py', 'application.py'])
def test_a_handler_imports_nothing_new_at_module_level_so_isolated_loaders_keep_working(file):
    top = (ROOT / 'api' / 'v2' / file).read_text().split('class PromptLibAPI')[0]
    assert 'mcp_delete_guard' not in top and 'toolkit_delete_guard' not in top
    assert 'models.agent_identity' not in top and 'models.entity_schedule' not in top


def test_renaming_an_agent_through_mcp_refuses_a_version_before_anything_is_read():
    body = _body('application.py', '    def put(self, project_id: int, application_id: int):')
    assert body.index("payload.get('version') is not None and _is_mcp_call()") < body.index('model_validate(')
