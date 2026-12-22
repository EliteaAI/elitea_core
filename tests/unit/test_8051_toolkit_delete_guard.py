"""#8051: an MCP call deletes only an unshared, unreferenced toolkit."""
import importlib.util
import pathlib

SPEC = importlib.util.spec_from_file_location(
    'toolkit_delete_guard', pathlib.Path(__file__).resolve().parents[2] / 'utils' / 'toolkit_delete_guard.py')
guard = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(guard)


def test_unused_toolkit_may_be_deleted():
    assert guard.delete_refusal(False, 0, 0) is None


def test_shared_toolkit_is_refused():
    assert 'shared' in guard.delete_refusal(True, 0, 0)


def test_linked_toolkit_is_refused_with_the_count():
    assert '2 agent' in guard.delete_refusal(False, 2, 0)


def test_attachment_toolkit_is_refused():
    assert 'attachment' in guard.delete_refusal(False, 0, 1)


def test_shared_wins_over_links():
    assert 'shared' in guard.delete_refusal(True, 3, 1)


def test_handler_applies_the_guard_only_to_mcp_calls():
    src = (pathlib.Path(__file__).resolve().parents[2] / 'api' / 'v2' / 'tool.py').read_text()
    body = src[src.index('    def delete(self, project_id, tool_id):'):]
    body = body[:body.index('return {"ok": False, "error": "Tool is not found"}')]
    assert body.index('INTERNAL_MCP_ENVIRON_KEY') < body.index('toolkit_delete_refusal(') < body.index('delete_toolkit(')
