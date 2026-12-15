"""#7876: a schedule's risk scan looks a local MCP toolkit's sensitive tools up as the SDK guard does, under 'mcp',
never under the built-in toolkit that shares its name, and does not expand its settings as the built-in's.

Uses the ``scan`` harness of ``test_7011_schedule_risk.py`` (the real ``utils/schedule_risk.py`` behind stand-ins).
"""
import importlib.util
import pathlib

HARNESS_PATH = pathlib.Path(__file__).with_name('test_7011_schedule_risk.py')
_spec = importlib.util.spec_from_file_location('schedule_risk_harness_7876', HARNESS_PATH)
harness = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(harness)
scan = harness.scan

LOCAL = {'local_mcp': True, 'mcp': True}


def _local_github(settings=None):
    return harness._tool('github', 'GitHub', settings=settings or {}, meta=dict(LOCAL))


def test_a_local_server_named_like_a_built_in_is_not_warned_with_the_built_ins_list(scan):
    scan.sensitive = {('github', 'delete_file')}
    scan.version = harness._version(tools=[_local_github()])

    assert scan.run() == []
    assert scan.calls == []


def test_a_local_server_is_warned_with_the_tools_listed_for_mcp(scan):
    scan.sensitive = {('mcp', 'delete_file')}
    scan.version = harness._version(tools=[_local_github()])

    [warning] = scan.run()

    assert (warning['code'], warning['toolkit_type'], warning['tool']) == ('sensitive_action', 'mcp', 'delete_file')
    assert scan.calls == []


def test_a_selected_sensitive_tool_of_a_local_server_is_warned_under_mcp(scan):
    scan.sensitive = {('mcp', 'delete_file'), ('github', 'delete_file')}
    scan.version = harness._version(tools=[_local_github({'selected_tools': ['delete_file']})])

    [warning] = scan.run()

    assert (warning['toolkit_type'], warning['tool']) == ('mcp', 'delete_file')


def test_a_built_in_of_the_same_name_is_expanded_and_warned_with_its_own_list(scan):
    scan.sensitive = {('github', 'delete_file'), ('mcp', 'other_tool')}
    scan.version = harness._version(tools=[harness._tool('github', 'GitHub')])

    [warning] = scan.run()

    assert (warning['toolkit_type'], warning['tool']) == ('github', 'delete_file')
    assert scan.calls == [('github', 12, 42)]
