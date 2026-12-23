import importlib.util
import pathlib
import sys
import types


PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[3]


def _load_module(name, relative_path):
    spec = importlib.util.spec_from_file_location(name, PLUGIN_ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


for package_name in (
    'plugins',
    'plugins.elitea_core',
    'plugins.elitea_core.models',
    'plugins.elitea_core.utils',
):
    package = types.ModuleType(package_name)
    package.__path__ = []
    sys.modules.setdefault(package_name, package)


class _MessageTraceStep:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


message_trace_step = types.ModuleType('plugins.elitea_core.models.message_trace_step')
message_trace_step.MessageTraceStep = _MessageTraceStep
sys.modules['plugins.elitea_core.models.message_trace_step'] = message_trace_step

_load_module(
    'plugins.elitea_core.utils.tool_call_dedup',
    'utils/tool_call_dedup.py',
)
trace_step_writer = _load_module(
    'plugins.elitea_core.utils.trace_step_writer',
    'utils/trace_step_writer.py',
)

_merge_thinking_steps = trace_step_writer._merge_thinking_steps
_row_key = trace_step_writer._row_key
thinking_step_to_row = trace_step_writer.thinking_step_to_row
tool_call_to_row = trace_step_writer.tool_call_to_row


def test_tool_attrs_keep_display_lineage_and_drop_arbitrary_metadata():
    row = tool_call_to_row(1, 'run-1', {
        'run_id': 'run-1',
        'tool_name': 'read_file',
        'metadata': {
            'parent_agent_name': 'Name Resolver',
            'parent_agent_call_id': 'leaf-1',
            'parent_agent_path': [
                {'name': 'Full Name resolver', 'call_id': 'root-1', 'sibling_ordinal': 1},
            ],
            'toolkit_type': 'github',
            'mcp_session_id': 'must-not-persist',
            'authorization': 'must-not-persist',
        },
        'tool_meta': {
            'name': 'read_file',
            'description': 'not needed by the resting chip',
            'metadata': {'display_name': 'Repository'},
        },
    })

    assert row.parent_agent_call_id == 'leaf-1'
    assert row.attrs['metadata']['parent_agent_path'][0]['call_id'] == 'root-1'
    assert 'mcp_session_id' not in row.attrs['metadata']
    assert 'authorization' not in row.attrs['metadata']
    assert 'description' not in row.attrs['tool_meta']


def test_code_mode_mark_persists_only_as_a_bool():
    # #7580: bridged calls carry via_code_mode so the reloaded chip keeps its mark
    marked = tool_call_to_row(1, 'run-2', {'run_id': 'run-2', 'tool_name': 'get_issue',
                                           'metadata': {'via_code_mode': True, 'toolkit_type': 'github'}})
    bogus = tool_call_to_row(1, 'run-3', {'run_id': 'run-3', 'tool_name': 'get_issue',
                                          'metadata': {'via_code_mode': 'yes', 'toolkit_type': 'github'}})
    assert marked.attrs['metadata']['via_code_mode'] is True
    assert 'via_code_mode' not in bogus.attrs['metadata']


def test_personal_credential_marks_persist_as_a_bool_and_a_fingerprint():
    fingerprint = 'a' * 64
    marked = tool_call_to_row(1, 'run-4', {'run_id': 'run-4', 'tool_name': 'load_toolkit', 'metadata': {
        'personal_credential': True, 'credential_consent': fingerprint, 'credential_title': 'my github'}})
    bogus = tool_call_to_row(1, 'run-5', {'run_id': 'run-5', 'tool_name': 'load_toolkit', 'metadata': {
        'personal_credential': 'yes', 'credential_consent': {'fingerprint': fingerprint}, 'toolkit_type': 'internal'}})

    assert marked.attrs['metadata'] == {'personal_credential': True, 'credential_consent': fingerprint}
    assert bogus.attrs['metadata'] == {'toolkit_type': 'internal'}


def test_a_discovered_agents_run_keeps_the_reference_stamped_on_it_as_its_arguments_hold_none():
    # #6748: an accepted run_agent call runs the agent with the agent's own arguments
    fingerprint = 'b' * 64
    ran = tool_call_to_row(1, 'run-6', {
        'run_id': 'run-6', 'tool_name': 'run_agent',
        'tool_inputs': {'version': '2.1', 'tone': 'formal', 'task': 'Draft the notes'},
        'metadata': {'toolkit_type': 'application', 'discovered_ref': 'agent:42', 'discovered_via': 'listed',
                     'personal_credential': True, 'credential_consent': fingerprint}})
    bogus = tool_call_to_row(1, 'run-7', {'run_id': 'run-7', 'tool_name': 'run_agent',
                                          'metadata': {'discovered_ref': {'ref': 'agent:42'}}})

    assert 'ref' not in ran.tool_inputs
    assert ran.attrs['metadata'] == {'toolkit_type': 'application', 'discovered_ref': 'agent:42',
                                     'personal_credential': True, 'credential_consent': fingerprint}
    assert 'discovered_ref' not in ((bogus.attrs or {}).get('metadata') or {})


def test_a_builder_step_keeps_the_name_of_the_agent_it_ran():
    ran = tool_call_to_row(1, 'run-8', {'run_id': 'run-8', 'tool_name': 'post_elitea_core_builder_apply',
                                        'metadata': {'toolkit_type': 'mcp', 'ran_agent': 'Deck Writer'}})
    assert ran.attrs['metadata'] == {'toolkit_type': 'mcp', 'ran_agent': 'Deck Writer'}


def test_thinking_row_round_trips_in_process_hierarchy_and_visibility():
    path = [{'name': 'Full Name resolver', 'call_id': 'root-1', 'sibling_ordinal': 2}]
    row = thinking_step_to_row(1, {
        'tool_run_id': 'llm-1',
        'parent_agent_name': 'Name Resolver',
        'parent_agent_call_id': 'leaf-1',
        'parent_agent_path': path,
        'text': '',
        'thinking': '',
        'message': {'response_metadata': {'tool_name': 'Name LLM', 'secret': 'drop'}},
    })

    assert row.has_visible_content is True
    assert row.attrs['parent_agent_path'] == path
    assert row.attrs['response_metadata'] == {
        'tool_name': 'Name LLM',
        'metadata': {
            'parent_agent_name': 'Name Resolver',
            'parent_agent_call_id': 'leaf-1',
            'parent_agent_path': path,
        },
    }


def test_blank_root_transition_is_not_visible():
    row = thinking_step_to_row(1, {
        'tool_run_id': 'llm-transition',
        'text': '  ',
        'thinking': '',
        'message': {'response_metadata': {}},
    })

    assert row.has_visible_content is False


def test_parallel_thinking_steps_with_equal_timestamps_keep_distinct_run_ids():
    timestamp = '2026-07-14T10:00:00+00:00'
    merged = _merge_thinking_steps([], [
        {'tool_run_id': 'llm-1', 'timestamp_start': timestamp},
        {'tool_run_id': 'llm-2', 'timestamp_start': timestamp},
    ])

    assert [step['tool_run_id'] for step in merged] == ['llm-1', 'llm-2']
    rows = [thinking_step_to_row(1, step) for step in merged]
    assert _row_key(rows[0]) != _row_key(rows[1])


def test_thinking_delta_replaces_same_run_without_changing_order():
    merged = _merge_thinking_steps(
        [{'tool_run_id': 'llm-1', 'text': 'partial'}],
        [{'tool_run_id': 'llm-1', 'text': 'complete'}],
    )

    assert merged == [{'tool_run_id': 'llm-1', 'text': 'complete'}]


def test_injection_marker_survives_the_accumulator_round_trip():
    """A mid-turn injection pin must not degrade into a plain thinking step.

    Every partial save rebuilds rows from entries reconstructed off the table, so if the
    marker (or its text) is dropped on either leg the pin silently loses its identity —
    and the text is only in attrs, since the list path never selects the text column.
    """
    entry = {
        'tool_run_id': 'injection_abc',
        'type': 'midturn_injection',
        'text': 'analyze formats only',
        'timestamp_start': '2026-08-04T10:00:00+00:00',
        'generation_info': {'midturn_injection_id': 'abc'},
        'message': {'response_metadata': {'midturn_injection_id': 'abc'}},
    }

    row = thinking_step_to_row(1, entry)
    assert row.attrs['midturn_injection_id'] == 'abc'
    assert row.attrs['midturn_injection_text'] == 'analyze formats only'
    assert row.has_visible_content is True

    # Reconstruct as the accumulator does, then re-derive the row.
    rebuilt_entry = trace_step_writer._row_to_thinking_step(row)
    assert rebuilt_entry['generation_info'] == {'midturn_injection_id': 'abc'}

    rebuilt_row = thinking_step_to_row(1, {**rebuilt_entry, 'text': row.text})
    assert rebuilt_row.attrs['midturn_injection_id'] == 'abc'
    assert _row_key(rebuilt_row) == _row_key(row)


def test_ordinary_thinking_step_gets_no_injection_marker():
    row = thinking_step_to_row(1, {
        'tool_run_id': 'llm-1',
        'text': 'reasoning',
        'message': {'response_metadata': {}},
    })
    assert 'midturn_injection_id' not in (row.attrs or {})
