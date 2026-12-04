"""EL-7863: Edit with AI must not change fields the request did not name.

Covers AC-1 (changed_paths), AC-2 (task keeps type and value), AC-3 (system emptied), AC-5 (any node type).
Guard rule (plan.md, component design): for a field the request does not name, an emptying or a type change
is always dropped; a value rewrite is dropped only when the request is targeted (names some field of the node).

Run via:
    python tests/run_tests.py unit/utils/test_7863_node_draft_guard.py -v
"""
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(PLUGIN_ROOT / 'tests'))

from fixtures.node_draft import load  # noqa: E402  pylint: disable=C0413

_validate, _models = load('utils.node_draft.validate'), load('models.pd.node_draft')
DraftTarget = _models.DraftTarget

TASK = {'type': 'fstring', 'value': 'Summarize these files as a short list: {input}'}
TASK_AS_FIXED = {'type': 'fixed', 'value': TASK['value']}
EMPTY = {'type': 'fixed', 'value': ''}
LLM_CURRENT = {
    'id': 'summarize', 'type': 'llm', 'input': ['input'], 'output': ['summary'], 'structured_output': False,
    'transition': 'END',
    'input_mapping': {
        'chat_history': {'type': 'fixed', 'value': []},
        'system': {'type': 'fixed', 'value': 'You are a file librarian. Describe files briefly and clearly.'},
        'task': TASK,
    },
}
ROUTER_CURRENT = {
    'id': 'route', 'type': 'router', 'input': ['input'], 'condition': "{{ 'a' if input else 'b' }}",
    'routes': ['summarize'], 'default_output': 'summarize',
}
REMOVE_SYSTEM = 'Remove the system prompt'


def _finalize(node_type, current, patch, requirement):
    target = DraftTarget(
        node_id=current['id'], node_type=node_type, mode='edit', current=current, base=None,
        state={'input': 'str', 'messages': 'list', 'summary': 'str'},
        node_ids={'summarize', 'route', 'END'}, resources={'toolkit': {}, 'mcp': {}, 'agent': {}},
        requirement=requirement,
    )
    answer = {'summary': 's', 'node': patch, 'new_state': [], 'warnings': []}
    return types.SimpleNamespace(**_validate.finalize(answer, target).model_dump())


def _task_patch(task):
    return {'input_mapping': {'system': EMPTY, 'task': task}}


class TestUnrequestedChangeOfAField:
    def test_task_type_change_is_dropped(self):
        """The shape of the issue: system emptied as asked, task switched fstring -> fixed (AC-1, AC-2, AC-3)."""
        result = _finalize('llm', LLM_CURRENT, _task_patch(TASK_AS_FIXED), REMOVE_SYSTEM)
        assert result.changed_paths == ['input_mapping.system']
        assert result.node['input_mapping']['task'] == TASK
        assert result.node['input_mapping']['system'] == EMPTY

    def test_task_emptied_is_dropped(self):
        """Both fields emptied would be a 422 today (nothing left); the guard keeps the task, so the draft is valid."""
        result = _finalize('llm', LLM_CURRENT, _task_patch(EMPTY), REMOVE_SYSTEM)
        assert result.changed_paths == ['input_mapping.system']
        assert result.node['input_mapping']['task'] == TASK

    def test_task_removed_with_null_is_dropped(self):
        result = _finalize('llm', LLM_CURRENT, _task_patch(None), REMOVE_SYSTEM)
        assert result.changed_paths == ['input_mapping.system']
        assert result.node['input_mapping']['task'] == TASK

    def test_task_rewrite_is_dropped_when_the_request_is_targeted(self):
        rewritten = {'type': 'fstring', 'value': 'List the files: {input}'}
        result = _finalize('llm', LLM_CURRENT, _task_patch(rewritten), REMOVE_SYSTEM)
        assert result.changed_paths == ['input_mapping.system']
        assert result.node['input_mapping']['task'] == TASK

    def test_dropped_change_is_reported_as_warning(self):
        result = _finalize('llm', LLM_CURRENT, _task_patch(TASK_AS_FIXED), REMOVE_SYSTEM)
        assert any('input_mapping.task' in w for w in result.warnings)

    def test_other_node_type_drops_unrequested_list_emptying(self):
        """AC-5: a router, a list emptied without being named."""
        patch = {'default_output': 'END', 'input': []}
        result = _finalize('router', ROUTER_CURRENT, patch, 'Change the default output to END')
        assert result.changed_paths == ['default_output']
        assert result.node['input'] == ['input']


class TestReviewScenarios:
    """Code-review findings 1 to 3, end to end through finalize."""

    def test_broad_request_with_a_key_word_still_rewrites_texts(self):
        patch = {'input_mapping': {'system': {'type': 'fixed', 'value': 'You are brief.'},
                                   'task': {'type': 'fstring', 'value': 'List the files: {input}'}}}
        result = _finalize('llm', LLM_CURRENT, patch, 'Make the output shorter and clearer')
        assert result.changed_paths == ['input_mapping.system', 'input_mapping.task']

    def test_named_change_with_a_companion_input_is_not_a_422(self):
        patch = {'input_mapping': {'task': {'type': 'fstring', 'value': 'Summarize {input} about {topic}'}},
                 'input': ['input', 'topic']}
        result = _finalize('llm', LLM_CURRENT, patch, 'Make the task also use {topic}')
        assert result.changed_paths == ['input', 'input_mapping.task']
        assert result.node['input'] == ['input', 'topic']


class TestRemovedValueObjects:
    """AC-3: a field removed with null becomes an empty fixed value (spec Q2), not a missing key."""

    def test_remove_system_with_null_leaves_an_empty_fixed_value(self):
        result = _finalize('llm', LLM_CURRENT, {'input_mapping': {'system': None}}, REMOVE_SYSTEM)
        assert result.node['input_mapping']['system'] == EMPTY
        assert result.changed_paths == ['input_mapping.system']
        assert result.node['input_mapping']['task'] == TASK

    def test_removed_list_value_becomes_an_empty_list(self):
        result = _finalize('llm', LLM_CURRENT, {'input_mapping': {'chat_history': None}}, 'Remove the chat history')
        assert result.node['input_mapping']['chat_history'] == {'type': 'fixed', 'value': []}

    def test_unrequested_removal_is_still_dropped_by_the_guard(self):
        patch = {'input_mapping': {'system': None, 'task': None}}
        result = _finalize('llm', LLM_CURRENT, patch, REMOVE_SYSTEM)
        assert result.changed_paths == ['input_mapping.system']
        assert result.node['input_mapping']['task'] == TASK

    def test_keys_that_are_not_value_objects_are_still_removed(self):
        current = {**LLM_CURRENT, 'tool_names': {'jira': ['search']}}
        result = _finalize('llm', current, {'tool_names': None}, 'Remove all tools')
        assert 'tool_names' not in result.node


class TestNormaliseRemovedValues:
    @pytest.fixture(scope='class')
    def merge(self):
        return load('utils.node_draft.merge')

    def test_toolkit_parameter_removal_is_kept_as_removal(self, merge):
        current = {'id': 't', 'type': 'toolkit', 'input_mapping': {'state': {'type': 'fixed', 'value': 'open'}}}
        patch = {'input_mapping': {'state': None}}
        assert merge.normalise_removed_values(current, patch, 'toolkit') == patch

    def test_agent_slot_is_emptied(self, merge):
        current = {'id': 'a', 'type': 'agent', 'input_mapping': {'task': TASK}}
        out = merge.normalise_removed_values(current, {'input_mapping': {'task': None}}, 'agent')
        assert out == {'input_mapping': {'task': EMPTY}}

    def test_top_level_value_objects(self, merge):
        current = {'id': 'h', 'type': 'hitl', 'user_message': {'type': 'fstring', 'value': 'Approve {x}?'}}
        out = merge.normalise_removed_values(current, {'user_message': None}, 'hitl')
        assert out == {'user_message': EMPTY}

    def test_missing_current_field_and_non_null_values_pass_through(self, merge):
        patch = {'input_mapping': {'system': EMPTY, 'extra': None}}
        assert merge.normalise_removed_values(LLM_CURRENT, patch, 'llm') == patch

    def test_does_not_mutate_the_patch(self, merge):
        patch = {'input_mapping': {'system': None}}
        merge.normalise_removed_values(LLM_CURRENT, patch, 'llm')
        assert patch == {'input_mapping': {'system': None}}


class TestReviewRound2:
    """Code-review round 2: findings 1-4. Finding 5 (`input_mapping: null`) is documented, not fixed."""

    @pytest.fixture(scope='class')
    def guard(self):
        return load('utils.node_draft.guard')

    def test_remove_a_tool_per_toolkit_is_named_by_the_word_tool(self, guard):
        """Finding 1: the model edits one toolkit instead of replacing tool_names."""
        current = {**LLM_CURRENT, 'tool_names': {'jira': ['search']}}
        patch = {'tool_names': {'jira': []}}
        kept, warnings = guard.keep_unrequested(current, patch, 'Remove the search tool')
        assert kept == patch and warnings == []

    def test_a_word_of_input_mapping_does_not_name_its_children(self, guard):
        """Finding 1 must not widen parent naming for ordinary parents."""
        patch = {'input_mapping': {'task': TASK_AS_FIXED}}
        kept, _ = guard.keep_unrequested(LLM_CURRENT, patch, 'Map the input better')
        assert kept == {}

    def test_camel_case_and_hyphenated_keys_can_be_named(self, guard):
        """Finding 3."""
        current = {'id': 't', 'type': 'toolkit',
                   'input_mapping': {'issueKey': {'type': 'fixed', 'value': 'ABC-1'}}}
        patch = {'input_mapping': {'issueKey': EMPTY}}
        kept, warnings = guard.keep_unrequested(current, patch, 'Clear the issue key')
        assert kept == patch and warnings == []
        current = {'id': 't', 'type': 'llm', 'tool_names': {'my-jira': ['search']}}
        kept, _ = guard.keep_unrequested(current, {'tool_names': {'my-jira': []}}, 'Remove the search tool from my jira')
        assert kept == {'tool_names': {'my-jira': []}}

    def test_list_valued_value_object_follows_the_list_rule(self, guard):
        """Finding 4: chat_history grows without being named; emptying it is still guarded."""
        current = {**LLM_CURRENT, 'input_mapping': {**LLM_CURRENT['input_mapping'],
                                                    'chat_history': {'type': 'fixed', 'value': ['hi']}}}
        grown = {'input_mapping': {'system': EMPTY, 'chat_history': {'type': 'fixed', 'value': ['hi', 'ok']}}}
        kept, warnings = guard.keep_unrequested(current, grown, REMOVE_SYSTEM)
        assert kept == grown and warnings == []
        emptied = {'input_mapping': {'system': EMPTY, 'chat_history': {'type': 'fixed', 'value': []}}}
        kept, _ = guard.keep_unrequested(current, emptied, REMOVE_SYSTEM)
        assert kept == {'input_mapping': {'system': EMPTY}}


class TestReviewRound3Guard:
    """Code-review round 3: findings 2 and 4 (guard level)."""

    @pytest.fixture(scope='class')
    def guard(self):
        return load('utils.node_draft.guard')

    @pytest.mark.parametrize('request_text', ['Clear issueKey', 'Clear issuekey', 'clear the issue key'])
    def test_a_camel_case_key_typed_in_any_form_is_named(self, guard, request_text):
        current = {'id': 't', 'type': 'toolkit',
                   'input_mapping': {'issueKey': {'type': 'fixed', 'value': 'ABC-1'}}}
        patch = {'input_mapping': {'issueKey': EMPTY}}
        kept, warnings = guard.keep_unrequested(current, patch, request_text)
        assert kept == patch and warnings == []

    def test_retargeting_an_unnamed_hitl_route_is_not_guarded(self, guard):
        """Plan rule 4: routes follow the list rule (only emptying is guarded), also the dict of a hitl node."""
        current = {'id': 'h', 'type': 'hitl', 'user_message': {'type': 'fixed', 'value': 'Approve?'},
                   'routes': {'approve': 'summarize', 'edit': 'summarize', 'reject': 'END'}}
        patch = {'user_message': {'type': 'fixed', 'value': 'Please approve.'}, 'routes': {'reject': 'summarize'}}
        kept, warnings = guard.keep_unrequested(current, patch, 'Make the user message friendlier')
        assert kept == patch and warnings == []

    def test_emptying_an_unnamed_hitl_route_is_still_guarded(self, guard):
        current = {'id': 'h', 'type': 'hitl', 'user_message': {'type': 'fixed', 'value': 'Approve?'},
                   'routes': {'approve': 'summarize', 'edit': 'summarize', 'reject': 'END'}}
        patch = {'user_message': {'type': 'fixed', 'value': 'Please approve.'}, 'routes': {'reject': ''}}
        kept, _ = guard.keep_unrequested(current, patch, 'Make the user message friendlier')
        assert kept == {'user_message': {'type': 'fixed', 'value': 'Please approve.'}}

    def test_guard_patch_reports_the_dropped_paths(self, guard):
        kept, dropped = guard.guard_patch(LLM_CURRENT, _task_patch(TASK_AS_FIXED), REMOVE_SYSTEM)
        assert kept == {'input_mapping': {'system': EMPTY}}
        assert dropped == [('input_mapping', 'task')]


class TestGuardedFallback:
    """Finding 2, option a: when the guarded draft is not valid, use the unguarded patch and say so."""

    CURRENT = {'id': 'summarize', 'type': 'llm', 'input': ['topic'], 'output': ['summary'], 'transition': 'END',
               'structured_output': False,
               'input_mapping': {'system': {'type': 'fixed', 'value': 'You write.'},
                                 'task': {'type': 'fstring', 'value': 'Write about {topic}'}}}

    def _run(self, patch, requirement):
        target = DraftTarget(
            node_id='summarize', node_type='llm', mode='edit', current=self.CURRENT, base=None,
            state={'input': 'str', 'messages': 'list', 'topic': 'str', 'subject': 'str', 'summary': 'str'},
            node_ids={'summarize', 'END'}, resources={'toolkit': {}, 'mcp': {}, 'agent': {}},
            requirement=requirement,
        )
        answer = {'summary': 's', 'node': patch, 'new_state': [], 'warnings': []}
        return types.SimpleNamespace(**_validate.finalize(answer, target).model_dump())

    def test_placeholder_rename_is_not_a_422(self):
        patch = {'input': ['subject'],
                 'input_mapping': {'task': {'type': 'fstring', 'value': 'Write about {subject}'}}}
        result = self._run(patch, 'Rename topic to subject in the input')
        assert result.node['input'] == ['subject']
        assert result.node['input_mapping']['task']['value'] == 'Write about {subject}'
        assert any('kept' in w and 'not valid without' in w for w in result.warnings)

    def test_a_valid_guarded_draft_does_not_use_the_fallback(self):
        patch = {'input_mapping': {'system': EMPTY, 'task': {'type': 'fixed', 'value': 'Write about it'}}}
        result = self._run(patch, REMOVE_SYSTEM)
        assert result.changed_paths == ['input_mapping.system']
        assert not any('not valid without' in w for w in result.warnings)

    def test_an_invalid_unguarded_patch_still_raises(self):
        patch = {'input_mapping': {'task': {'type': 'fstring', 'value': 'Write about {nothing}'}}}
        with pytest.raises(_validate.DraftInvalid):
            self._run(patch, 'Change the task')

    def test_the_fallback_warning_names_the_kept_paths(self):
        patch = {'input': ['subject'],
                 'input_mapping': {'task': {'type': 'fstring', 'value': 'Write about {subject}'}}}
        result = self._run(patch, 'Rename topic to subject in the input')
        assert any('input_mapping.task' in w for w in result.warnings)

    def test_an_error_the_node_already_had_does_not_trigger_the_fallback(self):
        """Round 3, finding 1: the old invalid task must not let the unrequested type switch back in."""
        current = {**self.CURRENT, 'input': [],
                   'input_mapping': {'system': {'type': 'fixed', 'value': 'You write.'},
                                     'task': {'type': 'fstring', 'value': 'Write about {topic}'}}}
        target = DraftTarget(
            node_id='summarize', node_type='llm', mode='edit', current=current, base=None,
            state={'input': 'str', 'messages': 'list', 'topic': 'str', 'summary': 'str'},
            node_ids={'summarize', 'END'}, resources={'toolkit': {}, 'mcp': {}, 'agent': {}},
            requirement=REMOVE_SYSTEM,
        )
        patch = {'input_mapping': {'system': EMPTY,
                                   'task': {'type': 'fixed', 'value': 'Write about {topic}'}}}
        answer = {'summary': 's', 'node': patch, 'new_state': [], 'warnings': []}
        with pytest.raises(_validate.DraftInvalid):
            _validate.finalize(answer, target)


class TestRequestedChangesAreNotBlocked:
    def test_named_field_can_be_emptied(self):
        result = _finalize('llm', LLM_CURRENT, {'input_mapping': {'task': EMPTY}}, 'Clear the task')
        assert result.changed_paths == ['input_mapping.task']
        assert result.node['input_mapping']['task'] == EMPTY

    def test_named_field_can_change_type(self):
        result = _finalize('llm', LLM_CURRENT, {'input_mapping': {'task': TASK_AS_FIXED}},
                           'Make the task fixed text')
        assert result.changed_paths == ['input_mapping.task']

    def test_two_named_fields_can_both_change(self):
        new_system = {'type': 'fixed', 'value': 'You are a concise file librarian.'}
        patch = {'input_mapping': {'system': new_system, 'task': TASK_AS_FIXED}}
        result = _finalize('llm', LLM_CURRENT, patch, 'Shorten the system prompt and make the task fixed')
        assert result.changed_paths == ['input_mapping.system', 'input_mapping.task']

    def test_broad_request_may_rewrite_texts(self):
        """Edit prompt rule 6: a general request improves texts, so value rewrites are not guarded."""
        patch = {'input_mapping': {'system': {'type': 'fixed', 'value': 'You are a concise file librarian.'},
                                   'task': {'type': 'fstring', 'value': 'List the files: {input}'}}}
        result = _finalize('llm', LLM_CURRENT, patch, 'Make it better')
        assert result.changed_paths == ['input_mapping.system', 'input_mapping.task']

    def test_broad_request_still_cannot_switch_a_type(self):
        patch = {'input_mapping': {'system': {'type': 'fixed', 'value': 'You are a concise file librarian.'},
                                   'task': TASK_AS_FIXED}}
        result = _finalize('llm', LLM_CURRENT, patch, 'Make it better')
        assert result.changed_paths == ['input_mapping.system']
        assert result.node['input_mapping']['task'] == TASK


class TestGuardFunction:
    @pytest.fixture(scope='class')
    def guard(self):
        return load('utils.node_draft.guard')

    def test_drops_unrequested_entries_and_warns_once_per_field(self, guard):
        kept, warnings = guard.keep_unrequested(LLM_CURRENT, _task_patch(TASK_AS_FIXED), REMOVE_SYSTEM)
        assert kept == {'input_mapping': {'system': EMPTY}}
        assert len(warnings) == 1 and 'input_mapping.task' in warnings[0]

    def test_does_not_mutate_the_patch(self, guard):
        patch = _task_patch(TASK_AS_FIXED)
        guard.keep_unrequested(LLM_CURRENT, patch, REMOVE_SYSTEM)
        assert patch == _task_patch(TASK_AS_FIXED)

    def test_patch_entry_equal_to_current_is_not_a_change(self, guard):
        patch = _task_patch(TASK)
        kept, warnings = guard.keep_unrequested(LLM_CURRENT, patch, REMOVE_SYSTEM)
        assert kept == patch and warnings == []

    def test_any_word_of_the_key_names_it(self, guard):
        """Review finding 1: users say "output", not "default output"."""
        patch = {'default_output': 'END'}
        kept, _ = guard.keep_unrequested(ROUTER_CURRENT, patch, 'Change the output')
        assert kept == patch

    def test_unnamed_field_is_dropped_when_another_changed_field_is_named(self, guard):
        patch = {'default_output': 'END', 'condition': "{{ 'x' }}"}
        kept, warnings = guard.keep_unrequested(ROUTER_CURRENT, patch, 'Fix the condition')
        assert kept == {'condition': "{{ 'x' }}"}
        assert len(warnings) == 1 and 'default_output' in warnings[0]

    def test_plural_and_singular_name_the_same_field(self, guard):
        kept, warnings = guard.keep_unrequested(ROUTER_CURRENT, {'routes': []}, 'Remove the route')
        assert kept == {'routes': []} and warnings == []

    def test_broad_request_naming_an_unchanged_key_is_not_targeted(self, guard):
        """Review finding 2: "output" is an everyday word and a key, but the patch does not change it."""
        patch = _task_patch(TASK)
        patch['input_mapping']['system'] = {'type': 'fixed', 'value': 'You are brief.'}
        kept, warnings = guard.keep_unrequested(LLM_CURRENT, patch, 'Make the output shorter and clearer')
        assert kept == patch and warnings == []

    def test_lists_may_grow_or_change_without_being_named(self, guard):
        """Review finding 3, option A: only emptying a list is guarded."""
        patch = {'input': ['input', 'topic']}
        kept, warnings = guard.keep_unrequested(LLM_CURRENT, patch, 'Make the task also use topic')
        assert kept == patch and warnings == []

    def test_remove_all_tools_names_tool_names(self, guard):
        """Review finding 1. At guard level: finalize also strips unknown toolkits, which would hide a failure."""
        current = {**LLM_CURRENT, 'tool_names': {'jira': ['search']}}
        kept, warnings = guard.keep_unrequested(current, {'tool_names': None}, 'Remove all tools')
        assert kept == {'tool_names': None} and warnings == []

    def test_a_word_of_a_parent_key_does_not_name_its_children(self, guard):
        """"input" must not name every input_mapping child."""
        patch = {'input_mapping': {'task': TASK_AS_FIXED}}
        kept, _ = guard.keep_unrequested(LLM_CURRENT, patch, 'Summarize the input better')
        assert kept == {}

    def test_emptying_an_unnamed_list_is_still_dropped(self, guard):
        kept, warnings = guard.keep_unrequested(LLM_CURRENT, {'input': []}, 'Make the task shorter')
        assert kept == {} and len(warnings) == 1

    def test_unknown_shapes_pass_through(self, guard):
        kept, warnings = guard.keep_unrequested(LLM_CURRENT, {'input_mapping': 'oops'}, REMOVE_SYSTEM)
        assert kept == {'input_mapping': 'oops'} and warnings == []
