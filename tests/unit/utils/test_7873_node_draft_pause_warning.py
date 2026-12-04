"""EL-7873: a Printer / HITL draft warns that the node pauses the pipeline when the pipeline runs unattended.

AC-4 (schedule/webhook -> warning), AC-5 (chat -> none), AC-6 (added by the backend, not the model, no duplicates).
The schedule lookup itself is covered through the handler in integration/test_7325_generate_pipeline_node_draft_api.py.

Run via:
    python tests/run_tests.py unit/utils/test_7873_node_draft_pause_warning.py -v
"""
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(PLUGIN_ROOT / 'tests'))

from fixtures.node_draft import load  # noqa: E402  pylint: disable=C0413

_validate, _models, _context = (
    load('utils.node_draft.validate'), load('models.pd.node_draft'), load('utils.node_draft.context'),
)
DraftTarget, parse_pipeline = _models.DraftTarget, _context.parse_pipeline

PAUSE_WARNING = 'This node pauses the pipeline, so scheduled or webhook runs will stop here.'
PIPELINE_YAML = """
entry_point: summarize
nodes:
  - id: summarize
    type: llm
    transition: END
"""
PRINTER_NODE = {"input_mapping": {"printer": {"type": "fstring", "value": "Report: {issues}"}}, "transition": "END"}
HITL_NODE = {"user_message": {"type": "fixed", "value": "Approve?"},
             "routes": {"approve": "summarize", "edit": "summarize", "reject": "END"},
             "edit_state_key": "issues", "input": []}
LLM_NODE = {"input": ["issues"], "output": ["summary"], "transition": "END",
            "input_mapping": {"task": {"type": "fstring", "value": "Summarize {issues}"}}}


def _finalize(node_type, node, **target_kwargs):
    target = DraftTarget(
        node_id="step", node_type=node_type, mode="build", current={"id": "step", "type": node_type},
        state={"input": "str", "messages": "list", "issues": "list"},
        node_ids={"summarize", "END", "step"}, resources={}, **target_kwargs,
    )
    answer = {"summary": "s", "node": node, "new_state": [], "warnings": []}
    return types.SimpleNamespace(**_validate.finalize(answer, target).model_dump())


class TestUnattendedFromSchedule:
    """T1: a version with an enabled schedule or webhook is unattended even when the trigger is chat."""

    def test_active_schedule_makes_the_pipeline_unattended(self):
        parsed = parse_pipeline(PIPELINE_YAML, node_id="summarize", trigger="chat_message", has_active_schedule=True)
        assert parsed.unattended is True

    def test_no_schedule_and_chat_trigger_stays_attended(self):
        parsed = parse_pipeline(PIPELINE_YAML, node_id="summarize", trigger="chat_message", has_active_schedule=False)
        assert parsed.unattended is False

    def test_the_schedule_flag_defaults_to_off(self):
        assert parse_pipeline(PIPELINE_YAML, node_id="summarize", trigger="chat_message").unattended is False


class TestPauseWarning:
    @pytest.mark.parametrize("node_type, node", [("printer", PRINTER_NODE), ("hitl", HITL_NODE)])
    def test_unattended_printer_and_hitl_get_the_warning(self, node_type, node):
        assert PAUSE_WARNING in _finalize(node_type, node, unattended=True).warnings

    @pytest.mark.parametrize("node_type, node", [("printer", PRINTER_NODE), ("hitl", HITL_NODE)])
    def test_attended_pipeline_gets_no_warning(self, node_type, node):
        assert PAUSE_WARNING not in _finalize(node_type, node, unattended=False).warnings

    def test_a_node_that_does_not_pause_gets_no_warning(self):
        assert PAUSE_WARNING not in _finalize("llm", LLM_NODE, unattended=True).warnings

    def test_the_warning_is_added_once_when_the_model_wrote_it_too(self):
        target = DraftTarget(
            node_id="step", node_type="printer", mode="build", current={"id": "step", "type": "printer"},
            state={"input": "str", "messages": "list", "issues": "list"},
            node_ids={"summarize", "END", "step"}, resources={}, unattended=True,
        )
        answer = {"summary": "s", "node": PRINTER_NODE, "new_state": [], "warnings": [PAUSE_WARNING]}
        warnings = _validate.finalize(answer, target).warnings
        assert warnings.count(PAUSE_WARNING) == 1
