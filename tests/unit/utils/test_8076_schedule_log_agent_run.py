"""#8076: the run log of a schedule names the agent an Elitea Builder step ran."""
import pathlib
import sys
import types
from datetime import datetime, timedelta, timezone

import pytest

from fixtures.helpers import load_module_with_stubs

ROOT = pathlib.Path(__file__).resolve().parents[3]
PKG = 'plugins_8076.elitea_core'
START = datetime(2026, 12, 22, 10, 0, tzinfo=timezone.utc)


@pytest.fixture
def tool_event(monkeypatch, pylon_stubs):
    for name in ('plugins_8076', PKG, f'{PKG}.models', f'{PKG}.utils'):
        package = types.ModuleType(name)
        package.__path__ = []
        monkeypatch.setitem(sys.modules, name, package)
    for dotted, names in {
        'models.all': ('ApplicationVersion',),
        'models.conversation': ('Conversation',),
        'models.message_group': ('ConversationMessageGroup',),
        'models.message_trace_step': ('MessageTraceStep',),
        'utils.schedule_claim': ('EVENT_LIMIT',),
    }.items():
        module = types.ModuleType(f'{PKG}.{dotted}')
        module.__dict__.update(dict.fromkeys(names))
        monkeypatch.setitem(sys.modules, module.__name__, module)
    sys.modules[f'{PKG}.utils.schedule_claim'].TEXT_LIMIT = 500
    name = f'{PKG}.utils.schedule_run_detail'
    monkeypatch.delitem(sys.modules, name, raising=False)
    return load_module_with_stubs(ROOT / 'utils' / 'schedule_run_detail.py', name)._tool_event


def step(metadata):
    return types.SimpleNamespace(
        tool_name='post_elitea_core_builder_apply', attrs={'metadata': metadata}, output='', is_error=False,
        started_at=START, finished_at=START + timedelta(seconds=16))


def test_a_step_that_ran_an_agent_names_the_agent(tool_event):
    event = tool_event(step({'toolkit_name': 'Elitea Builder', 'ran_agent': 'Deck Writer'}))
    assert event['text'] == 'Run agent: Deck Writer (16000 ms)'
    assert (event['toolkit'], event['tool']) == ('Elitea Builder', 'post_elitea_core_builder_apply')


def test_any_other_step_keeps_its_tool_line(tool_event):
    event = tool_event(step({'toolkit_name': 'Elitea Builder'}))
    assert event['text'] == 'Tool call: Elitea Builder · post_elitea_core_builder_apply (16000 ms)'


def test_a_viewer_who_may_not_see_the_result_does_not_see_the_agent_name(tool_event):
    event = tool_event(step({'toolkit_name': 'Elitea Builder', 'ran_agent': 'Deck Writer'}), with_output=False)
    assert event['text'] == 'Tool call: Elitea Builder · post_elitea_core_builder_apply (16000 ms)'
