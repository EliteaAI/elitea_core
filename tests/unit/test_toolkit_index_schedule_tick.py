"""The schedule tick and Toolkit Index schedules: the type flag decides which entity types the tick claims.

The tick module is the real file; its steps are stand-ins that record their calls
(the `world` fixture of the tick test).
"""
import pytest
from unit.rpc import test_7011_tick_legacy_step as legacy_step

world = legacy_step.world  # the fixture of the tick test, bound here so pytest finds it


class IndexWorld:
    """The types the tick asked to claim."""

    def __init__(self, world, monkeypatch):
        self.claimed = []
        tick = world.module

        def select_due(session, entity_types, limit):
            self.claimed.append(list(entity_types))
            return []

        monkeypatch.setattr(tick, 'select_due_schedules', select_due)
        monkeypatch.setattr(tick, 'RUN_STARTERS', {'agent': print, 'pipeline': print, 'toolkit_index': print})


@pytest.fixture
def index(world, monkeypatch):  # noqa: F811 -- the imported fixture
    return IndexWorld(world, monkeypatch)


def test_the_tick_claims_toolkit_index_rows_unless_their_flag_is_off(world, index):
    world.tick()
    world.settings['toolkit_index_scheduling_enabled'] = False
    world.tick()
    assert index.claimed[0] == ['agent', 'pipeline', 'toolkit_index']
    assert index.claimed[-1] == ['agent', 'pipeline']


def test_the_toolkit_index_flag_leaves_the_agent_flag_alone(world, index):
    world.settings['agent_scheduling_enabled'] = False
    world.tick()
    assert index.claimed[0] == ['pipeline', 'toolkit_index']
