"""A Test run has no schedule, so its run log names the starter, not a schedule owner.

The account line comes from the real owner run starter (the fakes of `test_7011_run_starter_agent`); the decision
line comes from the real run writers on in-memory SQLite (the fixtures of `test_7011_schedule_runs_fail`).
"""
import sys
from datetime import UTC, datetime, timedelta
from types import ModuleType, SimpleNamespace

import pytest
from unit.utils import test_7011_run_starter_agent as starter_fixtures
from unit.utils import test_7011_schedule_runs_fail as writer_fixtures

# Bound as module attributes: pytest finds the fixtures here and ruff sees no unused import
world = starter_fixtures.world
runs = writer_fixtures.runs
session = writer_fixtures.session

STARTER = starter_fixtures.OWNER + 1
SCHEDULE_OWNER = starter_fixtures.OWNER
NOTICES = "plugins.elitea_core.utils.schedule_notifications"


@pytest.fixture(autouse=True)
def timing(monkeypatch):
    """The timing module the run writers import: the shared writer fixture finds it only when another suite loaded it
    first, so this file stands it in and runs alone as well."""
    stand_in = ModuleType(f"{starter_fixtures.PKG}.utils.schedule_timing")
    stand_in.DEFAULT_WEBHOOK_MAX_WAITING, stand_in.WEBHOOK_LIMIT_CEILING = 10, 1000
    stand_in.at_least_one = lambda _section, _key, default, _ceiling: default
    monkeypatch.setitem(sys.modules, stand_in.__name__, stand_in)


@pytest.fixture
def sent(monkeypatch):
    """The notice helpers a rejected run calls: they send nothing here."""
    stand_in = ModuleType(NOTICES)
    stand_in.notify_schedule_event = lambda *_args, **_kwargs: None
    stand_in.emit_schedule_run_finished = lambda *_args, **_kwargs: None
    monkeypatch.setitem(sys.modules, NOTICES, stand_in)


@pytest.fixture
def account_lines(world, monkeypatch):
    """The `account` line of the run log, with the real `_owner_label` and a fixed name lookup."""
    authors = SimpleNamespace(get_authors_data=lambda ids: [{"id": ids[0], "name": "Ann Smith"}])
    monkeypatch.setitem(sys.modules, f"{starter_fixtures.PKG}.utils.authors", authors)
    world.module._OWNER_LABELS.clear()   # pylint: disable=W0212
    lines = []
    world.module.run_event = lambda kind, text, *_args, **_fields: {"kind": kind, "text": text}
    world.module.record_run_events = lambda _pid, _rid, *events, **_kw: lines.extend(
        event["text"] for event in events if event["kind"] == "account")
    return lines


def _as_test_run(world):
    """A Test run is loaded with no schedule id, as `_load_test_run` builds it."""
    real_load = world.module._load   # pylint: disable=W0212

    def load(*args):
        loaded = real_load(*args)
        loaded.schedule.id = None
        return loaded
    world.module._load = load   # pylint: disable=W0212


@pytest.mark.parametrize(("trigger", "requested_by"), [("test", STARTER), ("test", SCHEDULE_OWNER)])
def test_a_test_run_account_line_names_the_test_run(world, account_lines, trigger, requested_by):
    world.run.trigger, world.run.requested_by = trigger, requested_by
    _as_test_run(world)

    starter_fixtures._run(world)   # pylint: disable=W0212

    assert account_lines == ["Account: Ann Smith (test run)"]


@pytest.mark.parametrize(("trigger", "requested_by", "label"), [
    ("cron", None, "Account: Ann Smith (schedule owner)"),
    ("manual", SCHEDULE_OWNER, "Account: Ann Smith (schedule owner)"),
    ("manual", STARTER, "Account: Ann Smith (admin)"),   # another user's Run now keeps the admin label
])
def test_a_schedule_run_account_line_keeps_its_role(world, account_lines, trigger, requested_by, label):
    world.run.trigger, world.run.requested_by = trigger, requested_by

    starter_fixtures._run(world)   # pylint: disable=W0212

    assert account_lines == [label]


def _waiting_test_run(runs, session):
    run = runs.EntityScheduleRun(schedule_id=None, trigger="test", status="waiting_for_approval",
                                 requested_by=STARTER)
    run.approval_expires_at = datetime.now(UTC) + timedelta(hours=24)
    session.add(run)
    session.flush()
    return run


def _decision(session, run):
    session.refresh(run)
    return next(event for event in run.events if event["kind"] == "decision")


@pytest.mark.parametrize(("decision", "text"), [
    ("approve", "Approved by the test run starter"),
    ("reject", "Rejected by the test run starter"),
])
def test_a_test_run_decision_names_the_test_run_starter(runs, session, sent, decision, text):
    run = _waiting_test_run(runs, session)

    runs.apply_schedule_decision(1, run.id, decision)

    event = _decision(session, run)
    assert (event["text"], event["by"]) == (text, STARTER)


@pytest.mark.parametrize(("decision", "text"), [
    ("approve", "Approved by the schedule owner"),
    ("reject", "Rejected by the schedule owner"),
])
def test_a_schedule_run_decision_keeps_the_schedule_owner_text(runs, session, sent, decision, text):
    schedule = writer_fixtures._schedule(runs, session, created_by=SCHEDULE_OWNER)   # pylint: disable=W0212
    run = writer_fixtures._run(runs, session, schedule, status="waiting_for_approval")   # pylint: disable=W0212
    run.approval_expires_at = datetime.now(UTC) + timedelta(hours=24)
    session.flush()

    runs.apply_schedule_decision(1, run.id, decision)

    assert _decision(session, run)["text"] == text
