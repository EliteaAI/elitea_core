"""Run History rows carry `decider_id`: who answers the pause of the run behind the row.

`_schedule_runs` is loaded from source with the fakes of `test_7011_conversation_schedule_filter`. The session
counts its queries, so the test proves the extra read is one query bounded by the running and waiting run ids.
"""
import types

import pytest
from sqlalchemy.dialects import postgresql

from unit import test_7011_conversation_schedule_filter as filter_fixtures

# Bound as a module attribute: pytest finds the fixture here and ruff sees no unused import
rpc_module = filter_fixtures.rpc_module

STARTER, OWNER, NEW_OWNER = 21, 12, 99
LIVE_COLUMNS = 4  # id, schedule_id, requested_by, events: the second run query


class LiveRunQuery(filter_fixtures.RecordingRunQuery):
    """The decider query: it keeps the filter it got, so the test can compile it."""

    def __init__(self, columns, rows):
        super().__init__(columns, rows)
        self.clauses = []

    def filter(self, *clauses):
        self.clauses.extend(clauses)
        return self

    def where_sql(self):
        return ' '.join(str(c.compile(dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True}))
                        for c in self.clauses)


class DeciderSession(filter_fixtures.RunSession):
    """The run session plus the decider query and the live owner read; `scalar` is one query too."""

    def __init__(self, run_rows, live_rows=(), live_owner=OWNER):
        super().__init__(run_rows, [])
        self.live_rows, self.live_owner, self.scalars = list(live_rows), live_owner, 0

    def query(self, *columns):
        if len(columns) == LIVE_COLUMNS:
            self.queries.append(LiveRunQuery(columns, self.live_rows))
            return self.queries[-1]
        return super().query(*columns)

    def scalar(self, _statement):
        self.scalars += 1
        return self.live_owner


def _decider_of(session, run):
    """The rule of `run_decider_id`, with this session's owner read: a Test run is decided by its starter, a schedule
    run by the owner its start line names, else by the live owner."""
    if run.schedule_id is None:
        return run.requested_by
    started = next((e for e in run.events or [] if e.get('kind') == 'started'), None)
    owner_id = (started or {}).get('owner_id')
    return owner_id if isinstance(owner_id, int) else session.scalar(None)


@pytest.fixture
def listed(rpc_module):
    rpc_module.ScheduleRunRef = filter_fixtures.RunRef
    rpc_module.run_decider_id = _decider_of

    def run(session, conversations):
        return rpc_module._schedule_runs(session, conversations)   # pylint: disable=W0212
    return run


def _conversations(*run_ids):
    return [types.SimpleNamespace(id=100 + run_id, meta={'schedule_run_id': run_id}) for run_id in run_ids]


def _started(owner_id):
    return [{'kind': 'started', 'owner_id': owner_id}]


@pytest.mark.parametrize('status', ['success', 'running', 'waiting_for_approval', 'failed'])
def test_a_test_run_row_gets_its_starter_as_decider(listed, status):
    session = DeciderSession([(9, 109, None, None, status, 'test', STARTER)])

    runs = listed(session, _conversations(9))

    assert runs[109]['decider_id'] == STARTER
    assert session.scalars == 0
    assert not any(isinstance(q, LiveRunQuery) for q in session.queries)


def test_a_test_run_started_by_nobody_has_no_decider(listed):
    session = DeciderSession([(9, 109, None, None, 'waiting_for_approval', 'test', None)])

    assert listed(session, _conversations(9))[109]['decider_id'] is None


@pytest.mark.parametrize('status', ['success', 'failed', 'skipped', 'cancelled'])
def test_an_ended_schedule_run_has_no_decider(listed, status):
    session = DeciderSession([(9, 109, 5, 'Nightly', status, 'cron', None)])

    runs = listed(session, _conversations(9))

    assert runs[109]['decider_id'] is None
    assert len(session.queries) == 1


@pytest.mark.parametrize('status', ['running', 'waiting_for_approval'])
def test_a_running_or_waiting_schedule_run_gets_the_owner_of_its_start(listed, status):
    session = DeciderSession([(9, 109, 5, 'Nightly', status, 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None,
                                                              events=_started(OWNER))],
                             live_owner=NEW_OWNER)

    runs = listed(session, _conversations(9))

    assert runs[109]['decider_id'] == OWNER   # a change of owner after the start does not move this run
    assert session.scalars == 0


def test_a_run_without_a_started_line_gets_the_live_owner(listed):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'waiting_for_approval', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None, events=None)],
                             live_owner=NEW_OWNER)

    assert listed(session, _conversations(9))[109]['decider_id'] == NEW_OWNER


def test_a_full_page_costs_two_queries_and_one_more_for_a_run_without_a_started_line(listed):
    ids = list(range(1, 101))  # LIST_CONVERSATIONS_MAX_LIMIT rows
    run_rows = [(i, 100 + i, 5, 'Nightly', 'waiting_for_approval' if i % 2 else 'success', 'cron', None)
                for i in ids]
    live_rows = [types.SimpleNamespace(id=i, schedule_id=5, requested_by=None,
                                       events=None if i == 1 else _started(OWNER)) for i in ids if i % 2]
    session = DeciderSession(run_rows, live_rows=live_rows, live_owner=NEW_OWNER)

    runs = listed(session, _conversations(*ids))

    assert len(session.queries) == 2 and session.scalars == 1
    assert runs[101]['decider_id'] == NEW_OWNER
    assert runs[103]['decider_id'] == OWNER
    assert runs[102]['decider_id'] is None
    live_query = session.queries[1]
    assert live_query.where_sql().startswith('entity_schedule_runs.id IN (1, 3, 5, ')
    assert live_query.where_sql().count(',') == len(live_rows) - 1


def test_a_page_of_only_ended_runs_reads_no_decider(listed):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'success', 'cron', None),
                              (10, 110, 5, 'Nightly', 'failed', 'cron', None)])

    runs = listed(session, _conversations(9, 10))

    assert [runs[109]['decider_id'], runs[110]['decider_id']] == [None, None]
    assert len(session.queries) == 1


def test_a_page_without_runs_reads_nothing(listed):
    session = DeciderSession([])

    assert listed(session, [types.SimpleNamespace(id=1, meta={})]) == {}
    assert session.queries == []
