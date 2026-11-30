"""Run History rows carry `decider_id`: who answers the pause of the run behind the row.

`_schedule_runs` is loaded from source with the fakes of `test_7011_conversation_schedule_filter`. The session
counts its queries, so the test proves the extra read is one query bounded by the running and waiting run ids.
"""
import sys
import types
from unittest import mock

import pytest
from fixtures.helpers import load_module_with_stubs
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError
from unit import test_7011_conversation_schedule_filter as filter_fixtures

# Bound as a module attribute: pytest finds the fixture here and ruff sees no unused import
rpc_module = filter_fixtures.rpc_module

STARTER, OWNER, NEW_OWNER = 21, 12, 99
LIVE_COLUMNS = 4  # id, schedule_id, requested_by, events: the second run query


class LiveRunQuery(filter_fixtures.RecordingRunQuery):
    """The decider query: it keeps the filter it got, so the test can compile it."""

    def __init__(self, columns, rows, error=None):
        super().__init__(columns, rows, error)
        self.clauses = []

    def filter(self, *clauses):
        self.clauses.extend(clauses)
        return self

    def where_sql(self):
        return ' '.join(str(c.compile(dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True}))
                        for c in self.clauses)


class DeciderSession(filter_fixtures.RunSession):
    """The run session plus the decider query; `execute` is the one read of the live owners of the schedules."""

    def __init__(self, run_rows, live_rows=(), live_owners=None, live_error=None, owner_error=None):
        super().__init__(run_rows, [])
        self.live_rows, self.live_owners = list(live_rows), {5: OWNER} if live_owners is None else live_owners
        self.live_error, self.owner_error, self.owner_reads = live_error, owner_error, []

    def query(self, *columns):
        if len(columns) == LIVE_COLUMNS:
            self.queries.append(LiveRunQuery(columns, self.live_rows, self.live_error))
            return self.queries[-1]
        return super().query(*columns)

    def execute(self, statement):
        self.owner_reads.append(statement)
        if self.owner_error:
            raise self.owner_error
        # A schedule that is gone has no row, like the database
        return types.SimpleNamespace(all=lambda: list(self.live_owners.items()))


@pytest.fixture
def listed(rpc_module):
    """`_schedule_runs` on the real `run_decider_id`: the list and the decision check share one rule."""
    rpc_module.ScheduleRunRef = filter_fixtures.RunRef
    sys.modules[f'{filter_fixtures.PACKAGE}.models.entity_schedule'].REFUSAL_STREAK = 3
    for name in ('error_text', 'schedule_claim', 'schedule_timing'):
        sys.modules[f'{filter_fixtures.PACKAGE}.utils.{name}'] = filter_fixtures.FuzzyModule(name)
    real = load_module_with_stubs(filter_fixtures.PLUGIN_ROOT / 'utils' / 'schedule_runs.py',
                                  f'{filter_fixtures.PACKAGE}.utils.schedule_runs')
    rpc_module.run_decider_id = real.run_decider_id
    rpc_module.schedule_owner_ids = real.schedule_owner_ids
    rpc_module.schedules_needing_owner = real.schedules_needing_owner

    def run(session, conversations):
        return rpc_module._schedule_runs(session, conversations)   # pylint: disable=W0212
    return run


@pytest.fixture
def logged_warnings(rpc_module):
    rpc_module.log = mock.MagicMock()
    return rpc_module.log.warning


def _conversations(*run_ids):
    return [types.SimpleNamespace(id=100 + run_id, meta={'schedule_run_id': run_id}) for run_id in run_ids]


def _started(owner_id):
    return [{'kind': 'started', 'owner_id': owner_id}]


@pytest.mark.parametrize('status', ['success', 'running', 'waiting_for_approval', 'failed'])
def test_a_test_run_row_gets_its_starter_as_decider(listed, status):
    session = DeciderSession([(9, 109, None, None, status, 'test', STARTER)])

    runs = listed(session, _conversations(9))

    assert runs[109]['decider_id'] == STARTER
    assert session.owner_reads == []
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
                             live_owners={5: NEW_OWNER})

    runs = listed(session, _conversations(9))

    assert runs[109]['decider_id'] == OWNER   # a change of owner after the start does not move this run
    assert session.owner_reads == []


def _sql(statement):
    return str(statement.compile(dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True}))


def test_a_run_without_a_started_line_gets_the_live_owner(listed):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'waiting_for_approval', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None, events=None)],
                             live_owners={5: NEW_OWNER})

    assert listed(session, _conversations(9))[109]['decider_id'] == NEW_OWNER
    owner_read = _sql(session.owner_reads[0])
    assert 'created_by' in owner_read and 'entity_schedules.id IN (5)' in owner_read


def test_a_run_whose_schedule_is_gone_has_no_decider(listed):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'waiting_for_approval', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None, events=None)],
                             live_owners={})

    assert listed(session, _conversations(9))[109]['decider_id'] is None


@pytest.mark.parametrize('owner_id', ['12', True, None, 1.5, [12]])
def test_a_start_line_with_a_bad_owner_falls_back_to_the_live_owner(listed, owner_id):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'running', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None,
                                                              events=_started(owner_id))],
                             live_owners={5: NEW_OWNER})

    assert listed(session, _conversations(9))[109]['decider_id'] == NEW_OWNER


def test_a_failed_decider_query_lists_the_runs_without_a_live_decider(listed, logged_warnings):
    session = DeciderSession([(8, 108, None, None, 'waiting_for_approval', 'test', STARTER),
                              (9, 109, 5, 'Nightly', 'waiting_for_approval', 'cron', None)],
                             live_error=OperationalError('SELECT events', {}, Exception('connection lost')))

    runs = listed(session, _conversations(8, 9))

    assert (runs[108]['decider_id'], runs[109]['decider_id']) == (STARTER, None)
    assert session.savepoints[-1] == 'rolled back'   # the request's own transaction stays usable
    logged_warnings.assert_called_once()


def test_a_failed_owner_read_keeps_the_deciders_of_the_runs_with_a_started_line(listed, logged_warnings):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'running', 'cron', None),
                              (10, 110, 5, 'Nightly', 'waiting_for_approval', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None, events=[]),
                                        types.SimpleNamespace(id=10, schedule_id=5, requested_by=None,
                                                              events=_started(OWNER))],
                             owner_error=OperationalError('SELECT created_by', {}, Exception('connection lost')))

    runs = listed(session, _conversations(9, 10))

    assert (runs[109]['decider_id'], runs[110]['decider_id']) == (None, OWNER)
    assert session.savepoints == ['released', 'rolled back']   # the request's own transaction stays usable
    logged_warnings.assert_called_once()


def test_runs_of_several_schedules_share_one_owner_read(listed):
    run_rows = [(9, 109, 5, 'Nightly', 'running', 'cron', None),
                (10, 110, 6, 'Weekly', 'waiting_for_approval', 'cron', None),
                (11, 111, 5, 'Nightly', 'waiting_for_approval', 'cron', None),
                (12, 112, 5, 'Nightly', 'running', 'cron', None)]
    live_rows = [types.SimpleNamespace(id=9, schedule_id=5, requested_by=None, events=None),
                 types.SimpleNamespace(id=10, schedule_id=6, requested_by=None, events=[]),
                 types.SimpleNamespace(id=11, schedule_id=5, requested_by=None, events=None),
                 types.SimpleNamespace(id=12, schedule_id=5, requested_by=None, events=_started(OWNER))]
    session = DeciderSession(run_rows, live_rows=live_rows, live_owners={5: NEW_OWNER, 6: STARTER})

    runs = listed(session, _conversations(9, 10, 11, 12))

    assert [runs[i]['decider_id'] for i in (109, 110, 111, 112)] == [NEW_OWNER, STARTER, NEW_OWNER, OWNER]
    assert len(session.owner_reads) == 1
    assert 'entity_schedules.id IN (5, 6)' in _sql(session.owner_reads[0])


def test_a_page_of_runs_without_a_started_line_gets_every_decider_in_one_read(listed):
    ids = list(range(1, 101))  # LIST_CONVERSATIONS_MAX_LIMIT rows
    run_rows = [(i, 100 + i, 5, 'Nightly', 'waiting_for_approval', 'cron', None) for i in ids]
    live_rows = [types.SimpleNamespace(id=i, schedule_id=5, requested_by=None, events=None) for i in ids]
    session = DeciderSession(run_rows, live_rows=live_rows, live_owners={5: NEW_OWNER})

    runs = listed(session, _conversations(*ids))

    assert len(session.owner_reads) == 1
    assert {run['decider_id'] for run in runs.values()} == {NEW_OWNER}


def test_a_read_that_works_logs_no_warning(listed, logged_warnings):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'running', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None,
                                                              events=_started(OWNER))])

    assert listed(session, _conversations(9))[109]['decider_id'] == OWNER
    assert session.savepoints == ['released']   # every run has a start line: no owner read, no second savepoint
    assert session.owner_reads == []
    logged_warnings.assert_not_called()


def test_a_full_page_costs_two_queries_and_one_more_for_a_run_without_a_started_line(listed):
    ids = list(range(1, 101))  # LIST_CONVERSATIONS_MAX_LIMIT rows
    run_rows = [(i, 100 + i, 5, 'Nightly', 'waiting_for_approval' if i % 2 else 'success', 'cron', None)
                for i in ids]
    live_rows = [types.SimpleNamespace(id=i, schedule_id=5, requested_by=None,
                                       events=None if i == 1 else _started(OWNER)) for i in ids if i % 2]
    session = DeciderSession(run_rows, live_rows=live_rows, live_owners={5: NEW_OWNER})

    runs = listed(session, _conversations(*ids))

    assert len(session.queries) == 2 and len(session.owner_reads) == 1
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
