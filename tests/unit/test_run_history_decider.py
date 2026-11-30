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
    """The run session plus the decider query and the live owner read; `scalar` is one query too."""

    def __init__(self, run_rows, live_rows=(), live_owner=OWNER, live_error=None, scalar_error=None,
                 failing_reads=None):
        super().__init__(run_rows, [])
        self.live_rows, self.live_owner, self.scalars = list(live_rows), live_owner, 0
        self.live_error, self.scalar_error, self.owner_reads = live_error, scalar_error, []
        # The numbers (1 is the first) of the owner reads that fail; None means every read fails when scalar_error is set
        self.failing_reads = failing_reads

    def query(self, *columns):
        if len(columns) == LIVE_COLUMNS:
            self.queries.append(LiveRunQuery(columns, self.live_rows, self.live_error))
            return self.queries[-1]
        return super().query(*columns)

    def scalar(self, statement):
        self.scalars += 1
        self.owner_reads.append(statement)
        if self.scalar_error and (self.failing_reads is None or self.scalars in self.failing_reads):
            raise self.scalar_error
        return self.live_owner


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
    rpc_module.started_owner_id = real.started_owner_id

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
    owner_read = str(session.owner_reads[0].compile(dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True}))
    assert 'created_by' in owner_read and 'entity_schedules.id = 5' in owner_read


@pytest.mark.parametrize('owner_id', ['12', True, None, 1.5, [12]])
def test_a_start_line_with_a_bad_owner_falls_back_to_the_live_owner(listed, owner_id):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'running', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None,
                                                              events=_started(owner_id))],
                             live_owner=NEW_OWNER)

    assert listed(session, _conversations(9))[109]['decider_id'] == NEW_OWNER


def test_a_failed_decider_query_lists_the_runs_without_a_live_decider(listed, logged_warnings):
    session = DeciderSession([(8, 108, None, None, 'waiting_for_approval', 'test', STARTER),
                              (9, 109, 5, 'Nightly', 'waiting_for_approval', 'cron', None)],
                             live_error=OperationalError('SELECT events', {}, Exception('connection lost')))

    runs = listed(session, _conversations(8, 9))

    assert (runs[108]['decider_id'], runs[109]['decider_id']) == (STARTER, None)
    assert session.savepoints[-1] == 'rolled back'   # the request's own transaction stays usable
    logged_warnings.assert_called_once()


def test_a_failed_owner_read_lists_the_runs_without_a_live_decider(listed, logged_warnings):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'running', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None, events=[])],
                             scalar_error=OperationalError('SELECT created_by', {}, Exception('connection lost')))

    assert listed(session, _conversations(9))[109]['decider_id'] is None
    assert session.savepoints == ['released', 'rolled back']   # the batch read stays; only the owner read rolls back
    logged_warnings.assert_called_once()


def test_one_failed_owner_read_keeps_the_deciders_of_the_other_runs(listed, logged_warnings):
    run_rows = [(i, 100 + i, 5, 'Nightly', 'running', 'cron', None) for i in (9, 10, 11)]
    live_rows = [types.SimpleNamespace(id=9, schedule_id=5, requested_by=None, events=[]),
                 types.SimpleNamespace(id=10, schedule_id=5, requested_by=None, events=[]),
                 types.SimpleNamespace(id=11, schedule_id=5, requested_by=None, events=_started(OWNER))]
    session = DeciderSession(run_rows, live_rows=live_rows, live_owner=NEW_OWNER, failing_reads=[1],
                             scalar_error=OperationalError('SELECT created_by', {}, Exception('connection lost')))

    runs = listed(session, _conversations(9, 10, 11))

    assert (runs[109]['decider_id'], runs[110]['decider_id'], runs[111]['decider_id']) == (None, NEW_OWNER, OWNER)
    assert session.savepoints == ['released', 'rolled back', 'released']
    logged_warnings.assert_called_once()


def test_runs_without_a_started_line_beyond_the_limit_get_no_decider(listed, rpc_module):
    count = rpc_module.OWNER_FALLBACK_LIMIT + 1
    ids = list(range(1, count + 1))
    run_rows = [(i, 100 + i, 5, 'Nightly', 'waiting_for_approval', 'cron', None) for i in ids]
    live_rows = [types.SimpleNamespace(id=i, schedule_id=5, requested_by=None, events=None) for i in ids]
    session = DeciderSession(run_rows, live_rows=live_rows, live_owner=NEW_OWNER)

    runs = listed(session, _conversations(*ids))

    assert session.scalars == rpc_module.OWNER_FALLBACK_LIMIT
    assert runs[100 + count - 1]['decider_id'] == NEW_OWNER
    assert runs[100 + count]['decider_id'] is None


def test_a_read_that_works_logs_no_warning(listed, logged_warnings):
    session = DeciderSession([(9, 109, 5, 'Nightly', 'running', 'cron', None)],
                             live_rows=[types.SimpleNamespace(id=9, schedule_id=5, requested_by=None,
                                                              events=_started(OWNER))])

    assert listed(session, _conversations(9))[109]['decider_id'] == OWNER
    assert session.savepoints == ['released']
    logged_warnings.assert_not_called()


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
