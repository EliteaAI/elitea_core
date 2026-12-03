"""EL-7011 US-16 R2.1 to R2.3: the schedule filter of the conversation list.

The RPC and the API module are loaded from source with fake neighbours. The RPC runs on a
recording session over real SQLAlchemy columns, so the test compiles the filters it adds.
"""
import contextlib
import json
import os
import pathlib
import re
import sys
import types
from collections import namedtuple
from unittest import mock

import pytest
from pydantic import BaseModel
from fixtures.helpers import load_module_with_stubs
from unit.models.test_7011_execution_type import META_SHAPES
from sqlalchemy import Boolean, Integer, String, create_engine, select, text
from sqlalchemy.exc import OperationalError, ProgrammingError
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = 'plugins.elitea_core'
PROJECT_ID = 7
CALLER_ID = 42
SCHEDULE_FILTER = (
    "chat_conversations.id IN (SELECT entity_schedule_runs.conversation_id FROM entity_schedule_runs "
    "WHERE entity_schedule_runs.schedule_id = 5)"
)


class Base(DeclarativeBase):
    pass


class Conversation(Base):
    __tablename__ = 'chat_conversations'
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String)
    source: Mapped[str] = mapped_column(String)
    is_private: Mapped[bool] = mapped_column(Boolean)
    meta: Mapped[dict] = mapped_column(JSONB)
    created_at: Mapped[int] = mapped_column(Integer)


class EntityScheduleRun(Base):
    __tablename__ = 'entity_schedule_runs'
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    schedule_id: Mapped[int] = mapped_column(Integer)
    conversation_id: Mapped[int] = mapped_column(Integer)
    trigger: Mapped[str] = mapped_column(String)
    status: Mapped[str] = mapped_column(String)
    version_id: Mapped[int] = mapped_column(Integer)
    form: Mapped[dict] = mapped_column(JSONB)
    requested_by: Mapped[int] = mapped_column(Integer)
    events: Mapped[list] = mapped_column(JSONB)


class EntitySchedule(Base):
    __tablename__ = 'entity_schedules'
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String)
    created_by: Mapped[int] = mapped_column(Integer)


class Participant(Base):
    __tablename__ = 'chat_participants'
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    entity_name: Mapped[str] = mapped_column(String)
    entity_meta: Mapped[dict] = mapped_column(JSONB)


class ParticipantMapping(Base):
    __tablename__ = 'chat_participant_mappings'
    conversation_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    participant_id: Mapped[int] = mapped_column(Integer, primary_key=True)


class FakeQuery:
    """Chainable query that remembers its target and every filter it received."""

    def __init__(self, target):
        self.target, self.clauses = target, []

    def where(self, *clauses):
        self.clauses.extend(clauses)
        return self

    filter = where

    def count(self):
        return 0

    def all(self):
        return []

    def subquery(self):
        return select(Participant.id).scalar_subquery()

    def __getattr__(self, name):  # distinct, join, order_by, limit, offset
        return lambda *args, **kwargs: self

    def sql(self):
        return ' AND '.join(
            str(c.compile(dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True}))
            for c in self.clauses
        )


class FakeSession:
    def __init__(self):
        self.queries = []

    def query(self, target):
        self.queries.append(FakeQuery(target))
        return self.queries[-1]

    @property
    def base(self):
        return next(q for q in self.queries if q.target is Conversation)

    @property
    def participant_query(self):
        return next(q for q in self.queries if q.target is Participant.id)


class FuzzyModule(types.ModuleType):
    """A stub module where any imported name is a mock."""

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return mock.MagicMock(name=name)


def _package(name):
    module = types.ModuleType(name)
    module.__path__ = []
    sys.modules[name] = module


def _fuzzy(name):
    sys.modules[name] = FuzzyModule(name)


def _install_packages():
    for name in ('plugins', PACKAGE, f'{PACKAGE}.rpc', f'{PACKAGE}.api', f'{PACKAGE}.api.v2',
                 f'{PACKAGE}.models', f'{PACKAGE}.models.pd', f'{PACKAGE}.utils', 'pylon', 'pylon.core'):
        _package(name)
    sys.modules['pylon.core.tools'] = types.SimpleNamespace(
        web=types.SimpleNamespace(rpc=lambda *args, **kwargs: (lambda func: func)),
        log=mock.MagicMock(),
    )


@pytest.fixture
def rpc_module(isolated_sys_modules):
    _install_packages()
    session = FakeSession()
    sys.modules['tools'] = types.SimpleNamespace(
        db=types.SimpleNamespace(get_session=contextlib.contextmanager(lambda project_id: (yield session))),
        config=mock.MagicMock(), auth=mock.MagicMock(), serialize=mock.MagicMock(),
        rpc_tools=mock.MagicMock(), MinioClient=mock.MagicMock(), this=mock.MagicMock(),
    )
    for name in ('models.all', 'utils.sio_utils', 'models.enums.all', 'models.pd.conversation', 'models.pd.participant',
                 'models.pd.message',
                 'models.message_group', 'models.message_items.text', 'utils.conversation_utils',
                 'utils.participant_utils', 'utils.chat_feature_flags', 'utils.context_analytics',
                 'utils.exceptions', 'utils.model_defaults', 'utils.chat_usage',
                 'utils.context_window', 'utils.skill_run_history', 'utils.skill_scratch', 'utils.internal_tools',
                 'utils.running_conversations', 'utils.run_outcome', 'utils.run_tool_names', 'utils.schedule_runs'):
        _fuzzy(f'{PACKAGE}.{name}')
    _package(f'{PACKAGE}.models.enums')
    _package(f'{PACKAGE}.models.message_items')
    _fuzzy(f'{PACKAGE}.models.enums.all')
    _fuzzy(f'{PACKAGE}.models.message_items.text')
    sys.modules[f'{PACKAGE}.models.conversation'] = types.SimpleNamespace(Conversation=Conversation)
    sys.modules[f'{PACKAGE}.models.folder'] = types.SimpleNamespace(ConversationFolder=mock.MagicMock())
    sys.modules[f'{PACKAGE}.models.entity_schedule'] = types.SimpleNamespace(
        EntitySchedule=EntitySchedule, EntityScheduleRun=EntityScheduleRun,
        RUN_FORM=EntityScheduleRun.__table__.c.form, RUN_APPLICATION_ID=None,
        ACTIVE_STATUSES=('running', 'waiting_for_approval'))
    _fuzzy(f'{PACKAGE}.models.pd.entity_schedule')
    # The real module, so the error-code tests below break when its psycopg3 `sqlstate` branch goes
    load_module_with_stubs(PLUGIN_ROOT / 'utils' / 'schedule_test_runs.py', f'{PACKAGE}.utils.schedule_test_runs')
    sys.modules[f'{PACKAGE}.models.participants'] = types.SimpleNamespace(
        Participant=Participant, ParticipantMapping=ParticipantMapping)
    load_module_with_stubs(PLUGIN_ROOT / 'models' / 'pd' / 'schedule_list.py', f'{PACKAGE}.models.pd.schedule_list')
    # The real module, so the execution type filter reads the same TriggerType values as the list rows
    load_module_with_stubs(PLUGIN_ROOT / 'utils' / 'pipeline_execution.py', f'{PACKAGE}.utils.pipeline_execution')
    module = load_module_with_stubs(PLUGIN_ROOT / 'rpc' / 'chat_conversation.py',
                                    f'{PACKAGE}.rpc.chat_conversation')
    module.session = session
    return module


def _list(rpc_module, **kwargs):
    kwargs.setdefault('is_admin', False)
    result = rpc_module.RPC().list_conversations_rpc(PROJECT_ID, CALLER_ID, **kwargs)
    assert result == {'total': 0, 'rows': []}
    return rpc_module.session


def test_rpc_keeps_the_conversations_of_the_schedule_runs(rpc_module):
    session = _list(rpc_module, schedule_id=5)
    assert SCHEDULE_FILTER in ' '.join(session.base.sql().split())


def test_7011_r2_1_rpc_without_schedule_id_adds_no_schedule_filter(rpc_module):
    session = _list(rpc_module)
    assert 'schedule_id' not in session.base.sql()


@pytest.mark.parametrize('is_admin', [False, True])
def test_7011_r2_2_rpc_keeps_participant_and_private_filters(rpc_module, is_admin):
    """TC-US16-06: the participant and private filters stay next to the schedule filter."""
    session = _list(rpc_module, schedule_id=5, is_admin=is_admin)
    base = ' '.join(session.base.sql().split())
    assert SCHEDULE_FILTER in base
    assert 'chat_conversations.id IN' in base
    # The caller's own chats always count; an admin also gets everyone's runs, never other people's chats (#7757)
    assert '= 42' in session.participant_query.sql()
    assert any('chat_conversations.is_private = false' in q.sql() for q in session.queries)
    assert any('single_participant' in q.sql() for q in session.queries) is is_admin


def _skill_list(rpc_module, participant_id, entity_project_id):
    # The skill branch reads two helpers that live in another module; they only need to be valid SQL parts
    rpc_module.ParticipantTypes = types.SimpleNamespace(skill=types.SimpleNamespace(value='skill'),
                                                        user=types.SimpleNamespace(value='user'))
    rpc_module.openable_skill_chat_ids = lambda session, participant_id, entity_project_id, user_id: select(
        Conversation.id)
    rpc_module.skill_run_started_at = lambda session, participant_id, entity_project_id: Conversation.created_at
    session = _list(rpc_module, participant_id=participant_id, entity_name='skill',
                    entity_project_id=entity_project_id)
    return ' '.join(session.base.sql().split())


def test_the_participant_filter_compares_the_meta_id_as_text(rpc_module):
    sql = ' '.join(_list(rpc_module, participant_id=70, entity_name='application').base.sql().split())
    assert "->> 'id') AS VARCHAR) = '70'" in sql
    assert 'AS INTEGER' not in sql


def test_the_skill_owner_project_filter_compares_as_text(rpc_module):
    sql = _skill_list(rpc_module, participant_id=70, entity_project_id=9)
    assert "->> 'project_id') AS VARCHAR) = '9'" in sql
    assert "->> 'id') AS VARCHAR) = '70'" in sql
    assert 'AS INTEGER' not in sql


class Args(dict):
    """The part of the Werkzeug query-args API the endpoint uses."""

    def get(self, key, default=None, type=None):
        if key not in self:
            return default
        try:
            return type(self[key]) if type else self[key]
        except ValueError:
            return default


@pytest.fixture
def api(isolated_sys_modules):
    _install_packages()
    calls = []
    rpc = types.SimpleNamespace(
        timeout=lambda seconds: rpc,
        admin_check_user_is_admin=lambda project_id, user_id: False,
        chat_list_conversations_rpc=lambda **kwargs: calls.append(kwargs) or {'total': 0, 'rows': []},
    )
    flask = types.ModuleType('flask')
    flask.request = types.SimpleNamespace(args=Args())
    sys.modules['flask'] = flask
    sys.modules['tools'] = types.SimpleNamespace(
        api_tools=types.SimpleNamespace(APIModeHandler=type('APIModeHandler', (), {}),
                                        APIBase=type('APIBase', (), {}),
                                        with_modes=lambda urls: urls,
                                        endpoint_metrics=lambda func: func),
        auth=types.SimpleNamespace(
            decorators=types.SimpleNamespace(check_api=lambda spec: (lambda func: func)),
            current_user=lambda: {'id': CALLER_ID},
        ),
        config=mock.MagicMock(), db=mock.MagicMock(), MinioClient=mock.MagicMock(),
        rpc_tools=types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(rpc=rpc)),
        register_openapi=lambda **meta: (lambda func: func),
        serialize=mock.MagicMock(),
    )
    for name in ('models.pd.conversation', 'utils.conversation_utils', 'utils.skill_participant_utils',
                 'utils.constants'):
        _fuzzy(f'{PACKAGE}.{name}')
    load_module_with_stubs(PLUGIN_ROOT / 'models' / 'pd' / 'schedule_list.py', f'{PACKAGE}.models.pd.schedule_list')
    module = load_module_with_stubs(PLUGIN_ROOT / 'api' / 'v2' / 'conversations.py',
                                    f'{PACKAGE}.api.v2.conversations')
    return types.SimpleNamespace(args=flask.request.args, calls=calls, module=module)


def _get(api, **args):
    api.args.update(args)
    return api.module.PromptLibAPI().get(project_id=PROJECT_ID)


def test_7011_r2_1_api_passes_the_integer_to_the_rpc(api):
    """TC-US16-05: the endpoint hands the parsed schedule_id to the list RPC."""
    _, status = _get(api, schedule_id='5')
    assert status == 200
    assert api.calls[0]['schedule_id'] == 5


def test_7011_r2_1_api_without_schedule_id_passes_none(api):
    _get(api)
    assert api.calls[0]['schedule_id'] is None


def test_the_api_passes_a_comma_list_of_schedule_ids_as_a_list(api):
    _, status = _get(api, schedule_id='3,5')
    assert status == 200
    assert api.calls[0]['schedule_id'] == [3, 5]


def test_the_rpc_matches_any_of_several_schedules(rpc_module):
    sql = ' '.join(_list(rpc_module, schedule_id=[3, 5]).base.sql().split())
    assert 'entity_schedule_runs.schedule_id IN (3, 5)' in sql


@pytest.mark.parametrize('value', ['abc', '', '1.5', ' 5', '5x', '-1', '٣', '3,', ',3', '3,x', ','.join(['1'] * 21)])
def test_7011_r2_3_api_rejects_a_non_integer_schedule_id(api, value):
    """TC-US16-07: a bad value answers 400 and the RPC is not called."""
    body, status = _get(api, schedule_id=value)
    assert status == 400
    assert body['field'] == 'schedule_id'
    assert body['error']
    assert api.calls == []


def _run_filter_sql(rpc_module, **kwargs):
    return ' '.join(_list(rpc_module, **kwargs).base.sql().split())


def test_run_options_share_one_semi_join_on_the_run_row_with_the_schedule(rpc_module):
    sql = _run_filter_sql(rpc_module, schedule_id=5, run_status='failed', run_trigger='cron',
                          run_version_id=9)
    assert (
        "chat_conversations.id IN (SELECT entity_schedule_runs.conversation_id FROM entity_schedule_runs "
        "WHERE entity_schedule_runs.schedule_id = 5 AND entity_schedule_runs.status = 'failed' "
        "AND entity_schedule_runs.trigger = 'cron' AND entity_schedule_runs.version_id = 9)"
    ) in sql
    assert sql.count('entity_schedule_runs.conversation_id') == 1


@pytest.mark.parametrize('trigger', ['cron', 'manual', 'test'])
def test_the_trigger_filter_compares_the_stored_trigger(rpc_module, trigger):
    sql = _run_filter_sql(rpc_module, run_trigger=trigger)
    assert f"entity_schedule_runs.trigger = '{trigger}'" in sql
    assert 'schedule_id' not in sql


def test_the_old_trigger_type_names_are_gone(rpc_module, api):
    assert not hasattr(rpc_module, 'RUN_TRIGGER_OF_TYPE')
    names = dir(sys.modules[f'{PACKAGE}.models.pd.schedule_list'])
    assert [n for n in names if n.startswith('RunTrigger')] == ['RunTrigger']


class RecordingRunQuery:
    """Query for the run records: it keeps the columns and the join kind, and returns fixed rows."""

    def __init__(self, columns, rows, error=None):
        self.columns, self.rows, self.error, self.outer = columns, rows, error, None

    def outerjoin(self, *args):
        self.outer = True
        return self

    def join(self, *args):
        self.outer = False
        return self

    def filter(self, *args):
        return self

    def all(self):
        if self.error:
            raise self.error
        return self.rows

    def selected_sql(self):
        return ' '.join(str(c.compile(dialect=postgresql.dialect())) for c in self.columns)


# A SQLAlchemy Row reads by name and by position: the fake rows do the same
RunRow = namedtuple('RunRow', 'id conversation_id schedule_id name status trigger requested_by')


class RunSession:
    """Session for `_schedule_runs`: the run query has seven columns, the form-name query has two."""

    def __init__(self, run_rows, form_rows, form_error=None):
        self.run_rows, self.form_rows, self.form_error, self.queries = run_rows, form_rows, form_error, []
        self.savepoints = []

    @contextlib.contextmanager
    def begin_nested(self):
        self.savepoints.append('open')
        try:
            yield
        except BaseException:
            self.savepoints[-1] = 'rolled back'
            raise
        self.savepoints[-1] = 'released'

    def query(self, *columns):
        if len(columns) == 7:
            self.queries.append(RecordingRunQuery(columns, [RunRow(*row) for row in self.run_rows]))
        else:
            self.queries.append(RecordingRunQuery(columns, self.form_rows, self.form_error))
        return self.queries[-1]


class RunRef(BaseModel):
    id: int
    schedule_id: int | None
    schedule_name: str | None
    status: str
    trigger: str
    decider_id: int | None = None


def test_a_run_without_a_schedule_is_listed_with_the_name_of_its_form(rpc_module):
    rpc_module.ScheduleRunRef = RunRef
    conversation = types.SimpleNamespace(id=4, meta={'schedule_run_id': 9})
    session = RunSession([(9, 4, None, 'Draft form name', 'success', 'test', 21)], [(9, 'Draft form name')])
    runs = rpc_module._schedule_runs(session, [conversation])
    assert session.queries[0].outer is True
    assert runs == {4: {'id': 9, 'schedule_id': None, 'schedule_name': 'Draft form name', 'status': 'success',
                        'trigger': 'test', 'decider_id': 21}}


def test_the_run_read_names_no_form_column_when_no_run_is_a_test_run(rpc_module):
    rpc_module.ScheduleRunRef = RunRef
    conversation = types.SimpleNamespace(id=4, meta={'schedule_run_id': 9})
    session = RunSession([(9, 4, 5, 'Nightly', 'success', 'cron', None)], [])
    runs = rpc_module._schedule_runs(session, [conversation])
    assert len(session.queries) == 1
    assert 'form' not in session.queries[0].selected_sql()
    assert runs[4]['schedule_name'] == 'Nightly'


def test_the_form_name_query_reads_only_the_runs_without_a_schedule(rpc_module):
    rpc_module.ScheduleRunRef = RunRef
    conversations = [types.SimpleNamespace(id=4, meta={'schedule_run_id': 9}),
                     types.SimpleNamespace(id=5, meta={'schedule_run_id': 10})]
    session = RunSession([(9, 4, 5, 'Nightly', 'success', 'cron', None), (10, 5, None, None, 'success', 'test', 3)],
                         [(10, 'Draft form name')])
    runs = rpc_module._schedule_runs(session, conversations)
    assert len(session.queries) == 2
    assert 'form' in session.queries[1].selected_sql()
    assert [runs[4]['schedule_name'], runs[5]['schedule_name']] == ['Nightly', 'Draft form name']


class DbOrig(Exception):
    def __init__(self, pgcode):
        super().__init__(pgcode)
        self.pgcode = pgcode


def _db_error(error_class, pgcode):
    return error_class('SELECT form', {}, DbOrig(pgcode))


class SqlstateOnly(Exception):
    """A psycopg3 error: it has `sqlstate` and no `pgcode`."""

    def __init__(self, sqlstate):
        super().__init__(sqlstate)
        self.sqlstate = sqlstate


def _real_error_code(rpc_module):
    return sys.modules[f'{PACKAGE}.utils.schedule_test_runs'].error_code


def test_error_code_reads_the_sqlstate_of_a_psycopg3_error(rpc_module):
    assert _real_error_code(rpc_module)(ProgrammingError('SELECT form', {}, SqlstateOnly('42703'))) == '42703'


def test_error_code_reads_the_pgcode_of_a_psycopg2_error(rpc_module):
    assert _real_error_code(rpc_module)(_db_error(ProgrammingError, '42703')) == '42703'


def test_error_code_is_none_when_the_error_has_no_code(rpc_module):
    assert _real_error_code(rpc_module)(ProgrammingError('SELECT form', {}, Exception('no code'))) is None


def test_a_psycopg3_missing_form_column_lists_the_test_run_without_a_name(rpc_module):
    rpc_module.ScheduleRunRef = RunRef
    conversation = types.SimpleNamespace(id=4, meta={'schedule_run_id': 9})
    session = RunSession([(9, 4, None, None, 'success', 'test', 3)], [],
                         form_error=ProgrammingError('SELECT form', {}, SqlstateOnly('42703')))
    runs = rpc_module._schedule_runs(session, [conversation])
    assert runs[4]['schedule_name'] is None
    assert session.savepoints == ['rolled back']


def test_a_missing_form_column_lists_the_test_run_without_a_name_and_logs_once(rpc_module):
    rpc_module.ScheduleRunRef = RunRef
    conversations = [types.SimpleNamespace(id=4, meta={'schedule_run_id': 9}),
                     types.SimpleNamespace(id=5, meta={'schedule_run_id': 10}),
                     types.SimpleNamespace(id=6, meta={'schedule_run_id': 11})]
    session = RunSession([(9, 4, None, None, 'success', 'test', 3), (10, 5, 5, 'Nightly', 'success', 'cron', None),
                          (11, 6, None, None, 'failed', 'test', 3)], [],
                         form_error=_db_error(ProgrammingError, '42703'))
    runs = rpc_module._schedule_runs(session, conversations)
    assert [runs[4]['schedule_name'], runs[5]['schedule_name'], runs[6]['schedule_name']] == [None, 'Nightly', None]
    assert [runs[4]['status'], runs[6]['status']] == ['success', 'failed']
    assert session.savepoints == ['rolled back']
    rpc_module.log.warning.assert_called_once()


@pytest.mark.parametrize('error', [_db_error(ProgrammingError, '42P01'), _db_error(OperationalError, '42703'),
                                   RuntimeError('boom')])
def test_another_error_of_the_form_name_query_still_raises(rpc_module, error):
    rpc_module.ScheduleRunRef = RunRef
    conversation = types.SimpleNamespace(id=4, meta={'schedule_run_id': 9})
    session = RunSession([(9, 4, None, None, 'success', 'test', 3)], [], form_error=error)
    with pytest.raises(type(error)):
        rpc_module._schedule_runs(session, [conversation])
    rpc_module.log.warning.assert_not_called()


def test_a_list_without_run_options_adds_no_run_filter(rpc_module):
    assert 'entity_schedule_runs' not in _run_filter_sql(rpc_module)


@pytest.mark.parametrize(('args', 'field'), [
    ({'status': 'done'}, 'status'), ({'trigger': 'scheduled'}, 'trigger'), ({'trigger': ''}, 'trigger'),
    ({'version_id': 'x'}, 'version_id'), ({'version_id': '0'}, 'version_id'),
])
def test_an_unknown_run_option_is_400_and_the_rpc_is_not_called(api, args, field):
    body, status = _get(api, **args)
    assert (status, body['code'], body['field']) == (400, 'invalid_input', field)
    assert api.calls == []


def test_valid_run_options_reach_the_rpc(api):
    _, status = _get(api, status='running', trigger='test', version_id='12', schedule_id='5')
    assert status == 200
    assert {k: api.calls[0][k] for k in ('schedule_id', 'run_status', 'run_trigger', 'run_version_id')} == {
        'schedule_id': 5, 'run_status': 'running', 'run_trigger': 'test', 'run_version_id': 12}


def test_the_trigger_option_does_not_take_the_old_query_name(api):
    _get(api, trigger_type='test')
    assert api.calls[0]['run_trigger'] is None


STORED_TYPE = "chat_conversations.meta ->> 'execution_type'"


@pytest.mark.parametrize('execution_type', ['api', 'mcp'])
def test_the_execution_type_filter_compares_the_stored_type(rpc_module, execution_type):
    sql = _run_filter_sql(rpc_module, execution_type=execution_type)
    assert f"({STORED_TYPE}) = '{execution_type}'" in sql
    assert 'entity_schedule_runs' not in sql


def test_the_chat_filter_keeps_the_rows_that_read_as_chat_without_a_stored_type(rpc_module):
    """A row without a known stored type and without scheduled_run lists as chat: the filter keeps it too."""
    sql = _run_filter_sql(rpc_module, execution_type='chat')
    assert f"({STORED_TYPE}) = 'chat'" in sql
    assert f"({STORED_TYPE}) IS NULL" in sql
    assert (f"({STORED_TYPE}) NOT IN ('chat', 'api', 'mcp', 'webhook', 'scheduled', 'schedule_manual', "
            "'manual', 'schedule_test')") in sql
    # SQLAlchemy 2.0 renders the JSONB index as `-> 'key'`, 2.1 as `['key']`: both read the same value
    assert re.search(r"jsonb_typeof\(\(?chat_conversations\.meta(?: -> 'scheduled_run'|\['scheduled_run'\])\)?\) "
                     r"IS DISTINCT FROM 'boolean' OR "
                     r"\(chat_conversations\.meta ->> 'scheduled_run'\) IS DISTINCT FROM 'true'", sql)
    assert 'entity_schedule_runs' not in sql


def test_the_chat_filter_excludes_every_known_type_but_chat(rpc_module):
    trigger_type = sys.modules[f'{PACKAGE}.utils.pipeline_execution'].TriggerType
    sql = _run_filter_sql(rpc_module, execution_type='chat')
    for value in trigger_type.VALUES:
        assert f"'{value}'" in sql


def test_a_list_without_an_execution_type_reads_no_stored_type(rpc_module):
    assert 'execution_type' not in _run_filter_sql(rpc_module)


def test_the_execution_type_combines_with_the_run_options(rpc_module):
    sql = _run_filter_sql(rpc_module, execution_type='api', run_status='failed')
    assert f"({STORED_TYPE}) = 'api'" in sql
    assert "entity_schedule_runs.status = 'failed'" in sql


RUN_OF_TRIGGER = "chat_conversations.id IN (SELECT entity_schedule_runs.conversation_id FROM entity_schedule_runs WHERE {})"


def test_7852_event_options_of_different_kinds_are_or_ed(rpc_module):
    """Chat (an execution type) together with Manual (a run trigger) lists both kinds, not their intersection."""
    sql = _run_filter_sql(rpc_module, run_trigger='manual', execution_type='chat')
    assert RUN_OF_TRIGGER.format("entity_schedule_runs.trigger = 'manual'") in sql
    assert f"({STORED_TYPE}) = 'chat'" in sql
    run_at = sql.index("entity_schedule_runs.trigger = 'manual'")
    chat_at = sql.index(f"({STORED_TYPE}) = 'chat'")
    between = sql[run_at:chat_at]
    assert ') OR (' in between or ' OR ' in between


def test_7852_webhook_option_also_keeps_the_rows_listed_as_webhook(rpc_module):
    """A sample run (stored trigger test) and an old webhook run (no run record) both list as Webhook."""
    sql = _run_filter_sql(rpc_module, run_trigger='webhook')
    assert RUN_OF_TRIGGER.format("entity_schedule_runs.trigger = 'webhook'") in sql
    assert f"({STORED_TYPE}) = 'webhook'" in sql
    assert ' OR ' in sql


@pytest.mark.parametrize('trigger', ['cron', 'manual', 'test'])
def test_7852_the_other_trigger_options_keep_matching_the_run_record_only(rpc_module, trigger):
    sql = _run_filter_sql(rpc_module, run_trigger=trigger)
    assert f"entity_schedule_runs.trigger = '{trigger}'" in sql
    assert "'webhook'" not in sql


def test_7852_webhook_with_another_trigger_adds_the_webhook_rows_once(rpc_module):
    sql = _run_filter_sql(rpc_module, run_trigger=['cron', 'webhook'])
    assert "entity_schedule_runs.trigger IN ('cron', 'webhook')" in sql
    assert sql.count(f"({STORED_TYPE}) = 'webhook'") == 1


def test_7852_status_still_holds_for_every_event_option(rpc_module):
    sql = _run_filter_sql(rpc_module, run_trigger='webhook', execution_type='chat', run_status='failed')
    # The run record branch, the webhook rows and the typed rows each read the status
    assert sql.count("entity_schedule_runs.status = 'failed'") == 3


def test_7852_schedule_and_version_hold_for_the_webhook_rows_too(rpc_module):
    sql = _run_filter_sql(rpc_module, run_trigger='webhook', schedule_id=5, run_version_id=9)
    assert sql.count('entity_schedule_runs.schedule_id = 5') == 2
    assert sql.count('entity_schedule_runs.version_id = 9') == 2


@pytest.mark.parametrize('value', ['chat', 'api', 'mcp'])
def test_a_valid_execution_type_reaches_the_rpc(api, value):
    _, status = _get(api, execution_type=value)
    assert status == 200
    assert api.calls[0]['execution_type'] == value


def test_a_list_without_an_execution_type_passes_none(api):
    _get(api)
    assert api.calls[0]['execution_type'] is None


@pytest.mark.parametrize('value', ['webhook', 'scheduled', 'schedule_manual', 'manual', 'CHAT', ''])
def test_an_unknown_execution_type_is_400_and_the_rpc_is_not_called(api, value):
    body, status = _get(api, execution_type=value)
    assert (status, body['code'], body['field']) == (400, 'invalid_input', 'execution_type')
    assert api.calls == []


def test_an_rpc_caller_cannot_filter_by_a_type_that_has_a_run_record(rpc_module):
    with pytest.raises(ValueError):
        rpc_module._execution_type_condition('scheduled')


PG_DSN = os.environ.get('ELITEA_7011_PG_DSN')


@pytest.mark.skipif(not PG_DSN, reason='ELITEA_7011_PG_DSN is not set')
@pytest.mark.parametrize('execution_type', ['chat', 'api', 'mcp'])
def test_the_filter_keeps_exactly_the_rows_the_column_shows_as_that_type(rpc_module, execution_type):
    """On PostgreSQL: the filter over every meta shape the column test reads, in a temporary table."""
    engine = create_engine(PG_DSN)
    try:
        with engine.connect() as conn:
            conn.execute(text('CREATE TEMPORARY TABLE chat_conversations (id integer, meta jsonb)'))
            for row_id, (meta, _) in enumerate(META_SHAPES):
                conn.execute(text('INSERT INTO chat_conversations VALUES (:id, CAST(:meta AS jsonb))'),
                             {'id': row_id, 'meta': json.dumps(meta)})
            kept = set(conn.scalars(
                select(Conversation.id).where(rpc_module._execution_type_condition(execution_type))))
    finally:
        engine.dispose()
    assert kept == {row_id for row_id, (_, shown) in enumerate(META_SHAPES) if shown == execution_type}


# --- EliteaAI/elitea_issues#7854 (AC-47a): a tool_name that is not a tool of the MCP is a 400 ------------------

def test_7854_the_api_answers_400_when_the_rpc_reports_unknown_tool_names(api):
    rpc = api.module.rpc_tools.RpcMixin().rpc
    rpc.chat_list_conversations_rpc = lambda **kwargs: {'total': 0, 'rows': [], 'unknown_tool_names': ['nope']}

    body, status = _get(api, tool_name='nope')

    assert status == 400
    assert body == {'code': 'invalid_input', 'error': 'tool_name is not a valid value', 'field': 'tool_name'}


def test_7854_the_api_passes_the_tool_name_and_the_toolkit_entity_to_the_rpc(api):
    _, status = _get(api, tool_name='getUser', entity_name='toolkit', entity_meta_id='7',
                     entity_meta_project_id='2')

    assert status == 200
    assert api.calls[0]['tool_name'] == 'getUser'
    assert api.calls[0]['entity_name'] == 'toolkit'
    assert api.calls[0]['participant_id'] == 7


def _toolkit_list(rpc_module, known, entity_project_id=PROJECT_ID, **kwargs):
    """Lists a toolkit history whose helper answers which of the asked names are unknown (the real one reads the DB)."""
    seen = []
    # A real subquery, as the list builds it: the check selects the conversation ids from it
    rpc_module._visible_conversation_ids = lambda session, user_id, is_admin: select(Conversation.id).subquery()
    # The enum module is a stub in this file: give it the real participant values the check compares with
    rpc_module.ParticipantTypes = types.SimpleNamespace(
        toolkit=types.SimpleNamespace(value='toolkit'), skill=types.SimpleNamespace(value='skill'),
        user=types.SimpleNamespace(value='user'))
    rpc_module.unknown_tool_names = lambda session, toolkit_id, wanted, visible: (
        seen.append((toolkit_id, visible)) or [name for name in wanted if name not in known])
    kwargs.setdefault('is_admin', False)
    result = rpc_module.RPC().list_conversations_rpc(
        PROJECT_ID, CALLER_ID, participant_id=7, entity_name='toolkit', entity_project_id=entity_project_id, **kwargs)
    return result, seen


@pytest.mark.parametrize('tool_name', ['nope', ['getUser', 'nope']])
def test_7854_a_name_that_is_not_a_tool_of_the_mcp_is_reported_not_listed(rpc_module, tool_name):
    result, seen = _toolkit_list(rpc_module, {'getUser', 'getPost'}, tool_name=tool_name)

    assert result == {'total': 0, 'rows': [], 'unknown_tool_names': ['nope']}
    assert seen[0][0] == 7  # the toolkit id, from the participant


def test_7854_the_names_are_checked_against_the_runs_the_caller_may_list(rpc_module):
    # The list's own visibility subquery goes to the check, so the answer never reveals a private run of someone else
    _, seen = _toolkit_list(rpc_module, {'getUser'}, tool_name='getUser')

    visible_sql = ' '.join(str(seen[0][1].compile(dialect=postgresql.dialect())).split())
    assert visible_sql.startswith('SELECT anon_1.id FROM (SELECT chat_conversations.id')


def test_7854_a_tool_of_the_mcp_is_filtered_as_before(rpc_module):
    result, _ = _toolkit_list(rpc_module, {'getUser', 'getPost'}, tool_name=['getUser', 'getPost'])

    assert 'unknown_tool_names' not in result
    rpc_module.tool_name_condition.assert_called_once_with(['getUser', 'getPost'])


def test_7854_a_toolkit_of_another_project_is_not_checked(rpc_module):
    # Its tool list lives in that project: reading it here would be wrong, and a 400 would reveal it
    result, seen = _toolkit_list(rpc_module, set(), entity_project_id=PROJECT_ID + 1, tool_name='anything')

    assert seen == []
    assert 'unknown_tool_names' not in result


def test_7854_a_history_of_something_else_than_a_toolkit_keeps_the_filter_unchecked(rpc_module):
    rpc_module.ParticipantTypes = types.SimpleNamespace(
        toolkit=types.SimpleNamespace(value='toolkit'), skill=types.SimpleNamespace(value='skill'),
        user=types.SimpleNamespace(value='user'))
    rpc_module.unknown_tool_names = lambda *args: pytest.fail('only an MCP toolkit history checks the names')
    result = rpc_module.RPC().list_conversations_rpc(
        PROJECT_ID, CALLER_ID, participant_id=7, entity_name='application', tool_name='anything', is_admin=False)

    assert 'unknown_tool_names' not in result
