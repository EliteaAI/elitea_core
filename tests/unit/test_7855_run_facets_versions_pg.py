"""EliteaAI/elitea_issues#7855: the Version facets list every version that has runs, chat-only and deleted ones too.

`utils/run_facets.py` is loaded from source and its SQL runs on PostgreSQL against temporary copies of the tables it
reads (mapped stand-ins with the real table and column names), the way test_7682_run_outcome_pg.py does.

Set ELITEA_7011_PG_DSN to run them, for example:
    ELITEA_7011_PG_DSN=postgresql://centry:changeme@postgres:5432/run_history_test python -m pytest \
        tests/unit/test_7855_run_facets_versions_pg.py
"""
import importlib.util
import json
import os
import pathlib
import sys
import types

import pytest
from sqlalchemy import Boolean, Column, DateTime, Integer, MetaData, String, create_engine, select, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import declarative_base

PG_DSN = os.environ.get('ELITEA_7011_PG_DSN')
pytestmark = pytest.mark.skipif(not PG_DSN, reason='ELITEA_7011_PG_DSN is not set')

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]

Base = declarative_base(metadata=MetaData())


class Conversation(Base):
    __tablename__ = 'chat_conversations'
    id = Column(Integer, primary_key=True)
    meta = Column(JSONB, nullable=False, default=dict)


class EntitySchedule(Base):
    __tablename__ = 'entity_schedules'
    id = Column(Integer, primary_key=True)
    name = Column(String(128))
    trigger_kind = Column(String(16))
    application_id = Column(Integer)


class EntityScheduleRun(Base):
    __tablename__ = 'entity_schedule_runs'
    id = Column(Integer, primary_key=True)
    schedule_id = Column(Integer)
    conversation_id = Column(Integer)
    version_id = Column(Integer)


class ConversationMessageGroup(Base):
    __tablename__ = 'chat_message_group'
    id = Column(Integer, primary_key=True)
    conversation_id = Column(Integer)


class MessageTraceStep(Base):
    __tablename__ = 'chat_message_trace_step'
    id = Column(Integer, primary_key=True)
    message_group_id = Column(Integer)
    kind = Column(String(32))
    is_error = Column(Boolean)
    tool_name = Column(String(255))
    started_at = Column(DateTime(timezone=True))


class Application(Base):
    __tablename__ = 'applications'
    id = Column(Integer, primary_key=True)
    meta = Column(JSONB, nullable=True)


class ApplicationVersion(Base):
    __tablename__ = 'application_versions'
    id = Column(Integer, primary_key=True)
    name = Column(String(128))


def _version_labels(session, version_ids):
    """The stand-in of utils.schedule_run_detail.version_labels: a gone version has no key."""
    ids = {version_id for version_id in version_ids if version_id is not None}
    if not ids:
        return {}
    return dict(session.execute(
        select(ApplicationVersion.id, ApplicationVersion.name).where(ApplicationVersion.id.in_(ids))
    ).all())


def _log_stub():
    """`pylon.core.tools.log`, where pylon is not installed (the container has it, a bare checkout does not)."""
    try:
        import pylon.core.tools  # noqa: F401  pylint: disable=C0415,W0611
    except ImportError:
        import logging
        for name in ('pylon', 'pylon.core', 'pylon.core.tools'):
            sys.modules.setdefault(name, types.ModuleType(name))
        sys.modules['pylon.core.tools'].log = logging.getLogger('run_facets_test')


def _load_run_facets():
    _log_stub()
    package = 'run_facets_pg_under_test'
    pkg = types.ModuleType(package)
    pkg.__path__ = []
    sys.modules[package] = pkg
    for name, attrs in {
        'models.all': {'Application': Application},
        'models.conversation': {'Conversation': Conversation},
        'models.entity_schedule': {'EntitySchedule': EntitySchedule, 'EntityScheduleRun': EntityScheduleRun},
        'models.message_group': {'ConversationMessageGroup': ConversationMessageGroup},
        'models.message_trace_step': {'MessageTraceStep': MessageTraceStep},
        'utils.schedule_run_detail': {'version_labels': _version_labels},
    }.items():
        module = types.ModuleType(f'{package}.{name}')
        for attr, value in attrs.items():
            setattr(module, attr, value)
        sys.modules[f'{package}.{name}'] = module
    sys.modules[f'{package}.utils'] = types.ModuleType(f'{package}.utils')
    sys.modules[f'{package}.models'] = types.ModuleType(f'{package}.models')
    for name in ('deleted_versions', 'run_facets'):
        spec = importlib.util.spec_from_file_location(f'{package}.utils.{name}', PLUGIN_ROOT / 'utils' / f'{name}.py')
        module = importlib.util.module_from_spec(spec)
        module.__package__ = f'{package}.utils'
        sys.modules[f'{package}.utils.{name}'] = module
        spec.loader.exec_module(module)
    return module, sys.modules[f'{package}.utils.deleted_versions']


FACETS, DELETED = _load_run_facets()
AGENT_ID = 10
PROJECT_ID = 6


class _Shared:
    """The test connection as a context manager that is not closed on exit, so the fixture keeps using it."""

    def __init__(self, connection):
        self._connection = connection

    def __enter__(self):
        return self._connection

    def __exit__(self, *_):
        return False


@pytest.fixture
def session(monkeypatch):
    from sqlalchemy.orm import Session
    engine = create_engine(PG_DSN)
    try:
        with engine.connect() as connection:
            # The ledger is read on its own central connection in the app; here the same temporary tables serve it
            monkeypatch.setattr(DELETED, '_central_connection', lambda: _Shared(connection))
            connection.execute(text('CREATE TEMPORARY TABLE chat_conversations (id integer PRIMARY KEY, meta jsonb)'))
            connection.execute(text('CREATE TEMPORARY TABLE entity_schedules (id integer PRIMARY KEY, '
                                    'name text, trigger_kind text, application_id integer)'))
            connection.execute(text('CREATE TEMPORARY TABLE entity_schedule_runs (id integer PRIMARY KEY, '
                                    'schedule_id integer, conversation_id integer, version_id integer)'))
            connection.execute(text('CREATE TEMPORARY TABLE chat_message_group (id integer PRIMARY KEY, '
                                    'conversation_id integer)'))
            connection.execute(text('CREATE TEMPORARY TABLE chat_message_trace_step (id integer PRIMARY KEY, '
                                    'message_group_id integer, kind text, is_error boolean, tool_name text, '
                                    'started_at timestamptz)'))
            connection.execute(text('CREATE TEMPORARY TABLE usage_event (id serial PRIMARY KEY, project_id bigint, '
                                    'entity_type text, entity_id bigint, entity_version_id bigint, '
                                    'entity_name text, ts timestamptz)'))
            connection.execute(text('CREATE TEMPORARY TABLE applications (id integer PRIMARY KEY, meta jsonb)'))
            connection.execute(text('CREATE TEMPORARY TABLE application_versions (id integer PRIMARY KEY, '
                                    'name text)'))
            with Session(bind=connection) as db_session:
                yield db_session
    finally:
        engine.dispose()


def _chat(session, conversation_id, version_id, entity_id=AGENT_ID):
    meta = {'single_participant': {
        'entity_name': 'application', 'entity_meta': {'id': entity_id},
        'entity_settings': {'version_id': version_id},
    }}
    session.execute(text('INSERT INTO chat_conversations VALUES (:id, CAST(:meta AS jsonb))'),
                    {'id': conversation_id, 'meta': json.dumps(meta)})


def _run(session, run_id, conversation_id, version_id):
    session.execute(text('INSERT INTO entity_schedule_runs VALUES (:id, NULL, :conversation, :version)'),
                    {'id': run_id, 'conversation': conversation_id, 'version': version_id})


def _versions(session):
    visible = select(Conversation.id)
    return FACETS.run_facets(session, PROJECT_ID, AGENT_ID, visible)['versions']


def test_chat_only_and_deleted_versions_are_listed_with_the_ones_that_have_a_run_record(session):
    """RH Runner: base has a schedule run and a chat, v2 only a chat, v3 (deleted) only a chat."""
    for version_id, name in ((1, 'base'), (2, 'v2')):
        session.execute(text('INSERT INTO application_versions VALUES (:id, :name)'), {'id': version_id, 'name': name})
    _chat(session, 1, 1)
    _chat(session, 2, 1)
    _run(session, 1, 1, 1)
    _chat(session, 3, 2)
    _chat(session, 4, 3)  # v3 was deleted after its chat: no application_versions row

    assert _versions(session) == [
        {'id': 1, 'name': 'base', 'deleted': False},
        {'id': 2, 'name': 'v2', 'deleted': False},
        {'id': 3, 'name': None, 'deleted': True},
    ]


def test_a_deleted_version_is_named_by_the_name_saved_when_it_was_deleted(session):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    session.execute(text("INSERT INTO applications VALUES (:id, CAST(:meta AS jsonb))"),
                    {'id': AGENT_ID, 'meta': json.dumps({'default_version_id': 1})})
    _chat(session, 1, 1)
    _chat(session, 2, 3)
    DELETED.remember_deleted_version(session, Application.__table__, AGENT_ID, 3, 'v3')

    assert _versions(session) == [
        {'id': 1, 'name': 'base', 'deleted': False},
        {'id': 3, 'name': 'v3', 'deleted': True},
    ]


def test_saving_a_deleted_name_keeps_the_other_names_and_the_rest_of_meta(session):
    session.execute(text("INSERT INTO applications VALUES (:id, CAST(:meta AS jsonb))"),
                    {'id': AGENT_ID, 'meta': json.dumps({'default_version_id': 1})})
    for version_id, name in ((3, 'v3'), (4, "it's a \"v4\"")):
        DELETED.remember_deleted_version(session, Application.__table__, AGENT_ID, version_id, name)

    meta = session.execute(text('SELECT meta FROM applications WHERE id = :id'), {'id': AGENT_ID}).scalar()
    assert meta == {'default_version_id': 1, 'deleted_versions': {'3': 'v3', '4': "it's a \"v4\""}}


def test_saving_a_deleted_name_works_for_an_application_with_no_meta(session):
    session.execute(text('INSERT INTO applications VALUES (:id, NULL)'), {'id': AGENT_ID})
    DELETED.remember_deleted_version(session, Application.__table__, AGENT_ID, 3, 'v3')

    assert session.execute(text('SELECT meta FROM applications')).scalar() == {'deleted_versions': {'3': 'v3'}}


def test_a_version_of_another_entitys_chat_is_not_listed(session):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base'), (2, 'other')"))
    _chat(session, 1, 1)
    _chat(session, 2, 2, entity_id=99)

    assert [item['id'] for item in _versions(session)] == [1]


@pytest.mark.parametrize('stored', ['abc', '', '1; DROP TABLE x', '99999999999999'])
def test_a_version_id_that_is_not_a_whole_number_is_ignored(session, stored):
    """The meta is client-written text: a bad value is skipped, it does not fail the whole facets read."""
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    _chat(session, 1, 1)
    _chat(session, 2, stored)

    assert [item['id'] for item in _versions(session)] == [1]


def test_a_chat_without_a_version_in_its_meta_adds_nothing(session):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    session.execute(text('INSERT INTO chat_conversations VALUES (1, CAST(:meta AS jsonb))'), {'meta': json.dumps({
        'single_participant': {'entity_name': 'application', 'entity_meta': {'id': AGENT_ID}}})})
    _run(session, 1, 1, 1)

    assert [item['id'] for item in _versions(session)] == [1]


# --- the usage ledger names a version that was deleted before its name was saved ---------------------------------


def _usage(session, version_id, entity_name, ts, project_id=PROJECT_ID, entity_id=AGENT_ID, entity_type='application'):
    session.execute(text('INSERT INTO usage_event (project_id, entity_type, entity_id, entity_version_id, '
                         'entity_name, ts) VALUES (:p, :t, :e, :v, :n, CAST(:ts AS timestamptz))'),
                    {'p': project_id, 't': entity_type, 'e': entity_id, 'v': version_id, 'n': entity_name, 'ts': ts})


@pytest.mark.parametrize('ledger_name, expected', [
    ('RH Runner (v3)', 'v3'),
    ('Digest (EU) (v3)', 'v3'),
    ('Agent (release (2026))', 'release (2026)'),
    ('Agent ( spaced )', 'spaced'),
    ('Agent ()', None),
    ('Agent without a version', None),
    ('Agent (unclosed', None),
    ('', None),
    (None, None),
])
def test_the_version_name_is_the_last_pair_of_brackets_of_a_ledger_name(ledger_name, expected):
    assert DELETED.version_name_of(ledger_name) == expected


def test_a_version_deleted_before_its_name_was_saved_is_named_by_the_usage_ledger(session):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    _chat(session, 1, 1)
    _chat(session, 2, 3)
    _usage(session, 3, 'RH Runner (v3)', '2026-12-01 10:00:00+00')

    assert _versions(session) == [
        {'id': 1, 'name': 'base', 'deleted': False},
        {'id': 3, 'name': 'v3', 'deleted': True},
    ]


def test_the_saved_name_wins_over_the_ledger_and_the_newest_ledger_event_wins_among_events(session):
    session.execute(text("INSERT INTO applications VALUES (:id, CAST(:meta AS jsonb))"),
                    {'id': AGENT_ID, 'meta': json.dumps({'deleted_versions': {'3': 'saved'}})})
    _chat(session, 1, 3)
    _chat(session, 2, 4)
    _usage(session, 3, 'Agent (from ledger)', '2026-12-01 10:00:00+00')
    _usage(session, 4, 'Agent (old)', '2026-12-01 10:00:00+00')
    _usage(session, 4, 'Agent (new)', '2026-12-02 10:00:00+00')

    assert {item['id']: item['name'] for item in _versions(session)} == {3: 'saved', 4: 'new'}


def test_the_ledger_rows_of_another_project_or_agent_do_not_name_a_version(session):
    _chat(session, 1, 3)
    _usage(session, 3, 'Other project (v3)', '2026-12-01 10:00:00+00', project_id=PROJECT_ID + 1)
    _usage(session, 3, 'Other agent (v3)', '2026-12-01 10:00:00+00', entity_id=AGENT_ID + 1)
    _usage(session, 3, 'A skill (v3)', '2026-12-01 10:00:00+00', entity_type='skill')

    assert _versions(session) == [{'id': 3, 'name': None, 'deleted': True}]


def test_a_live_version_does_not_read_the_ledger(session, monkeypatch):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    _chat(session, 1, 1)
    monkeypatch.setattr(FACETS, 'ledger_version_names', lambda *args: pytest.fail('the ledger was read'))

    assert _versions(session) == [{'id': 1, 'name': 'base', 'deleted': False}]


def test_a_ledger_that_cannot_be_read_does_not_fail_the_facets(session, monkeypatch):
    """The usage plugin is off or its database is down: the deleted version stays listed, unnamed."""
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    _chat(session, 1, 1)
    _chat(session, 2, 3)

    def unreachable():
        raise ConnectionError('the central database is down')

    monkeypatch.setattr(DELETED, '_central_connection', unreachable)

    assert _versions(session) == [
        {'id': 1, 'name': 'base', 'deleted': False},
        {'id': 3, 'name': None, 'deleted': True},
    ]
