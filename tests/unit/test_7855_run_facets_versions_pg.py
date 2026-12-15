"""EliteaAI/elitea_issues#7855: the Version facets list every version that has runs, chat-only and deleted ones too.

`utils/run_facets.py` is loaded from source and its SQL runs on PostgreSQL against temporary copies of the tables it
reads (mapped stand-ins with the real table and column names), the way test_7682_run_outcome_pg.py does. The usage
plugin, which names the deleted versions, is replaced at the RPC boundary by a fake that records its calls.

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
    spec = importlib.util.spec_from_file_location(
        f'{package}.utils.run_facets', PLUGIN_ROOT / 'utils' / 'run_facets.py')
    module = importlib.util.module_from_spec(spec)
    module.__package__ = f'{package}.utils'
    sys.modules[f'{package}.utils.run_facets'] = module
    spec.loader.exec_module(module)
    return module


FACETS = _load_run_facets()
AGENT_ID = 10
PROJECT_ID = 6


@pytest.fixture
def session():
    from sqlalchemy.orm import Session
    engine = create_engine(PG_DSN)
    try:
        with engine.connect() as connection:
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


class FakeUsage:
    """The RPC manager: records the usage calls and answers with `names`, or fails with `error`."""

    def __init__(self, names=None, error=None):
        self.names, self.error, self.calls, self.timeouts = names or {}, error, [], []

    def timeout(self, seconds):
        self.timeouts.append(seconds)
        return self

    def usage_deleted_version_names(self, *args):
        self.calls.append(args)
        if self.error:
            raise self.error
        return self.names


def _versions(session, usage=None):
    visible = select(Conversation.id)
    return FACETS.run_facets(session, usage or FakeUsage(), PROJECT_ID, AGENT_ID, visible)['versions']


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


# --- the usage plugin names the deleted versions ------------------------------------------------------------------


def test_a_deleted_version_is_named_by_usage_and_only_the_unnamed_ids_are_asked(session):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    _chat(session, 1, 1)
    _chat(session, 2, 3)
    _chat(session, 3, 4)
    usage = FakeUsage(names={'3': 'v3'})

    assert _versions(session, usage) == [
        {'id': 1, 'name': 'base', 'deleted': False},
        {'id': 3, 'name': 'v3', 'deleted': True},
        {'id': 4, 'name': None, 'deleted': True},  # usage has no row for it: listed by id
    ]
    assert usage.calls == [(PROJECT_ID, AGENT_ID, [3, 4])]
    assert usage.timeouts == [FACETS.USAGE_TIMEOUT_SECONDS]


def test_usage_is_not_called_while_every_version_still_exists(session):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base'), (2, 'v2')"))
    _chat(session, 1, 1)
    _chat(session, 2, 2)
    usage = FakeUsage()

    assert [item['name'] for item in _versions(session, usage)] == ['base', 'v2']
    assert usage.calls == []


@pytest.mark.parametrize('failure', [TimeoutError('usage is slow'), ConnectionError('usage is down'),
                                     RuntimeError('usage is off')])
def test_a_usage_that_fails_leaves_the_deleted_version_listed_without_a_name(session, failure):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    _chat(session, 1, 1)
    _chat(session, 2, 3)

    assert _versions(session, FakeUsage(error=failure)) == [
        {'id': 1, 'name': 'base', 'deleted': False},
        {'id': 3, 'name': None, 'deleted': True},
    ]


@pytest.mark.parametrize('answer', [None, [], 'text', {'x': 'v'}, {'3': 7}, {'3': None}])
def test_an_answer_from_usage_that_is_not_a_map_of_names_names_nothing(session, answer):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    _chat(session, 1, 1)
    _chat(session, 2, 3)

    assert _versions(session, FakeUsage(names=answer)) == [
        {'id': 1, 'name': 'base', 'deleted': False},
        {'id': 3, 'name': None, 'deleted': True},
    ]


def test_a_missing_rpc_manager_names_nothing(session):
    session.execute(text("INSERT INTO application_versions VALUES (1, 'base')"))
    _chat(session, 1, 3)
    visible = select(Conversation.id)

    assert FACETS.run_facets(session, None, PROJECT_ID, AGENT_ID, visible)['versions'] == [
        {'id': 3, 'name': None, 'deleted': True},
    ]
