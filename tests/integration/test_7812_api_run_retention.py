"""Retention of REST and MCP runs (#7812): which runs the sweep picks, and how it deletes them.

The real ``utils/api_run_retention.py`` runs against sqlite with the real conversation, message group and item
models (as the #7610 discard test does). The share token and eval run models are mirrored with the columns the
sweep reads; ``delete_conversations_rpc`` is replaced by a plain delete of the picked rows.

Run via:
    python tests/run_tests.py integration/test_7812_api_run_retention.py -v
"""
import importlib.util
import pathlib
import sys
import types
from contextlib import contextmanager
from datetime import datetime, timedelta

import pytest
from sqlalchemy import Boolean, Column, DateTime, ForeignKey, Integer, String, create_engine, event, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import DeclarativeBase, Session, relationship

create_engine('sqlite://').dispose()
_REAL_SQLALCHEMY = {k: v for k, v in sys.modules.items() if k == 'sqlalchemy' or k.startswith('sqlalchemy.')}

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'elitea_core_7812_api_run_retention'
NOW = datetime(2026, 12, 1, 12, 0, 0)


@compiles(JSONB, 'sqlite')
def _jsonb_as_json(type_, compiler, **kw):
    return 'JSON'


def _package(monkeypatch, name, **attrs):
    module = types.ModuleType(name)
    module.__path__ = []
    vars(module).update(attrs)
    monkeypatch.setitem(sys.modules, name, module)
    return module


def _load(monkeypatch, dotted, relative):
    spec = importlib.util.spec_from_file_location(dotted, PLUGIN_ROOT / relative)
    loaded = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, dotted, loaded)
    spec.loader.exec_module(loaded)
    return loaded


@pytest.fixture
def world(monkeypatch):
    for name, module in _REAL_SQLALCHEMY.items():
        monkeypatch.setitem(sys.modules, name, module)

    class Base(DeclarativeBase):
        pass

    config = types.SimpleNamespace(POSTGRES_TENANT_SCHEMA='tenant')
    _package(monkeypatch, PKG)
    _package(
        monkeypatch, f'{PKG}.models', db=types.SimpleNamespace(Base=Base), config=config,
        CONVERSATION_TABLE_NAME='chat_conversations', PARTICIPANT_TABLE_NAME='chat_participants',
        CONVERSATION_MESSAGE_GROUP_TABLE_NAME='chat_message_group', MESSAGE_ITEMS_TABLE_NAME='chat_message_items',
    )
    _package(monkeypatch, f'{PKG}.models.enums')
    _load(monkeypatch, f'{PKG}.models.enums.all', 'models/enums/all.py')
    _package(monkeypatch, f'{PKG}.models.message_items')
    models = types.SimpleNamespace()
    for attr, dotted, relative in (
        ('folder', 'folder', 'models/folder.py'),
        ('participants', 'participants', 'models/participants.py'),
        ('conversation', 'conversation', 'models/conversation.py'),
        ('item', 'message_items.base', 'models/message_items/base.py'),
        ('text', 'message_items.text', 'models/message_items/text.py'),
        ('group', 'message_group', 'models/message_group.py'),
    ):
        setattr(models, attr, _load(monkeypatch, f'{PKG}.models.{dotted}', relative))

    class ConversationShareToken(Base):
        __tablename__ = 'chat_conversation_share_tokens'
        __table_args__ = ({'schema': 'tenant'},)
        id = Column(Integer, primary_key=True)
        conversation_id = Column(ForeignKey('tenant.chat_conversations.id', ondelete='CASCADE'), nullable=False)
        is_revoked = Column(Boolean, nullable=False, default=False)
        expires_at = Column(DateTime, nullable=True)
        conversation = relationship('Conversation', back_populates='share_tokens')

    class EvalRun(Base):
        __tablename__ = 'eval_run'
        __table_args__ = ({'schema': 'tenant'},)
        id = Column(Integer, primary_key=True)
        trigger_type = Column(String(32), nullable=False)
        status = Column(String(16), nullable=False)
        snapshot = Column(JSONB, nullable=False, default=dict)

    _package(monkeypatch, f'{PKG}.models.all', ConversationShareToken=ConversationShareToken)
    _package(monkeypatch, f'{PKG}.models.evaluation', EvalRun=EvalRun)
    models.ShareToken, models.EvalRun = ConversationShareToken, EvalRun

    engine = create_engine('sqlite://').execution_options(schema_translate_map={'tenant': None})

    @event.listens_for(engine, 'connect')
    def _foreign_keys_on(conn, _record):
        conn.execute('PRAGMA foreign_keys=ON')

    Base.metadata.create_all(engine)

    @contextmanager
    def get_session(_project_id):
        with Session(engine) as session:
            yield session

    _package(monkeypatch, f'{PKG}.utils')
    running = _load(monkeypatch, f'{PKG}.utils.running_conversations', 'utils/running_conversations.py')
    monkeypatch.setattr(running, '_utc_now', lambda: NOW)
    retention = _load(monkeypatch, f'{PKG}.utils.api_run_retention', 'utils/api_run_retention.py')
    monkeypatch.setattr(retention, '_utc_now', lambda: NOW)

    deleted_calls, dropped = [], []

    def delete_conversations(project_id, ids, time_budget):
        deleted_calls.append((project_id, list(ids)))
        with Session(engine) as session:
            for conversation in session.query(models.conversation.Conversation).filter(
                    models.conversation.Conversation.id.in_(ids)):
                session.delete(conversation)
            session.commit()
        return {'deleted': len(ids), 'failed': 0, 'remaining': 0}

    yield types.SimpleNamespace(
        models=models, engine=engine, retention=retention, get_session=get_session,
        delete=delete_conversations, deleted_calls=deleted_calls,
        drop=lambda pid, threads: dropped.append((pid, list(threads))), dropped=dropped,
    )
    engine.dispose()


def _row(world, *, days_old, execution_type='api', source='agent', streaming=False, task=True,
         share=None, thread_id=None, answer_age=None):
    """A run row as #7610 writes it, created ``days_old`` days before NOW, with one answer group
    (``answer_age`` old, when the answer came later than the row, as a resumed run's does)."""
    m = world.models
    created = NOW - timedelta(days=days_old)
    answered = NOW - answer_age if answer_age is not None else created
    with Session(world.engine) as session:
        user = m.participants.Participant(entity_name='user', entity_meta={'id': 3})
        agent = m.participants.Participant(entity_name='application', entity_meta={'id': 85})
        meta = {'execution_type': execution_type} if execution_type else {}
        conversation = m.conversation.Conversation(
            name='API run: Echo', source=source, author_id=3, meta=meta, created_at=created)
        conversation.participants.extend([user, agent])
        session.add(conversation)
        session.flush()
        session.add(m.group.ConversationMessageGroup(
            conversation=conversation, author_participant_id=agent.id, is_streaming=streaming,
            task_id='t-1' if task else None, created_at=answered,
            meta={'thread_id': thread_id} if thread_id else {}))
        if share is not None:
            session.add(m.ShareToken(conversation=conversation, **share))
        session.commit()
        return conversation.id


def _ids(world):
    with Session(world.engine) as session:
        return set(session.execute(select(world.models.conversation.Conversation.id)).scalars())


def _sweep(world, days=30, **kwargs):
    return world.retention.sweep(
        [2], days, get_session=world.get_session, delete_conversations=world.delete,
        drop_checkpoints=world.drop, **kwargs)


def test_only_old_api_and_mcp_agent_and_pipeline_runs_are_deleted(world):
    old_api = _row(world, days_old=31)
    old_mcp = _row(world, days_old=40, execution_type='mcp')
    old_pipeline = _row(world, days_old=35, source='pipeline')
    young = _row(world, days_old=29)
    chat = _row(world, days_old=90, execution_type='chat')
    plain = _row(world, days_old=90, execution_type=None, source='elitea')
    skill = _row(world, days_old=90, source='skill')
    scheduled = _row(world, days_old=90, execution_type='scheduled', source='pipeline')

    result = _sweep(world)

    assert _ids(world) == {young, chat, plain, skill, scheduled}
    assert result['deleted'] == 3 and result['projects'] == {2: {'deleted': 3, 'failed': 0}}
    assert {old_api, old_mcp, old_pipeline}.isdisjoint(_ids(world))


def test_oldest_runs_go_first_in_batches(world):
    ids = [_row(world, days_old=31 + n) for n in range(5)]

    _sweep(world, batch_size=2)

    assert [batch for _, batch in world.deleted_calls] == [[ids[4], ids[3]], [ids[2], ids[1]], [ids[0]]]


def test_a_run_still_in_progress_is_kept(world):
    # An old row whose run was resumed an hour ago (an approval) and is still streaming
    live = _row(world, days_old=31, streaming=True, answer_age=timedelta(hours=1))
    # Streams nothing will end any more: no task id past the grace, or older than any run
    no_task = _row(world, days_old=31, streaming=True, task=False, answer_age=timedelta(hours=1))
    dead = _row(world, days_old=31, streaming=True)

    _sweep(world)

    assert _ids(world) == {live}
    assert {no_task, dead}.isdisjoint(_ids(world))


def test_a_run_with_a_working_share_link_is_kept(world):
    shared = _row(world, days_old=60, share={'is_revoked': False, 'expires_at': None})
    later = _row(world, days_old=60, share={'is_revoked': False, 'expires_at': NOW + timedelta(days=1)})
    revoked = _row(world, days_old=60, share={'is_revoked': True})
    expired = _row(world, days_old=60, share={'is_revoked': False, 'expires_at': NOW - timedelta(days=1)})

    _sweep(world)

    assert _ids(world) == {shared, later}
    assert {revoked, expired}.isdisjoint(_ids(world))


def test_a_run_an_unfinished_history_evaluation_reads_is_kept(world):
    running = _row(world, days_old=60)
    created = _row(world, days_old=60)
    as_text = _row(world, days_old=60)
    queued = _row(world, days_old=60)
    finished = _row(world, days_old=60)
    errored = _row(world, days_old=60)
    with Session(world.engine) as session:
        for status, conversation_id in (('running', running), ('created', created), ('running', str(as_text)),
                                        ('queued', queued), ('finished', finished), ('errored', errored)):
            session.add(world.models.EvalRun(trigger_type='history', status=status, snapshot={
                'cases': [{'source': {'conversation_id': conversation_id, 'group_ids': [1]}},
                          {'source': {'conversation_id': 'not-an-id'}}, {'source': None}, 'broken']}))
        session.commit()

    _sweep(world)

    # Only the runs whose eval has finished reading them go; a str id or an unknown status still protects
    assert _ids(world) == {running, created, as_text, queued}


def test_a_dry_run_counts_and_deletes_nothing(world):
    for _ in range(3):
        _row(world, days_old=31)
    _row(world, days_old=1)

    result = _sweep(world, dry_run=True)

    assert result['would_delete'] == 3 and result['deleted'] == 0
    assert len(_ids(world)) == 4 and world.deleted_calls == []


def test_retention_zero_keeps_everything(world):
    _row(world, days_old=900)

    result = _sweep(world, days=0)

    assert result['skipped'] == 'retention is off'
    assert len(_ids(world)) == 1 and world.deleted_calls == []


def test_the_threads_of_deleted_runs_are_dropped(world):
    run = _row(world, days_old=31, thread_id='thread-a')

    _sweep(world)

    with Session(world.engine):
        pass
    assert len(world.dropped) == 1
    pid, threads = world.dropped[0]
    assert pid == 2 and 'thread-a' in threads and len(threads) == 2  # the agent thread and the conversation uuid
    assert run not in _ids(world)


def test_the_time_budget_stops_the_sweep_and_says_so(world):
    for n in range(4):
        _row(world, days_old=31 + n)
    ticks = iter([0, 0, 0])  # deadline, project check, first batch; then the clock reads 10

    result = _sweep(world, batch_size=2, time_budget=5, clock=lambda: next(ticks, 10))

    assert result['stopped_early'] is True
    assert len(_ids(world)) == 2


def test_a_row_the_delete_could_not_remove_is_not_retried_in_a_loop(world):
    stuck = _row(world, days_old=31, thread_id='thread-kept')
    other = _row(world, days_old=32, thread_id='thread-gone')

    def refuse_stuck(project_id, ids, time_budget):
        world.deleted_calls.append((project_id, list(ids)))
        keep = [i for i in ids if i != stuck]
        with Session(world.engine) as session:
            for c in session.query(world.models.conversation.Conversation).filter(
                    world.models.conversation.Conversation.id.in_(keep)):
                session.delete(c)
            session.commit()
        return {'deleted': len(keep), 'failed': len(ids) - len(keep), 'remaining': 0}

    result = world.retention.sweep([2], 30, get_session=world.get_session, delete_conversations=refuse_stuck,
                                   drop_checkpoints=world.drop)

    assert _ids(world) == {stuck}
    assert other not in _ids(world)
    assert result['failed'] == 1
    assert len(world.deleted_calls) == 1  # the next batch has nothing new, so the project ends
    # The kept run stays in Run History, so its LangGraph state stays too; only the deleted run's threads go
    dropped = [thread for _, threads in world.dropped for thread in threads]
    assert 'thread-gone' in dropped and 'thread-kept' not in dropped
    assert len(dropped) == 2  # the deleted run's agent thread and its conversation uuid


def test_one_failing_project_does_not_stop_the_others(world):
    _row(world, days_old=31)

    @contextmanager
    def flaky_session(project_id):
        if project_id == 1:
            raise RuntimeError('schema gone')
        with Session(world.engine) as session:
            yield session

    failed = []
    result = world.retention.sweep([1, 2], 30, get_session=flaky_session, delete_conversations=world.delete,
                                   drop_checkpoints=world.drop, on_error=failed.append)

    assert result['failed_projects'] == [{'project_id': 1}] and failed == [1]
    assert result['deleted'] == 1


def test_retention_is_off_unless_an_admin_sets_it(world):
    assert world.retention.retention_days({}) == 0
    assert world.retention.retention_days({'record_api_runs_retention_days': 30}) == 30
    assert world.retention.retention_days({'record_api_runs_retention_days': None}) == 0


class _FakeRedis:
    def __init__(self):
        self.values = {}

    def set(self, key, value, nx=False, ex=None):
        if nx and key in self.values:
            return False
        self.values[key] = value
        return True

    def eval(self, _script, _numkeys, key, token):
        if self.values.get(key) == token:
            del self.values[key]
            return 1
        return 0


def test_the_lock_is_held_by_one_sweep_and_released_only_by_its_owner(world):
    redis = _FakeRedis()
    first = world.retention.acquire_lock(redis, 60)

    assert first and world.retention.acquire_lock(redis, 60) is None
    # A sweep that ran past the TTL: its lock expired and another sweep took it
    redis.values[world.retention.LOCK_KEY] = 'next-sweep'
    world.retention.release_lock(redis, first)
    assert redis.values[world.retention.LOCK_KEY] == 'next-sweep'
    world.retention.release_lock(redis, 'next-sweep')
    assert world.retention.LOCK_KEY not in redis.values


def test_the_index_is_built_before_the_first_delete_and_not_on_a_dry_run(world):
    _row(world, days_old=31)
    order = []
    delete = world.delete

    def tracked_delete(project_id, ids, time_budget):
        order.append(('delete', project_id))
        return delete(project_id, ids, time_budget)

    common = dict(get_session=world.get_session, drop_checkpoints=world.drop,
                  ensure_index=lambda pid: order.append(('index', pid)))
    world.retention.sweep([2], 30, delete_conversations=tracked_delete, dry_run=True, **common)
    assert order == []

    world.retention.sweep([2], 30, delete_conversations=tracked_delete, **common)
    assert order == [('index', 2), ('delete', 2)]


def test_a_project_whose_index_cannot_be_built_is_skipped(world):
    run = _row(world, days_old=31)

    def broken(_pid):
        raise RuntimeError('cannot build')

    result = world.retention.sweep([2], 30, get_session=world.get_session, delete_conversations=world.delete,
                                   drop_checkpoints=world.drop, ensure_index=broken)

    assert result['failed_projects'] == [{'project_id': 2}]
    assert run in _ids(world)
