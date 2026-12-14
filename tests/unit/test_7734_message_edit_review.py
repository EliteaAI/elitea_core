import ast
from contextlib import contextmanager, nullcontext
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from typing import List, Literal, Optional, Tuple
from uuid import UUID

import pytest
from pydantic import BaseModel, Field, ValidationError, model_validator
from sqlalchemy import Boolean, Column, ForeignKey, Integer, JSON, String, UniqueConstraint, create_engine, or_
from sqlalchemy.exc import IntegrityError, PendingRollbackError
from sqlalchemy.orm import declarative_base, relationship, sessionmaker

from fixtures.cut_source import load_cut


ROOT = Path(__file__).resolve().parents[2]
TEXT_UUID = '00000000-0000-0000-0000-000000000001'


def cut(path, names, namespace):
    nodes = [
        node for node in ast.parse((ROOT / path).read_text()).body
        if getattr(node, 'name', None) in names
        or any(getattr(target, 'id', None) in names for target in getattr(node, 'targets', []))
    ]
    return load_cut(nodes, namespace, str(path))


@pytest.fixture
def edit_schema():
    models = cut('models/pd/predict.py', {'MAX_EDIT_MESSAGE_CHARS', 'EditedTextMessageItem'}, {
        'BaseModel': BaseModel, 'Field': Field, 'Literal': Literal, 'UUID': UUID,
    })
    return cut('models/pd/message.py', {'MessageGroupEditPatch'}, {
        **models, 'BaseModel': BaseModel, 'Field': Field, 'model_validator': model_validator,
        'Optional': Optional, 'List': List, 'AttachmentMessageItemPredict': dict, 'EntitySettingsLlm': dict,
    })['MessageGroupEditPatch']


@pytest.mark.parametrize('bad_update', [
    {'uuid': 'not-a-uuid', 'item_type': 'text_message', 'content': 'edited'},
    {'uuid': TEXT_UUID, 'item_type': 'canvas_message', 'content': 'edited'},
    {'uuid': TEXT_UUID, 'item_type': 'text_message', 'content': None},
])
def test_invalid_updated_items_are_rejected(edit_schema, bad_update):
    with pytest.raises(ValidationError):
        edit_schema.model_validate({'updated_items': [bad_update]})


@pytest.mark.parametrize('field', ['content', 'updated_items'])
def test_edit_content_length_is_bounded(edit_schema, field):
    def payload(content):
        return {field: content if field == 'content' else [
            {'uuid': TEXT_UUID, 'item_type': 'text_message', 'content': content},
        ]}

    edit_schema.model_validate(payload('x' * 200_000))
    with pytest.raises(ValidationError):
        edit_schema.model_validate(payload('x' * 200_001))


@pytest.fixture
def edit_request(edit_schema):
    base = declarative_base()

    class ParticipantTypes(str, Enum):
        user = 'user'
        application = 'application'
        prompt = 'prompt'
        llm = 'llm'
        dummy = 'dummy'
        skill = 'skill'
        toolkit = 'toolkit'

    class ParticipantMapping(base):
        __tablename__ = 'participant_mapping'
        __table_args__ = (UniqueConstraint('participant_id', 'conversation_id'),)
        id = Column(Integer, primary_key=True)
        participant_id = Column(Integer, ForeignKey('participants.id'))
        conversation_id = Column(Integer, ForeignKey('conversations.id'))
        entity_settings = Column(JSON, default=dict)

    class Participant(base):
        __tablename__ = 'participants'
        id = Column(Integer, primary_key=True)
        entity_name = Column(String)
        entity_meta = Column(JSON)
        meta = Column(JSON)

    class Conversation(base):
        __tablename__ = 'conversations'
        id = Column(Integer, primary_key=True)
        author_id = Column(Integer)
        uuid = Column(String)

        participants = relationship(Participant, secondary=ParticipantMapping.__table__)

    class Group(base):
        __tablename__ = 'groups'
        sent_to = None
        id = Column(Integer, primary_key=True)
        uuid = Column(String)
        conversation_id = Column(Integer, ForeignKey('conversations.id'))
        author_participant_id = Column(Integer, ForeignKey('participants.id'))
        reply_to_id = Column(Integer, ForeignKey('groups.id'))
        is_streaming = Column(Boolean, default=False)
        meta = Column(JSON, default=dict)
        conversation = relationship(Conversation)
        author_participant = relationship(Participant)

    class Text(base):
        __tablename__ = 'items'
        id = Column(Integer, primary_key=True)
        uuid = Column(String)
        content = Column(String)
        group_id = Column(Integer, ForeignKey('groups.id'))
        message_group = relationship(Group, backref='message_items')

    engine = create_engine('sqlite://')
    base.metadata.create_all(engine)
    session = sessionmaker(bind=engine, expire_on_commit=False)()
    session.add_all([
        Conversation(id=1, author_id=1, uuid='conversation'),
        Participant(id=1, entity_name='user', entity_meta={'id': 1}),
        Participant(id=2, entity_name='application', entity_meta={'id': 2}),
        Group(id=1, uuid='question', conversation_id=1, author_participant_id=1, meta={}),
        Text(id=1, uuid=TEXT_UUID, content='original', group_id=1),
    ])
    session.commit()
    state = SimpleNamespace(
        session=session, group=Group, text=Text, participant=Participant, events=[], active=False, commits=0,
        mapping=ParticipantMapping, fail_commit=False, fail_user=None, notifications=[],
        guardrail='clean',
        raw={'content': 'edited', 'mentioned_user_ids': [12]},
    )
    original_commit = session.commit

    def commit():
        if state.fail_commit:
            raise RuntimeError('commit failed')
        original_commit()
        state.commits += 1

    session.commit = commit

    @contextmanager
    def session_context(_project_id):
        state.active = True
        try:
            yield session
        finally:
            state.active = False

    class ParticipantEntityUser:
        def __init__(self, id):
            self.id = id

        def dict(self):
            return {'id': self.id}

    def get_entity_details(_entity_name, entity_meta):
        if entity_meta.id == state.fail_user:
            raise RuntimeError('participant lookup failed')
        return {'user_name': f'user {entity_meta.id}', 'user_avatar': None}

    class ParticipantBase:
        @classmethod
        def from_orm(cls, participant):
            return SimpleNamespace(entity_meta=participant.entity_meta)

    participant_helpers = cut('utils/participant_utils.py', {
        'get_or_create_one', 'add_participant_to_conversation', 'add_message_mentioned_participants',
        'ParticipantAlreadyAddedException',
    }, {
        'Tuple': Tuple, 'Optional': Optional, 'ParticipantTypes': ParticipantTypes,
        'Participant': Participant, 'ParticipantMapping': ParticipantMapping,
        'Conversation': Conversation, 'ParticipantBase': ParticipantBase,
        'ParticipantCreate': lambda **kwargs: SimpleNamespace(entity_settings={}, **kwargs),
        'ParticipantEntityUser': ParticipantEntityUser, 'EntityMetaType': object,
        'make_query_filter_for_entity': lambda _name, meta: [
            Participant.entity_meta['id'].as_integer() == meta.id,
        ],
        'get_entity_details': get_entity_details, 'get_participant_settings': lambda **_kwargs: {},
        'serialize': lambda value: value, 'IntegrityError': IntegrityError,
        'PendingRollbackError': PendingRollbackError, 'nullcontext': nullcontext,
    })
    state.helpers = participant_helpers

    def added(_project_id, participant, _conversation, _initiator):
        assert state.commits
        state.events.append(('added', participant.entity_meta['id']))

    def notify(*args):
        assert state.commits
        state.notifications.extend(args[-1])
        state.events.append('notified')

    class GuardrailBlocked(Exception):
        def body(self):
            return {'error': 'input_guardrail_blocked', 'message': 'Blocked'}

    def check_input(content, *_args, **_kwargs):
        if state.guardrail == 'block':
            raise GuardrailBlocked()
        if state.guardrail == 'redact':
            return '[redacted]', {'action': 'redact'}
        return content, None

    def serialize(group):
        state.events.append('serialized')
        return {'uuid': group.uuid, 'content': group.message_items[0].content}

    def emit(**kwargs):
        assert not state.active
        state.events.append(('emit', kwargs['data']))

    tree = ast.parse((ROOT / 'api/v2/message.py').read_text())
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'PromptLibAPI')
    patch = next(node for node in cls.body if isinstance(node, ast.FunctionDef) and node.name == 'patch')
    patch.decorator_list = []
    ns = load_cut([patch], {
        'request': SimpleNamespace(get_json=lambda **_kwargs: state.raw),
        'MessageGroupEditPatch': edit_schema,
        'db': SimpleNamespace(get_session=session_context),
        'ConversationMessageGroup': Group, 'Participant': Participant, 'or_': or_,
        'auth': SimpleNamespace(current_user=lambda: {'id': 1}),
        'ParticipantTypes': ParticipantTypes,
        'check_post_access': lambda *_args: None,
        'check_mentions': lambda _project, _conversation, _user, ids: (ids, None),
        'newly_mentioned_user_ids': lambda old, new: [uid for uid in new if uid not in (old or [])],
        'TextMessageItem': Text,
        'check_chat_input': check_input, 'participant_entity': lambda _participant: {},
        'InputGuardrailBlockedError': GuardrailBlocked,
        'add_message_mentioned_participants': participant_helpers['add_message_mentioned_participants'],
        'notify_user_added_to_conversation': added, 'notify_message_mentions': notify,
        'log': SimpleNamespace(exception=lambda *_args: None),
        'get_chat_room': lambda _uuid: 'room',
        'serialize': serialize, 'MessageGroupDetail': SimpleNamespace(model_validate=lambda group: group),
        'SioEvents': SimpleNamespace(chat_message_sync='sync'),
    }, 'message_api.py')
    state.run = lambda: ns['patch'](
        SimpleNamespace(module=SimpleNamespace(context=SimpleNamespace(sio=SimpleNamespace(emit=emit)))),
        1, 'question',
    )
    yield state
    session.close()
    engine.dispose()


def test_edit_commits_with_participants_before_notifications(edit_request):
    result, status = edit_request.run()

    assert status == 200 and result == {'uuid': 'question', 'content': 'edited'}
    assert edit_request.session.query(edit_request.mapping).count() == 1
    assert edit_request.notifications == [12]
    assert edit_request.events == [('added', 12), 'notified', 'serialized', ('emit', result)]


def test_guardrail_block_rejects_edit_without_side_effects(edit_request):
    edit_request.guardrail = 'block'

    result, status = edit_request.run()
    assert status == 422 and result['error'] == 'input_guardrail_blocked'
    assert edit_request.session.get(edit_request.text, 1).content == 'original'
    assert edit_request.session.query(edit_request.mapping).count() == 0
    assert not edit_request.events


@pytest.mark.parametrize('field', ['content', 'updated_items'])
def test_guardrail_redaction_is_saved_and_broadcast(edit_request, field):
    edit_request.guardrail = 'redact'
    if field == 'updated_items':
        edit_request.raw = {'updated_items': [{'uuid': TEXT_UUID, 'content': 'edited'}]}

    result, status = edit_request.run()
    assert status == 200 and result['content'] == '[redacted]'
    assert edit_request.session.get(edit_request.text, 1).content == '[redacted]'
    assert edit_request.session.get(edit_request.group, 1).meta['input_guardrail'] == {'action': 'redact'}
    assert edit_request.events[-1] == ('emit', result)


def test_clean_edit_clears_previous_guardrail_verdict(edit_request):
    edit_request.session.get(edit_request.group, 1).meta = {'input_guardrail': {'action': 'redact'}}
    assert edit_request.run()[1] == 200
    assert 'input_guardrail' not in edit_request.session.get(edit_request.group, 1).meta


def test_missing_edit_returns_not_found(edit_request):
    edit_request.session.delete(edit_request.session.get(edit_request.group, 1))
    edit_request.session.commit()
    assert edit_request.run()[1] == 404


def test_failed_commit_rolls_back_edit_and_participants(edit_request):
    edit_request.fail_commit = True
    assert edit_request.run()[1] == 500
    assert edit_request.session.get(edit_request.text, 1).content == 'original'
    assert edit_request.session.get(edit_request.group, 1).meta == {}
    assert edit_request.session.query(edit_request.mapping).count() == 0
    assert edit_request.session.query(edit_request.participant).count() == 2
    assert not edit_request.events


def test_failed_participant_addition_rolls_back_and_retry_notifies(edit_request):
    edit_request.raw['mentioned_user_ids'] = [12, 13]
    edit_request.fail_user = 13

    assert edit_request.run()[1] == 500
    assert edit_request.session.get(edit_request.text, 1).content == 'original'
    assert edit_request.session.get(edit_request.group, 1).meta == {}
    assert edit_request.session.query(edit_request.mapping).count() == 0
    assert edit_request.session.query(edit_request.participant).count() == 2
    assert not edit_request.events

    edit_request.fail_user = None
    assert edit_request.run()[1] == 200
    assert edit_request.session.query(edit_request.mapping).count() == 2
    assert edit_request.notifications == [12, 13]


@pytest.mark.parametrize('constraint,status', [
    ('_participant_conversation_uc', 200),
    ('another_constraint', 500),
])
def test_concurrent_participant_insert_only_ignores_matching_conflict(edit_request, constraint, status):
    session = edit_request.session
    conversation = session.get(edit_request.group, 1).conversation
    assert conversation.participants == []
    participant = edit_request.participant(id=3, entity_name='user', entity_meta={'id': 12}, meta={'user_name': 'Ben'})
    session.add(participant)
    session.add(edit_request.mapping(participant_id=3, conversation_id=conversation.id, entity_settings={}))
    session.commit()
    edit_request.commits = 0

    original_add = edit_request.helpers['add_participant_to_conversation']

    def concurrent_add(**kwargs):
        try:
            return original_add(**kwargs)
        except IntegrityError as exc:
            origin = Exception('duplicate')
            origin.diag = SimpleNamespace(constraint_name=constraint)
            raise IntegrityError(exc.statement, exc.params, origin) from exc

    edit_request.helpers['add_participant_to_conversation'] = concurrent_add

    assert edit_request.run()[1] == status
    assert session.query(edit_request.mapping).count() == 1
    assert session.get(edit_request.text, 1).content == ('edited' if status == 200 else 'original')
    assert edit_request.notifications == ([12] if status == 200 else [])


def test_duplicate_constraint_without_existing_participant_fails(edit_request):
    def failed_add(**_kwargs):
        origin = Exception('duplicate')
        origin.diag = SimpleNamespace(constraint_name='_participant_conversation_uc')
        raise IntegrityError(None, None, origin)

    edit_request.helpers['add_participant_to_conversation'] = failed_add

    assert edit_request.run()[1] == 500
    assert edit_request.session.get(edit_request.text, 1).content == 'original'
    assert not edit_request.notifications


@pytest.mark.parametrize('author_id', [2, None])
def test_non_user_or_orphaned_messages_cannot_be_edited_by_owner(edit_request, author_id):
    edit_request.session.get(edit_request.group, 1).author_participant_id = author_id
    assert edit_request.run()[1] == 400
    assert not edit_request.events


@pytest.mark.parametrize('reply_to_id', [1, None])
def test_direct_or_later_ai_answer_prevents_edit(edit_request, reply_to_id):
    edit_request.session.add(edit_request.group(
        id=2, uuid='answer', conversation_id=1, author_participant_id=2,
        reply_to_id=reply_to_id, meta={},
    ))
    assert edit_request.run()[1] == 400
    assert not edit_request.events


def test_later_user_message_does_not_prevent_edit(edit_request):
    edit_request.session.add(edit_request.group(
        id=2, uuid='later', conversation_id=1, author_participant_id=1, meta={},
    ))
    assert edit_request.run()[1] == 200


def test_summarized_message_cannot_be_edited(edit_request):
    edit_request.session.get(edit_request.group, 1).meta = {'context': {'included': False}}
    assert edit_request.run()[1] == 400
    assert not edit_request.events
