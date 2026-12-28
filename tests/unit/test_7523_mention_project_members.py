"""#7523: a chat message mentions project members by their project user id, joining them to the chat first.

    python tests/run_tests.py unit/test_7523_mention_project_members.py -v
"""
import ast
import pathlib
import re
import types
from typing import List, Optional, Literal
from uuid import UUID

import pytest
from pydantic import BaseModel, Field, model_validator
from fixtures.cut_source import load_cut

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
ACCESS_MODULE = PLUGIN_ROOT / 'utils' / 'conversation_access.py'
MESSAGE_API = PLUGIN_ROOT / 'api' / 'v2' / 'message.py'
SIO_UTILS = PLUGIN_ROOT / 'utils' / 'sio_utils.py'
CHAT_ALL = PLUGIN_ROOT / 'rpc' / 'chat_all.py'
PROJECT_ID, SENDER, OWNER = 5, 1, 2
ANNA, BEN, KATE = 11, 12, 13
NAMES = {SENDER: 'Sam Sender', OWNER: 'Olga Owner', ANNA: 'Anna Admin', BEN: 'Ben Brown', KATE: 'Kate Kim'}
OUTSIDER = 99
TEXT_UUID = '00000000-0000-0000-0000-000000000001'


class IntegrityError(Exception):
    pass


def _top_level(path, names):
    return [
        node for node in ast.parse(path.read_text()).body
        if getattr(node, 'name', None) in names
        or any(getattr(target, 'id', None) in names for target in getattr(node, 'targets', []))
    ]


def edit_models():
    return load_cut(_top_level(PLUGIN_ROOT / 'models' / 'pd' / 'predict.py', {
        'MAX_EDIT_MESSAGE_CHARS', 'EditedTextMessageItem', 'RegenerateMcpModel', 'SioRegenerateModel',
    }), {
        'BaseModel': BaseModel, 'Field': Field, 'Optional': Optional, 'List': List,
        'Literal': Literal, 'UUID': UUID,
    }, 'regenerate_model.py')


@pytest.fixture
def mentions():
    calls = {'members': [], 'names': []}
    state = {'members': [SENDER, OWNER, ANNA, BEN, KATE], 'names_fail': False}

    def get_users_ids_in_project(project_id):
        calls['members'].append(project_id)
        return list(state['members'])

    def list_users(user_ids):
        calls['names'].append(list(user_ids))
        if state['names_fail']:
            raise RuntimeError('auth down')
        return [{'id': uid, 'name': NAMES.get(uid, ''), 'email': f'user{uid}@example.com'} for uid in user_ids]

    rpc = types.SimpleNamespace(timeout=lambda _t: types.SimpleNamespace(
        admin_get_users_ids_in_project=get_users_ids_in_project))
    namespace = load_cut(
        _top_level(ACCESS_MODULE, {
            'MENTION_REFUSED', 'check_mentions', 'format_refused_mention_names', 'newly_mentioned_user_ids',
        }),
        {
            're': re,
            'rpc_tools': types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(rpc=rpc)),
            'auth': types.SimpleNamespace(list_users=list_users),
            'log': types.SimpleNamespace(warning=lambda *a, **k: None),
            'ParticipantTypes': types.SimpleNamespace(user=types.SimpleNamespace(value='user')),
        },
        'conversation_access.py',
    )
    return types.SimpleNamespace(
        check=namespace['check_mentions'],
        newly_mentioned=namespace['newly_mentioned_user_ids'],
        calls=calls,
        state=state,
    )


def chat(private=False, author_id=OWNER, member_ids=(OWNER,), agents=0):
    users = [types.SimpleNamespace(id=10 + i, entity_name='user', entity_meta={'id': m}) for i, m in enumerate(member_ids)]
    bots = [types.SimpleNamespace(id=90 + i, entity_name='application', entity_meta={'id': ANNA}) for i in range(agents)]
    return types.SimpleNamespace(id=31, author_id=author_id, is_private=private, participants=users + bots)


def test_whole_team_chat_mentions_a_project_member_who_never_opened_it(mentions):
    assert mentions.check(PROJECT_ID, chat(), SENDER, [BEN]) == ([BEN], None)
    assert mentions.calls['members'] == [PROJECT_ID]


def test_whole_team_chat_mentions_everyone_in_the_project(mentions):
    assert mentions.check(PROJECT_ID, chat(), SENDER, [OWNER, ANNA, BEN, KATE]) == ([OWNER, ANNA, BEN, KATE], None)


def test_someone_outside_the_project_is_refused_without_revealing_their_name(mentions):
    to_mention, refusal = mentions.check(PROJECT_ID, chat(), SENDER, [OUTSIDER])

    assert to_mention == []
    assert refusal == {
        'error': "User 99 can't be mentioned: they don't have access to this chat.",
        'rejected_user_ids': [OUTSIDER],
    }
    assert mentions.calls['names'] == []


def test_one_refused_person_stops_every_mention_of_the_message(mentions):
    to_mention, refusal = mentions.check(PROJECT_ID, chat(), SENDER, [BEN, OUTSIDER, KATE])

    assert to_mention == []
    assert refusal['rejected_user_ids'] == [OUTSIDER]


def test_restricted_chat_mentions_only_the_people_the_owner_selected(mentions):
    restricted = chat(private=True, member_ids=(OWNER, SENDER, BEN))

    assert mentions.check(PROJECT_ID, restricted, SENDER, [OWNER, BEN]) == ([OWNER, BEN], None)


def test_restricted_chat_refuses_a_project_member_the_owner_did_not_select_and_names_them(mentions):
    restricted = chat(private=True, member_ids=(OWNER, SENDER, BEN))

    to_mention, refusal = mentions.check(PROJECT_ID, restricted, SENDER, [BEN, ANNA, KATE])

    assert to_mention == []
    assert refusal == {
        'error': "Anna Admin, Kate Kim can't be mentioned: they don't have access to this chat.",
        'rejected_user_ids': [ANNA, KATE],
    }


def test_restricted_chat_lets_its_author_be_mentioned_even_without_a_participant_row(mentions):
    restricted = chat(private=True, author_id=OWNER, member_ids=(SENDER,))

    assert mentions.check(PROJECT_ID, restricted, SENDER, [OWNER]) == ([OWNER], None)


def test_new_mentions_notify_existing_participants_but_not_unchanged_mentions(mentions):
    assert mentions.newly_mentioned([], [BEN]) == [BEN]
    assert mentions.newly_mentioned([BEN], [BEN]) == []
    assert mentions.newly_mentioned(None, [BEN]) == [BEN]
    assert mentions.newly_mentioned([BEN], [BEN, KATE, KATE]) == [KATE]


@pytest.fixture
def regenerate_mentions(mentions):
    class Blocked(Exception):
        def body(self):
            return {'error': 'input_guardrail_blocked'}

    class Text:
        def __init__(self):
            self.uuid = TEXT_UUID
            self.content = 'original'

    class Group:
        uuid = id = reply_to = None

    class Trace:
        message_group_id = None

    conversation = chat(author_id=SENDER, member_ids=(SENDER,))
    conversation.uuid = 'conversation'
    question = types.SimpleNamespace(
        uuid='question', meta={'mentioned_user_ids': []}, conversation=conversation,
        author_participant=types.SimpleNamespace(entity_name='user', entity_meta={'id': SENDER}),
        message_items=[Text()],
    )
    answer = types.SimpleNamespace(
        id=42, uuid='answer', reply_to_id=1, meta={}, message_items=[],
        author_participant_id=2,
        author_participant=types.SimpleNamespace(entity_name='application', entity_meta={}),
    )
    state = types.SimpleNamespace(
        added=[], notified=[], emitted=[], predicted=[], dispatched=[], outcome=None, rollback=False, blocked=False, dispatch_blocked=False,
        dispatch_sio_error=False, denied=False, user_id=SENDER, cleared=[], commits=0,
        fail_add=False, fail_commit=False,
    )

    class DispatchError(Exception):
        error = 'dispatch failed'

    class Query:
        def __init__(self, value=None):
            self.value = value

        def options(self, *_args, **_kwargs):
            return self

        filter = with_for_update = populate_existing = options

        def first(self):
            return self.value

        def delete(self, **_kwargs):
            return None

    class Session:
        def __init__(self):
            self.groups = iter([answer, question, answer])
            self.saved_text = question.message_items[0].content
            self.saved_meta = dict(question.meta)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def query(self, model):
            return Query(next(self.groups) if model is Group else None)

        def commit(self):
            if state.fail_commit:
                raise RuntimeError('commit failed')
            self.saved_text = question.message_items[0].content
            self.saved_meta = dict(question.meta)
            state.commits += 1

        def refresh(self, _item):
            pass

        def rollback(self):
            state.rollback = True
            question.message_items[0].content = self.saved_text
            question.meta = self.saved_meta

    def guardrail(content, *_args, **_kwargs):
        if state.blocked:
            raise Blocked()
        return content, None

    class BudgetClosed(Exception):
        def body(self):
            return {'error': {'code': 'project_budget_exceeded'}}

    class PoolBusy(Exception):
        retry_after = 5

    class NoToken(Exception):
        pass

    state.refusals = {'budget': BudgetClosed(), 'pool': PoolBusy(), 'token': NoToken('no token'),
                      'crash': RuntimeError('boom')}

    def dispatch(*args, **kwargs):
        state.dispatched.append((*args, kwargs))
        if isinstance(state.outcome, Exception):
            raise state.outcome
        if state.dispatch_blocked:
            raise Blocked()
        if state.dispatch_sio_error:
            raise DispatchError()
        return state.outcome

    def add_participants(*args, **kwargs):
        assert kwargs['commit'] is False
        if state.fail_add:
            raise RuntimeError('participant lookup failed')
        state.added.append(args[-1])
        return []

    def notify_mentions(*args):
        assert state.commits
        state.notified.extend(args[-1])

    parsed_model = edit_models()['SioRegenerateModel']
    raw = {
        'payload': {}, 'sid': 'socket', 'question_id': 'question', 'conversation_uuid': 'conversation',
        'updated_items': [{'uuid': TEXT_UUID, 'item_type': 'text_message', 'content': 'edited @Ben Brown'}],
        'mentioned_user_ids': [BEN],
    }
    request = types.SimpleNamespace(json=raw)
    sio = types.SimpleNamespace(emit=lambda **kwargs: state.emitted.append(kwargs))
    module = types.SimpleNamespace(
        context=types.SimpleNamespace(sio=sio, rpc_manager=types.SimpleNamespace(
            call=types.SimpleNamespace(predict=dispatch),
        )),
        clear_chat_run_stopped=lambda *args: state.cleared.append(args),
    )
    api_source = ast.parse((PLUGIN_ROOT / 'api' / 'v2' / 'regenerate.py').read_text())
    api_class = next(node for node in api_source.body if isinstance(node, ast.ClassDef) and node.name == 'PromptLibAPI')
    post = next(node for node in api_class.body if isinstance(node, ast.FunctionDef) and node.name == 'post')
    post.decorator_list = []
    ns = load_cut([post], {
        'request': request, 'SioRegenerateModel': parsed_model, 'ValidationError': ValueError,
        'db': types.SimpleNamespace(get_session=lambda _project_id: Session()),
        'ConversationMessageGroup': Group, 'joinedload': lambda value: value,
        'auth': types.SimpleNamespace(current_user=lambda: {'id': state.user_id}),
        'ChatHistoryRole': types.SimpleNamespace(user='user'),
        'check_post_access': lambda *_args: ({'error': 'denied'}, 403) if state.denied else None,
        'check_mentions': mentions.check, 'newly_mentioned_user_ids': mentions.newly_mentioned,
        'TextMessageItem': Text, 'check_chat_input': guardrail, 'participant_entity': lambda _item: None,
        'InputGuardrailBlockedError': Blocked, 'SioValidationError': DispatchError,
        'BudgetDoorClosedError': BudgetClosed, 'PoolSaturationError': PoolBusy, 'PredictPayloadError': NoToken,
        'SioPredictModel': types.SimpleNamespace(model_validate=lambda raw_: state.predicted.append(raw_) or (
            types.SimpleNamespace(attachments_info=None))),
        'generate_payload': lambda *_args, **_kwargs: {'user_input': 'built from the stored message'},
        'PayloadGenerationError': type('PayloadGenerationError', (Exception,), {}),
        'prepare_conversation_history': lambda *_args: ([], [], True),
        'generate_payload_chat_history': lambda *_args, **_kwargs: ([], []),
        'AgentTypes': types.SimpleNamespace(pipeline=types.SimpleNamespace(value='pipeline')),
        'this': types.SimpleNamespace(descriptor=types.SimpleNamespace(config={})),
        'uuid4': lambda: 'generation', 'begin_execution_generation': lambda meta, _generation: meta,
        'retire_all_interrupts': lambda meta: dict(meta), 'PLATFORM_RUN_ID_META_KEY': 'run_id',
        'get_context_manager_feature_flag': lambda _project_id: False, 'MessageTraceStep': Trace,
        'CHAT_PREDICT_MAPPER': {'application': 'predict'}, 'EXECUTION_GENERATION_KEY': 'generation',
        'pop_skill_dispatch': lambda *_args: ({}, None), 'record_skill_run': lambda *_args: None,
        'pop_chat_skills': lambda _payload: {}, 'pop_project_capabilities': lambda _payload: {},
        '_chat_trigger_kwargs': lambda _rpc: {},
        'add_message_mentioned_participants': add_participants,
        'notify_user_added_to_conversation': lambda *_args: None,
        'log': types.SimpleNamespace(exception=lambda *_args: None),
        'notify_message_mentions': notify_mentions,
        'get_chat_room': lambda _uuid: 'room',
        'SioEvents': types.SimpleNamespace(chat_predict=types.SimpleNamespace(value='predict'), chat_message_sync='sync'),
        'serialize': lambda value: value,
        'MessageGroupDetail': types.SimpleNamespace(model_validate=lambda value: value),
    }, 'regenerate.py')
    state.run = lambda: ns['post'](types.SimpleNamespace(module=module), PROJECT_ID, 'answer')
    state.raw, state.question, state.answer = raw, question, answer
    return state


def test_regenerate_edit_notifies_new_mentions_and_keeps_old_mentions(regenerate_mentions):
    state = regenerate_mentions
    state.question.meta['mentioned_user_ids'] = [ANNA]
    state.raw['mentioned_user_ids'] = [ANNA, BEN]
    result, status = state.run()

    assert status == 200 and result is state.answer
    assert state.question.message_items[0].content == 'edited @Ben Brown'
    assert state.question.meta['mentioned_user_ids'] == [ANNA, BEN]
    assert state.added == [[ANNA, BEN]]
    assert state.notified == [BEN]
    assert [event['event'] for event in state.emitted] == ['sync']


def test_regenerate_needs_nothing_but_the_message(regenerate_mentions):
    """An MCP client sends an empty body (#8048): the ids and the question's text come from the stored message."""
    state = regenerate_mentions
    text = state.question.message_items[0].content
    state.raw.clear()

    assert state.run()[1] == 200
    sent = state.predicted[0]
    assert sent['user_input'] == text
    assert sent['question_id'] == str(state.question.uuid)
    assert sent['conversation_uuid'] == str(state.question.conversation.uuid)
    # Without a socket the run cannot find its user by itself when the caller has an API token
    assert state.dispatched[0][-1]['user_id'] == SENDER


@pytest.mark.parametrize('refusal, status', [
    ('budget', 429), ('pool', 503), ('token', 400),
    ({'error': 'maintenance_in_progress', 'message': 'Later.'}, 503),
    ({'error': 'Denied.', 'code': 'NO_MANDATE'}, 403),
])
def test_a_refused_regenerate_is_an_error_and_stops_streaming(regenerate_mentions, refusal, status):
    state = regenerate_mentions
    state.raw.clear()
    state.outcome = state.refusals.get(refusal) if isinstance(refusal, str) else refusal

    body, code = state.run()
    assert code == status and body['error']
    assert state.answer.is_streaming is False


def test_a_crash_at_dispatch_stops_streaming_and_is_not_hidden(regenerate_mentions):
    state = regenerate_mentions
    state.raw.clear()
    state.outcome = state.refusals['crash']

    with pytest.raises(RuntimeError, match='boom'):
        state.run()
    assert state.answer.is_streaming is False


def test_a_started_regenerate_keeps_streaming(regenerate_mentions):
    state = regenerate_mentions
    state.outcome = {'task_id': 't'}

    assert state.run()[1] == 200
    assert state.answer.is_streaming is True


def test_regenerate_runs_the_whole_question_when_it_has_an_attachment(regenerate_mentions):
    """The file is the last item of the message; it must not replace the question's text."""
    state = regenerate_mentions
    state.question.message_items.append(types.SimpleNamespace(uuid='file', content='file only'))
    state.raw.clear()

    assert state.run()[1] == 200
    assert state.dispatched[0][1]['user_input'] == 'built from the stored message'


def test_regenerate_accepts_legacy_text_update_without_item_type(regenerate_mentions):
    state = regenerate_mentions
    state.raw['updated_items'][0].pop('item_type')
    state.raw.pop('mentioned_user_ids')

    assert state.run()[1] == 200
    assert state.question.message_items[0].content == 'edited @Ben Brown'


@pytest.mark.parametrize('mention_ids', [None, []])
def test_regenerate_distinguishes_omitted_mentions_from_removed_mentions(regenerate_mentions, mention_ids):
    state = regenerate_mentions
    state.question.meta['mentioned_user_ids'] = [BEN]
    if mention_ids is None:
        state.raw.pop('mentioned_user_ids')
    else:
        state.raw['mentioned_user_ids'] = mention_ids

    assert state.run()[1] == 200
    assert state.question.meta['mentioned_user_ids'] == ([BEN] if mention_ids is None else [])
    assert state.added == ([] if mention_ids is None else [[]])
    assert not state.notified


def test_regenerate_dispatch_refusal_keeps_saved_edit_and_mentions_in_sync(regenerate_mentions):
    state = regenerate_mentions
    state.dispatch_blocked = True

    assert state.run()[1] == 422
    assert state.question.message_items[0].content == 'edited @Ben Brown'
    assert state.question.meta['mentioned_user_ids'] == [BEN]
    assert state.added == [[BEN]]
    assert state.notified == [BEN]
    assert [event['event'] for event in state.emitted] == ['sync']


@pytest.mark.parametrize('sid,status', [('', 400), ('socket', 200)])
def test_regenerate_dispatch_validation_error_keeps_saved_mentions(regenerate_mentions, sid, status):
    state = regenerate_mentions
    state.raw['sid'] = sid
    state.dispatch_sio_error = True

    assert state.run()[1] == status
    assert state.question.message_items[0].content == 'edited @Ben Brown'
    assert state.question.meta['mentioned_user_ids'] == [BEN]
    assert state.notified == [BEN]


@pytest.mark.parametrize('failure', ['fail_add', 'fail_commit'])
def test_regenerate_save_failure_rolls_back_edit_and_never_notifies(regenerate_mentions, failure):
    state = regenerate_mentions
    setattr(state, failure, True)

    assert state.run()[1] == 500
    assert state.rollback
    assert state.question.message_items[0].content == 'original'
    assert state.question.meta['mentioned_user_ids'] == []
    assert not state.notified
    assert not state.emitted


@pytest.mark.parametrize('failure', ['guardrail', 'access', 'owner', 'invalid_mention'])
def test_regenerate_refusals_never_add_or_notify_mentions(regenerate_mentions, failure):
    state = regenerate_mentions
    if failure == 'guardrail':
        state.blocked = True
    elif failure == 'access':
        state.denied = True
    elif failure == 'owner':
        state.user_id = OWNER
    else:
        state.raw['mentioned_user_ids'] = [OUTSIDER]

    assert state.run()[1] in (400, 422)
    assert not state.added
    assert not state.notified
    assert state.question.meta['mentioned_user_ids'] == []
    if failure == 'owner':
        assert not state.cleared


@pytest.mark.parametrize('field,value', [
    ('uuid', 'not-a-uuid'),
    ('item_type', 'canvas_message'),
])
def test_regenerate_rejects_malformed_text_updates_before_side_effects(regenerate_mentions, field, value):
    state = regenerate_mentions
    state.raw['updated_items'][0][field] = value

    assert state.run()[1] == 400
    assert not state.added
    assert not state.notified
    assert state.question.message_items[0].content == 'original'


def test_message_attachment_edit_adds_and_removes_items():
    class Attachment:
        def __init__(self, filepath):
            self.filepath = filepath

    kept, removed = Attachment('/bucket/kept'), Attachment('/bucket/removed')
    group = types.SimpleNamespace(message_items=[kept, removed])
    deleted = []
    session = types.SimpleNamespace(flush=lambda: None, delete=deleted.append)

    def process(_session, _project_id, group, new, **_kwargs):
        group.message_items.extend(Attachment(item.filepath) for item in new)

    namespace = load_cut(_top_level(MESSAGE_API, {'update_message_attachments'}), {
        'AttachmentMessageItem': Attachment,
        'process_attachment_message_items': process,
    }, 'message.py')
    desired = [types.SimpleNamespace(filepath=path) for path in ['/bucket/kept', '/bucket/new']]
    namespace['update_message_attachments'](session, PROJECT_ID, group, desired, SENDER, None)

    assert deleted == [removed]
    assert [item.filepath for item in group.message_items] == ['/bucket/kept', '/bucket/removed', '/bucket/new']


def test_message_attachment_edit_rejects_partial_processing():
    class Attachment:
        def __init__(self, filepath):
            self.filepath = filepath

    existing = Attachment('/bucket/old')
    group = types.SimpleNamespace(message_items=[existing])
    deleted = []
    session = types.SimpleNamespace(flush=lambda: None, delete=deleted.append)
    namespace = load_cut(_top_level(MESSAGE_API, {'update_message_attachments'}), {
        'AttachmentMessageItem': Attachment,
        'process_attachment_message_items': lambda *_args, **_kwargs: None,
    }, 'message.py')

    with pytest.raises(RuntimeError, match='Failed to process all attachments'):
        namespace['update_message_attachments'](
            session, PROJECT_ID, group, [types.SimpleNamespace(filepath='/bucket/new')], SENDER, None,
        )
    assert not deleted


def test_message_edit_payload_keeps_attachment_and_model_settings():
    models = edit_models()
    namespace = load_cut(_top_level(PLUGIN_ROOT / 'models' / 'pd' / 'message.py', {'MessageGroupEditPatch'}), {
        'BaseModel': BaseModel,
        'Field': Field,
        'model_validator': model_validator,
        'Optional': Optional,
        'List': List,
        'AttachmentMessageItemPredict': dict,
        'EntitySettingsLlm': dict,
        'EditedTextMessageItem': models['EditedTextMessageItem'],
        'MAX_EDIT_MESSAGE_CHARS': models['MAX_EDIT_MESSAGE_CHARS'],
    }, 'message.py')
    payload = namespace['MessageGroupEditPatch'].model_validate({
        'content': 'edited',
        'attachments_info': [{'filepath': '/bucket/new'}],
        'llm_settings': {'model_name': 'model'},
    })
    assert payload.attachments_info == [{'filepath': '/bucket/new'}]
    assert payload.llm_settings == {'model_name': 'model'}


def test_restricted_chat_refuses_a_selected_person_who_left_the_project(mentions):
    mentions.state['members'] = [SENDER, OWNER]
    restricted = chat(private=True, member_ids=(OWNER, SENDER, BEN))

    to_mention, refusal = mentions.check(PROJECT_ID, restricted, SENDER, [BEN])

    assert to_mention == []
    assert refusal['rejected_user_ids'] == [BEN]
    assert refusal['error'].startswith('User 12 ')


def test_whole_team_chat_refuses_a_participant_who_left_the_project(mentions):
    mentions.state['members'] = [SENDER, OWNER]

    _, refusal = mentions.check(PROJECT_ID, chat(member_ids=(OWNER, BEN)), SENDER, [BEN])

    assert refusal['rejected_user_ids'] == [BEN]


def test_participant_ids_stored_as_strings_still_count_as_selected(mentions):
    restricted = chat(private=True, member_ids=(str(OWNER), str(BEN)))

    assert mentions.check(PROJECT_ID, restricted, SENDER, [BEN]) == ([BEN], None)


def test_an_agent_participant_does_not_make_a_person_selected(mentions):
    restricted = chat(private=True, member_ids=(OWNER,), agents=1)

    _, refusal = mentions.check(PROJECT_ID, restricted, SENDER, [ANNA])

    assert refusal['rejected_user_ids'] == [ANNA]


def test_the_senders_own_id_is_ignored(mentions):
    assert mentions.check(PROJECT_ID, chat(), SENDER, [SENDER, BEN]) == ([BEN], None)


def test_mentioning_only_yourself_needs_no_project_lookup(mentions):
    assert mentions.check(PROJECT_ID, chat(), SENDER, [SENDER]) == ([], None)
    assert mentions.calls['members'] == []


@pytest.mark.parametrize('mentioned', [[], None])
def test_no_mentions_needs_no_project_lookup(mentions, mentioned):
    assert mentions.check(PROJECT_ID, chat(), SENDER, mentioned) == ([], None)
    assert mentions.calls['members'] == []


def test_a_person_mentioned_twice_is_mentioned_once(mentions):
    assert mentions.check(PROJECT_ID, chat(), SENDER, [BEN, KATE, BEN]) == ([BEN, KATE], None)


def test_a_project_member_without_a_name_is_shown_by_email(mentions):
    mentions.state['members'].append(77)
    restricted = chat(private=True, member_ids=(OWNER,))

    _, refusal = mentions.check(PROJECT_ID, restricted, SENDER, [77])

    assert refusal['error'] == "user77@example.com can't be mentioned: they don't have access to this chat."


def test_names_that_cannot_be_resolved_fall_back_to_ids(mentions):
    mentions.state['names_fail'] = True
    restricted = chat(private=True, member_ids=(OWNER,))

    _, refusal = mentions.check(PROJECT_ID, restricted, SENDER, [KATE])

    assert refusal['error'] == "User 13 can't be mentioned: they don't have access to this chat."


@pytest.fixture
def refusal_frame():
    return load_cut(_top_level(SIO_UTILS, {'refusal_frame'}), {}, 'sio_utils.py')['refusal_frame']


def test_refusal_frame_carries_the_rejected_ids_beside_the_text(refusal_frame):
    frame = refusal_frame('chat_predict', 'Kate Kim can\'t be mentioned', 'c-1', 'q-1',
                          details={'rejected_user_ids': [KATE]})

    assert frame['content'] == "Kate Kim can't be mentioned"
    assert frame['rejected_user_ids'] == [KATE]


def test_refusal_frame_details_never_replace_the_fields_the_client_reads(refusal_frame):
    frame = refusal_frame('chat_predict', 'text', 'c-1', 'q-1', details={'content': {'x': 1}, 'message_id': 'other'})

    assert (frame['content'], frame['message_id']) == ('text', 'q-1')


def test_refusal_frame_without_details_is_unchanged(refusal_frame):
    assert refusal_frame('chat_predict', 'text', 'c-1', 'q-1') == {
        'event': 'chat_predict', 'content': 'text', 'type': 'error', 'stream_id': 'c-1', 'message_id': 'q-1',
    }


def _chat_all_method(name):
    tree = ast.parse(CHAT_ALL.read_text())
    return next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == name)


class Column:
    def __getitem__(self, _key):
        return self

    @property
    def astext(self):
        return self

    def cast(self, _type):
        return self

    def in_(self, ids):
        return ('ids', list(ids))

    def __eq__(self, other):
        return ('entity_name', other)


class FakeParticipant:
    entity_name = Column()
    entity_meta = Column()

    def __init__(self, entity_name, entity_meta, meta, id=None):
        self.id, self.entity_name, self.entity_meta, self.meta = id, entity_name, entity_meta, meta


class FakeSession:
    def __init__(self, known=(), failing_commits=0, after_rollback=lambda: None):
        self.known = list(known)
        self.failing_commits = failing_commits
        self.after_rollback = after_rollback
        self.commits = self.rollbacks = 0
        self.added, self.queries = [], []

    def query(self, model):
        assert model is FakeParticipant
        session = self

        class Query:
            def filter(self, *conditions):
                session.queries.append(conditions)
                wanted = {str(uid) for uid in conditions[1][1]}
                return types.SimpleNamespace(all=lambda: [p for p in session.known if str(p.entity_meta['id']) in wanted])

        return Query()

    def add(self, participant):
        self.added.append(participant)

    def commit(self):
        if self.failing_commits:
            self.failing_commits -= 1
            raise IntegrityError('duplicate participant')
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1
        self.after_rollback()


@pytest.fixture
def join():
    emitted, author_lookups = [], []

    def get_authors_data(ids):
        author_lookups.append(list(ids))
        return [{'id': uid, 'name': NAMES.get(uid), 'avatar': f'a{uid}'} for uid in ids]

    def from_orm(participant):
        return types.SimpleNamespace(dict=lambda: {'entity_meta': participant.entity_meta, 'meta': participant.meta})

    method = _chat_all_method('add_mentioned_users_as_participants')
    method.decorator_list = []
    namespace = load_cut(
        [method],
        {
            'Participant': FakeParticipant,
            'Integer': int,
            'ParticipantEntityUser': lambda id: types.SimpleNamespace(dict=lambda: {'id': id}),
            'ParticipantBase': types.SimpleNamespace(from_orm=from_orm),
            'ParticipantTypes': types.SimpleNamespace(user=types.SimpleNamespace(value='user')),
            'get_authors_data': get_authors_data,
            'SioEvents': types.SimpleNamespace(chat_participant_update='chat_participant_update'),
            'IntegrityError': IntegrityError,
            'log': types.SimpleNamespace(warning=lambda *a, **k: None),
        },
        'chat_all.py',
    )
    sio = types.SimpleNamespace(emit=lambda **kwargs: emitted.append(kwargs))
    module = types.SimpleNamespace(context=types.SimpleNamespace(sio=sio))
    return types.SimpleNamespace(
        run=lambda session, conversation, ids: namespace['add_mentioned_users_as_participants'](module, session, conversation, ids, 'room-1'),
        emitted=emitted,
        author_lookups=author_lookups,
    )


def test_newcomers_join_the_chat_and_the_room_hears_about_each(join):
    session, conversation = FakeSession(), chat(member_ids=(OWNER,))

    join.run(session, conversation, [BEN, KATE])

    assert [p.entity_meta['id'] for p in conversation.participants] == [OWNER, BEN, KATE]
    assert [(p.entity_name, p.meta) for p in session.added] == [
        ('user', {'user_name': 'Ben Brown', 'user_avatar': f'a{BEN}'}),
        ('user', {'user_name': 'Kate Kim', 'user_avatar': f'a{KATE}'}),
    ]
    assert session.commits == 1
    assert [(e['event'], e['room'], e['data']['entity_meta']['id'], e['data']['meta']['user_name']) for e in join.emitted] == [
        ('chat_participant_update', 'room-1', BEN, 'Ben Brown'), ('chat_participant_update', 'room-1', KATE, 'Kate Kim'),
    ]


def test_everyone_joins_with_one_lookup_and_one_commit_however_many_people(join):
    people = list(range(1000, 1300))
    session = FakeSession(known=[FakeParticipant('user', {'id': 1000}, {'user_name': 'old'}, id=7)])

    join.run(session, chat(member_ids=(OWNER,)), people)

    assert (len(session.queries), len(join.author_lookups), session.commits) == (1, 1, 1)
    assert session.queries[0][1] == ('ids', people)
    assert len(session.added) == len(people) - 1


def test_a_person_with_a_participant_row_from_another_chat_reuses_it(join):
    known = FakeParticipant('user', {'id': BEN}, {'user_name': 'Ben Brown', 'user_avatar': 'old'}, id=7)
    session, conversation = FakeSession(known=[known]), chat(member_ids=(OWNER,))

    join.run(session, conversation, [BEN])

    assert conversation.participants[-1] is known
    assert session.added == []
    assert known.meta == {'user_name': 'Ben Brown', 'user_avatar': 'old'}


def test_a_reused_participant_row_without_meta_gets_the_name_filled_in(join):
    known = FakeParticipant('user', {'id': BEN}, {}, id=7)

    join.run(FakeSession(known=[known]), chat(member_ids=(OWNER,)), [BEN])

    assert known.meta == {'user_name': 'Ben Brown', 'user_avatar': f'a{BEN}'}


def test_people_already_in_the_chat_are_not_joined_again(join):
    session, conversation = FakeSession(), chat(member_ids=(OWNER, str(BEN)))

    join.run(session, conversation, [OWNER, BEN])

    assert len(conversation.participants) == 2
    assert (session.queries, session.added, session.commits, join.emitted) == ([], [], 0, [])


def test_an_agent_with_the_same_id_does_not_count_as_the_person_being_in_the_chat(join):
    session, conversation = FakeSession(), chat(member_ids=(OWNER,), agents=1)

    join.run(session, conversation, [ANNA])

    assert [p.entity_meta['id'] for p in session.added] == [ANNA]


def test_a_conflict_with_another_message_rolls_back_reports_false_and_announces_nobody(join):
    session = FakeSession(failing_commits=1)

    assert join.run(session, chat(member_ids=(OWNER,)), [BEN]) is False

    assert (session.rollbacks, session.commits) == (1, 0)
    assert join.emitted == []


def test_a_successful_add_and_nothing_to_add_both_report_true(join):
    conversation = chat(member_ids=(OWNER,))

    assert join.run(FakeSession(), conversation, [BEN]) is True
    assert join.run(FakeSession(), conversation, [BEN]) is True


def test_the_second_call_after_a_conflict_adds_only_the_people_still_missing(join):
    conversation = chat(member_ids=(OWNER,))
    ben_added_by_the_other_message = types.SimpleNamespace(id=7, entity_name='user', entity_meta={'id': BEN})

    def reload_committed_participants():
        conversation.participants = [p for p in conversation.participants if p.entity_meta['id'] == OWNER]
        conversation.participants.append(ben_added_by_the_other_message)

    session = FakeSession(failing_commits=1, after_rollback=reload_committed_participants)

    assert join.run(session, conversation, [BEN, KATE]) is False
    assert join.run(session, conversation, [BEN, KATE]) is True

    assert [p.entity_meta['id'] for p in conversation.participants] == [OWNER, BEN, KATE]
    assert [e['data']['entity_meta']['id'] for e in join.emitted] == [KATE]


def test_predict_sio_retries_the_add_exactly_once_when_it_reports_a_conflict():
    retry = next(
        node for node in ast.walk(_predict_sio())
        if isinstance(node, ast.If) and 'add_mentioned_users_as_participants' in ast.unparse(node.test)
    )
    first_try = ast.unparse(retry.test)
    assert first_try == 'not self.add_mentioned_users_as_participants(session, conversation, mentioned_user_ids, room)'
    assert [ast.unparse(statement) for statement in retry.body] == [first_try.removeprefix('not ')]
    assert retry.orelse == []


def test_joining_by_mention_sends_no_added_to_chat_notification():
    called = {
        node.func.id for node in ast.walk(_chat_all_method('add_mentioned_users_as_participants'))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    assert 'notify_user_added_to_conversation' not in called
    assert 'add_participant_to_conversation' not in called
    assert 'get_or_create_one' not in called


def _predict_sio():
    return _chat_all_method('predict_sio')


def _first_line_calling(func, name):
    return min(
        node.lineno for node in ast.walk(func)
        if isinstance(node, ast.Call) and getattr(node.func, 'id', getattr(node.func, 'attr', None)) == name
    )


def test_mentions_are_checked_before_anything_is_written():
    predict_sio = _predict_sio()
    checked = _first_line_calling(predict_sio, 'check_mentions')

    assert checked > _first_line_calling(predict_sio, 'check_post_access')
    for write in ('get_or_create_one', 'add_participant_to_conversation', 'commit', 'add_mentioned_users_as_participants'):
        assert checked < _first_line_calling(predict_sio, write), write


def test_a_refused_mention_reaches_the_socket_with_the_rejected_ids():
    raises = [
        node.exc for node in ast.walk(_predict_sio())
        if isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call)
        and any(kw.arg == 'details' for kw in node.exc.keywords)
    ]
    assert len(raises) == 1
    details = next(kw.value for kw in raises[0].keywords if kw.arg == 'details')
    assert ast.unparse(details) == "{'rejected_user_ids': mention_refusal['rejected_user_ids']}"


def test_mentioned_people_join_only_after_the_message_is_stored():
    predict_sio = _predict_sio()
    stored = min(
        node.lineno for node in ast.walk(predict_sio)
        if isinstance(node, ast.Call) and getattr(node.func, 'attr', None) == 'refresh'
        and ast.unparse(node.args[0]) == 'msg_group'
    )
    assert stored < _first_line_calling(predict_sio, 'add_mentioned_users_as_participants')


def test_a_message_mentioning_people_gets_no_ai_reply_by_default():
    guard = next(
        node for node in ast.walk(_predict_sio())
        if isinstance(node, ast.If) and 'dummy' in ast.unparse(node.body[0])
    )
    assert ast.unparse(guard.test) == (
        'parsed.participant_id is None and (not parsed.user_ids) and (not mentioned_user_ids)'
    )
