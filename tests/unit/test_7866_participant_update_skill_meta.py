"""Participant settings update broadcasts the skill flags the chat load adds (#7866).

The chat `~` menu reads `user_invocable` and `argument_hint` from a skill participant's meta. Those keys are
added when the conversation loads, not stored. The settings update broadcast replaces the whole participant in
every open chat, so it has to carry them too, or the skill reappears in the `~` menu until a reload.

    python tests/run_tests.py unit/test_7866_participant_update_skill_meta.py -v
"""
import ast
import contextlib
import copy
import pathlib
import types

import pytest


PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
ENTITY_SETTINGS_API = PLUGIN_ROOT / 'api' / 'v2' / 'entity_settings.py'

PARTICIPANT_ID = 7
PROJECT_ID = 2
SKILL_FLAGS = {'user_invocable': False, 'argument_hint': '[topic]', 'version_name': 'latest', 'is_available': True}


class FakeQuery:
    def __init__(self, row):
        self.row = row

    def filter(self, *conditions):
        return self

    def first(self):
        return self.row

    def update(self, values):
        return 1


class FakeSession:
    def __init__(self, rows):
        self.rows = rows

    def query(self, model):
        return FakeQuery(self.rows.get(model))

    def commit(self):
        return None


def load_put(namespace):
    tree = ast.parse(ENTITY_SETTINGS_API.read_text())
    api_class, = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'PromptLibAPI']
    put, = [node for node in api_class.body if isinstance(node, ast.FunctionDef) and node.name == '_put']
    exec(compile(ast.Module(body=[put], type_ignores=[]), str(ENTITY_SETTINGS_API), 'exec'), namespace)
    return namespace['_put']


@pytest.fixture
def run_update():
    def run(entity_name, enrich):
        participant = types.SimpleNamespace(
            id=PARTICIPANT_ID, entity_name=entity_name, entity_meta={'id': 174, 'project_id': PROJECT_ID},
            meta={'name': 'style-demo', 'icon_meta': {}},
        )
        participant_model = type('Participant', (), {'id': 'Participant.id'})
        conversation_model = type('Conversation', (), {'id': 'Conversation.id'})
        mapping_model = type('ParticipantMapping', (), {'conversation_id': 'cid', 'participant_id': 'pid'})
        session = FakeSession({
            participant_model: participant,
            conversation_model: types.SimpleNamespace(uuid='chat-uuid'),
        })
        emitted = []
        namespace = {
            'check_access_by_id': lambda *args: None,
            'auth': types.SimpleNamespace(current_user=lambda: {'id': 1}),
            'db': types.SimpleNamespace(get_session=lambda project_id: contextlib.nullcontext(session)),
            'request': types.SimpleNamespace(json={'version_id': 8}),
            'coerce_version_id': lambda data: None,
            'Participant': participant_model,
            'ParticipantMapping': mapping_model,
            'Conversation': conversation_model,
            'ParticipantTypes': types.SimpleNamespace(skill='skill', application='application'),
            'pinned_skill_version_id': lambda session, participant, conversation_id, project_id, version_id: version_id,
            'SkillParticipantError': type('SkillParticipantError', (Exception,), {}),
            'ParticipantBase': types.SimpleNamespace(model_validate=lambda row: types.SimpleNamespace(
                model_dump=lambda: {
                    'id': row.id, 'entity_name': row.entity_name,
                    'entity_meta': dict(row.entity_meta), 'meta': dict(row.meta),
                },
            )),
            'get_chat_room': lambda uuid: f'room:{uuid}',
            'SioEvents': types.SimpleNamespace(chat_participant_update='chat_participant_update'),
            'enrich_skill_participants': enrich,
        }
        put = load_put(namespace)
        api = types.SimpleNamespace(module=types.SimpleNamespace(context=types.SimpleNamespace(
            sio=types.SimpleNamespace(emit=lambda **kwargs: emitted.append(copy.deepcopy(kwargs))),
        )))
        response = put(api, PROJECT_ID, 3, PARTICIPANT_ID)
        return emitted, response
    return run


def enrich_like_chat_load(calls):
    def enrich(participants, project_id):
        calls.append(project_id)
        for participant in participants:
            if participant['entity_name'] == 'skill':
                participant['meta'] = {**participant['meta'], **SKILL_FLAGS}
    return enrich


def test_broadcast_keeps_the_skill_flags_the_chat_load_adds(run_update):
    calls = []
    emitted, _ = run_update('skill', enrich_like_chat_load(calls))

    broadcast, = emitted
    assert broadcast['event'] == 'chat_participant_update'
    assert broadcast['room'] == 'room:chat-uuid'
    assert broadcast['data']['meta'] == {'name': 'style-demo', 'icon_meta': {}, **SKILL_FLAGS}
    assert broadcast['data']['entity_settings'] == {'version_id': 8}
    assert calls == [PROJECT_ID]


def test_response_matches_the_broadcast(run_update):
    emitted, (body, status) = run_update('skill', enrich_like_chat_load([]))

    assert status == 200
    assert body == emitted[0]['data']

