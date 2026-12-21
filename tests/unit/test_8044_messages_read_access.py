"""#8044 review: messages.get and message.get read a chat only for whoever may open it.

Both handlers call `check_read_access` before they select anything. This runs the real `check_read_access` /
`check_conversation_access` / `decide_access` (cut out of utils/conversation_access.py) against a private chat and a
non-participant, and checks the two handlers call it before they read a message.
"""
import ast
import pathlib
import types

import pytest

from fixtures.cut_source import load_cut

ROOT = pathlib.Path(__file__).resolve().parents[2]
NAMES = {'NOT_FOUND', 'NOT_MANAGER', 'decide_access', 'find_user_participant_id', 'is_run_conversation',
         'check_conversation_access', 'check_read_access', '_is_support_project', '_manage_checker', '_admin_checker'}


@pytest.fixture()
def access():
    tree = ast.parse((ROOT / 'utils' / 'conversation_access.py').read_text())
    nodes = [n for n in tree.body if getattr(n, 'name', None) in NAMES
             or any(getattr(t, 'id', None) in NAMES for t in getattr(n, 'targets', []))]
    state = types.SimpleNamespace(admin=False, support=False)
    ns = load_cut(nodes, {
        'ParticipantTypes': types.SimpleNamespace(user=types.SimpleNamespace(value='user')),
        'auth': types.SimpleNamespace(resolve_permissions=lambda **k: []),
        'c': types.SimpleNamespace(DEFAULT_MODE='d'), 'MANAGE_SHARED': 'manage_shared',
        'rpc_tools': types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(
            rpc=types.SimpleNamespace(timeout=lambda n: types.SimpleNamespace(
                admin_check_user_is_admin=lambda p, u: state.admin)))),
        'get_support_config': lambda: {'project_id': 99 if state.support else None},
    }, 'conversation_access_cut')
    ns['state'] = state
    return types.SimpleNamespace(**ns)


def chat(private=True, author=1, participants=(1,), meta=None):
    return types.SimpleNamespace(
        is_private=private, author_id=author, meta=meta or {},
        participants=[types.SimpleNamespace(id=i, entity_name='user', entity_meta={'id': u}) for i, u in enumerate(participants, 1)])


def test_a_private_chat_is_not_readable_by_a_non_participant(access):
    assert access.check_read_access(1, chat(), user_id=2) == access.NOT_FOUND       # 404: no existence leak


def test_the_author_and_a_participant_read_it(access):
    assert access.check_read_access(1, chat(), user_id=1) is None
    assert access.check_read_access(1, chat(participants=(1, 2)), user_id=2) is None


def test_a_public_chat_is_readable_by_the_project(access):
    assert access.check_read_access(1, chat(private=False), user_id=2) is None


def test_a_missing_chat_is_not_found(access):
    assert access.check_read_access(1, None, user_id=2) == access.NOT_FOUND


def test_a_project_admin_reads_a_private_run_but_not_a_private_chat(access):
    access.state.admin = True
    assert access.check_read_access(1, chat(meta={'single_participant': True}), user_id=3) is None
    assert access.check_read_access(1, chat(), user_id=3) == access.NOT_FOUND


@pytest.mark.parametrize('file,fn,marker', [
    ('messages.py', 'get', 'ConversationMessageGroup.conversation_id == conversation_id'),
    ('message.py', 'get', 'fetch_guarded_message_groups('),
])
def test_both_handlers_check_access_before_they_read_a_message(file, fn, marker):
    src = (ROOT / 'api' / 'v2' / file).read_text()
    start = src.index(f'    def {fn}(self')
    body = src[start:src.index('    @register_openapi', start)] if '    @register_openapi' in src[start:] else src[start:]
    assert 'check_read_access(' in body
    assert body.index('check_read_access(') < body.index(marker)


def test_sort_by_is_an_allow_list_not_getattr_on_what_the_caller_sent():
    src = (ROOT / 'api' / 'v2' / 'messages.py').read_text()
    assert "MESSAGE_SORT_FIELDS = ('created_at', 'updated_at', 'id')" in src
    body = src[src.index('    def get(self, project_id: int, conversation_id: int'):]
    assert body.index('not in MESSAGE_SORT_FIELDS') < body.index('getattr(ConversationMessageGroup, sort_by)')
