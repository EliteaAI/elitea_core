"""#7808: who may continue a paused answer (utils/conversation_access.check_continue_access), and where the check runs.

The rule is loaded from the real module with its imports stubbed. The wiring test reads rpc/chat_all.py: the check runs
for every caller but an internal replay, after the schedule-run owner check and before anything resumes.

Run via:
    python tests/run_tests.py unit/test_7808_continue_access.py -v
"""
import ast
import importlib.util
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PROJECT, CONVERSATION, AUTHOR, OTHER, SHARED = 4, 31, 7, 195, 50
NOT_FOUND = ({'error': 'Conversation not found'}, 404)


@pytest.fixture
def access(monkeypatch):
    def module(name, **attrs):
        mod = types.ModuleType(name)
        mod.__path__ = []
        vars(mod).update(attrs)
        monkeypatch.setitem(sys.modules, name, mod)
        return mod

    module('pylon'), module('pylon.core')
    module('pylon.core.tools', log=types.SimpleNamespace(warning=lambda *a, **k: None, exception=lambda *a, **k: None))
    module('tools', auth=None, db=None, rpc_tools=None, this=None, config=types.SimpleNamespace(
        ADMINISTRATION_MODE='administration', DEFAULT_MODE='default'))
    pkg = 'continue_access_7808'
    module(pkg), module(f'{pkg}.models'), module(f'{pkg}.utils'), module(f'{pkg}.models.enums')
    module(f'{pkg}.models.conversation', Conversation=None)
    module(f'{pkg}.models.enums.all', ParticipantTypes=types.SimpleNamespace(
        user=types.SimpleNamespace(value='user')))
    module(f'{pkg}.models.folder', ConversationFolder=None)
    module(f'{pkg}.models.participants', Participant=None, ParticipantMapping=None)
    module(f'{pkg}.utils.support_utils', get_support_config=lambda: {'project_id': None})
    spec = importlib.util.spec_from_file_location(
        f'{pkg}.utils.conversation_access', PLUGIN_ROOT / 'utils' / 'conversation_access.py')
    loaded = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, loaded)
    spec.loader.exec_module(loaded)
    return loaded


def _user(uid):
    return types.SimpleNamespace(id=uid + 1000, entity_name='user', entity_meta={'id': uid})


def _chat(*, private=True, run=True, schedule=False, participants=(AUTHOR,)):
    meta = {}
    if run:
        meta['single_participant'] = {'entity_name': 'application', 'id': 2}
        meta['execution_type'] = 'api'
    if schedule:
        meta['schedule_run_id'] = 9
    return types.SimpleNamespace(id=CONVERSATION, author_id=AUTHOR, is_private=private, meta=meta,
                                 participants=[_user(uid) for uid in participants])


def _group(conversation_id=CONVERSATION):
    return types.SimpleNamespace(id=1, conversation_id=conversation_id)


def test_the_author_decides_their_own_api_run(access):
    assert access.check_continue_access(PROJECT, _chat(), _group(), AUTHOR) is None


def test_another_member_does_not_see_a_private_run(access, monkeypatch):
    monkeypatch.setattr(access, '_admin_checker', lambda project_id, user_id: lambda: False)
    assert access.check_continue_access(PROJECT, _chat(), _group(), OTHER) == NOT_FOUND


def test_a_visible_run_is_still_decided_only_by_the_user_who_started_it(access):
    # A public run, or one the caller was added to: they can read it, but approving acts as its author
    for chat in (_chat(private=False), _chat(participants=(AUTHOR, OTHER))):
        assert access.check_continue_access(PROJECT, chat, _group(), OTHER) == (
            {'error': 'Only the user who started this run can continue, approve or reject it'}, 403)


def test_a_project_admin_reads_the_run_but_may_not_decide_it(access, monkeypatch):
    monkeypatch.setattr(access, '_admin_checker', lambda project_id, user_id: lambda: user_id == OTHER)
    assert access.check_continue_access(PROJECT, _chat(), _group(), OTHER) == (
        {'error': 'Only the user who started this run can continue, approve or reject it'}, 403)
    # A private chat that is not a run stays hidden from the admin, as its GET is
    assert access.check_continue_access(PROJECT, _chat(run=False), _group(), OTHER) == NOT_FOUND


def test_a_paused_answer_from_another_conversation_is_not_found(access):
    assert access.check_continue_access(PROJECT, _chat(), _group(conversation_id=99), AUTHOR) == NOT_FOUND
    assert access.check_continue_access(PROJECT, _chat(), None, AUTHOR) == NOT_FOUND
    assert access.check_continue_access(PROJECT, None, _group(), AUTHOR) == NOT_FOUND


def test_a_shared_private_chat_keeps_its_participants(access):
    chat = _chat(run=False, participants=(AUTHOR, SHARED))
    assert access.check_continue_access(PROJECT, chat, _group(), SHARED) is None
    assert access.check_continue_access(PROJECT, chat, _group(), OTHER) == NOT_FOUND


def test_a_public_chat_is_open_to_the_project(access):
    chat = _chat(private=False, run=False)
    assert access.check_continue_access(PROJECT, chat, _group(), OTHER) is None


def test_a_schedule_run_made_public_is_still_continued_only_by_its_starter(access):
    # The author can make a schedule or webhook run chat public; a plain continue skips the schedule owner rule
    chat = _chat(private=False, schedule=True)
    assert access.check_continue_access(PROJECT, chat, _group(), OTHER) == (
        {'error': 'Only the user who started this run can continue, approve or reject it'}, 403)
    assert access.check_continue_access(PROJECT, chat, _group(), AUTHOR) is None


def test_a_private_schedule_run_is_not_found_for_another_member(access, monkeypatch):
    monkeypatch.setattr(access, '_admin_checker', lambda project_id, user_id: lambda: False)
    assert access.check_continue_access(PROJECT, _chat(schedule=True), _group(), OTHER) == NOT_FOUND


def test_the_access_check_runs_after_its_session_is_closed():
    source = (PLUGIN_ROOT / 'rpc' / 'chat_all.py').read_text()
    tree = ast.parse(source)
    helper = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == '_continue_access_refusal')
    session_block = next(n for n in helper.body if isinstance(n, ast.With))
    assert 'check_continue_access' not in ast.get_source_segment(source, session_block)
    assert 'check_continue_access' in ast.get_source_segment(source, helper)


def test_a_plain_continue_of_someone_elses_run_is_refused_too(access):
    # A token-limit or plain continue resumes the run as well: only its starter may do it
    chat = _chat(private=False)
    assert access.check_continue_access(PROJECT, chat, _group(), OTHER) == (
        {'error': 'Only the user who started this run can continue, approve or reject it'}, 403)


def test_a_plain_continue_of_a_public_chat_keeps_the_post_rule(access):
    chat = _chat(private=False, run=False)
    assert access.check_continue_access(PROJECT, chat, _group(), OTHER) is None


def test_a_failing_admin_lookup_refuses_as_not_found(access, monkeypatch):
    def broken(project_id, user_id):
        def check():
            raise TimeoutError('admin RPC')
        return check
    monkeypatch.setattr(access, '_admin_checker', broken)
    assert access.check_continue_access(PROJECT, _chat(), _group(), OTHER) == NOT_FOUND


def _continue_body():
    source = (PLUGIN_ROOT / 'rpc' / 'chat_all.py').read_text()
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == 'continue_predict_sio':
            return ast.get_source_segment(source, node)
    raise AssertionError('continue_predict_sio not found')


def test_the_check_runs_before_any_resume_and_not_for_an_internal_replay():
    body = _continue_body()
    owner_check = body.index('_check_schedule_decision(parsed')
    access_check = body.index('self._continue_access_refusal(parsed')
    # After the schedule owner check, inside the same "not an internal replay" block, before anything resumes
    assert owner_check < access_check
    assert access_check < body.index('self.is_chat_run_stopped(')
    assert access_check < body.index('check_resume(')
    assert access_check < body.index('self._continue_child_resume(')
    guard = body.rindex('if _internal_token is not INTERNAL_CONTINUE_TOKEN:', 0, access_check)
    assert body.index('if schedule_decision is None:', guard) < access_check
