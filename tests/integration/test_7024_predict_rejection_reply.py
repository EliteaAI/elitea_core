"""Regression tests for issue #7024.

A socket that reconnects with an expired session is stored by the server as an anonymous user.
``chat_predict`` / ``chat_continue_predict`` then hit the project-membership check and used to
``return`` without a reply, so the client's reply placeholder spun forever. Any unexpected error
raised while starting the run was only logged by pylon, with the same result.

``sio/all.py`` is loaded through the shared ``sio_all`` fixture (``fixtures/sio_harness.py``).
"""
import ast
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from fixtures.sio_harness import sio_helper

CONVERSATION_UUID = 'conv-uuid-1'
QUESTION_ID = 'question-1'
MESSAGE_ID = 'message-1'


class _Handler:
    """Minimal stand-in for the SIO mixin's `self`."""

    def __init__(self, sio_all):
        self.context = types.SimpleNamespace(sio=MagicMock())
        self.chat_predict_sio = MagicMock()
        self.chat_continue_predict_sio = MagicMock()


@pytest.fixture
def handler(sio_all):
    return _Handler(sio_all)


@pytest.fixture
def parsed_payload(sio_all):
    """Both payload models are stubbed in the harness, so hand the handlers a ready parse result."""
    parsed = types.SimpleNamespace(
        project_id=1, conversation_uuid=CONVERSATION_UUID, question_id=QUESTION_ID, message_id=MESSAGE_ID,
        model_dump=lambda: {'project_id': 1},
    )
    sio_all.SioPredictModel.model_validate.return_value = parsed
    sio_all.SioContinuePredictModel.model_validate.return_value = parsed
    return parsed


def _emitted(handler):
    (call,) = handler.context.sio.emit.call_args_list
    return call.kwargs


@pytest.mark.parametrize('handler_name, event, message_id', [
    ('predict', 'chat_predict', QUESTION_ID),
    ('continue_predict', 'chat_continue_predict', MESSAGE_ID),
])
def test_anonymous_socket_gets_an_unauthenticated_reply(
    sio_all, handler, parsed_payload, handler_name, event, message_id,
):
    sio_all.auth.is_sio_user_in_project.return_value = False

    with pytest.raises(sio_all.SioValidationError):
        getattr(sio_all.SIO, handler_name)(handler, 'sid-1', {})

    emitted = _emitted(handler)
    assert emitted['to'] == 'sid-1'
    assert emitted['event'] == 'socket_validation_error'
    assert emitted['data']['event'] == event
    assert emitted['data']['code'] == 'socket_unauthenticated'
    assert emitted['data']['stream_id'] == CONVERSATION_UUID
    assert emitted['data']['message_id'] == message_id
    handler.chat_predict_sio.assert_not_called()
    handler.chat_continue_predict_sio.assert_not_called()


@pytest.mark.parametrize('handler_name, runner', [
    ('predict', 'chat_predict_sio'),
    ('continue_predict', 'chat_continue_predict_sio'),
])
def test_unexpected_failure_while_starting_a_run_is_reported_to_the_sender(
    sio_all, handler, parsed_payload, handler_name, runner,
):
    sio_all.auth.is_sio_user_in_project.return_value = True
    getattr(handler, runner).side_effect = RuntimeError('connection to rpc timed out')

    with pytest.raises(sio_all.SioValidationError):
        getattr(sio_all.SIO, handler_name)(handler, 'sid-1', {})

    data = _emitted(handler)['data']
    assert data['content'] == sio_all.SEND_FAILED_MESSAGE
    # The exception text names internals and must stay in the log
    assert 'rpc' not in str(data['content'])
    assert 'code' not in data


def test_pool_saturation_gets_a_retry_hint(sio_all, handler, parsed_payload):
    sio_all.auth.is_sio_user_in_project.return_value = True
    handler.chat_predict_sio.side_effect = sio_all.PoolSaturationError(pool='agents')

    with pytest.raises(sio_all.SioValidationError):
        sio_all.SIO.predict(handler, 'sid-1', {})

    assert 'busy' in _emitted(handler)['data']['content']


def test_validation_error_from_the_runner_is_not_reported_twice(sio_all, handler, parsed_payload):
    sio_all.auth.is_sio_user_in_project.return_value = True
    already_reported = sio_all.SioValidationError(
        sio=MagicMock(), sid=None, event='chat_predict', error='denied', stream_id='s',
    )
    handler.chat_predict_sio.side_effect = already_reported

    with pytest.raises(sio_all.SioValidationError) as exc_info:
        sio_all.SIO.predict(handler, 'sid-1', {})

    assert exc_info.value is already_reported
    handler.context.sio.emit.assert_not_called()


def test_code_is_only_sent_when_set(sio_all):
    sio = MagicMock()
    sio_all.SioValidationError(sio=sio, sid='sid-1', event='x', error='e', stream_id='s')
    assert 'code' not in sio.emit.call_args.kwargs['data']


def test_a_refusal_the_runner_already_sent_is_not_followed_by_a_second_frame(sio_all, handler, parsed_payload):
    """The paths inside the runner that refuse a send answer it themselves and return, so the wrapper that
    turns an unexpected exception into a reply has nothing to add and must not send a second frame."""
    sio_all.auth.is_sio_user_in_project.return_value = True
    utils = sio_helper('sio_utils')

    def runner(**_kwargs):
        utils.emit_refusal(
            handler.context.sio, 'sid-1', 'room', 'chat_predict', 'Conversation is locked', 'conv-uuid-1', 'question-1',
        )
        return {'error': 'Conversation is locked'}

    handler.chat_predict_sio.side_effect = runner

    sio_all.SIO.predict(handler, 'sid-1', {})

    frames = [call.kwargs for call in handler.context.sio.emit.call_args_list]
    assert len(frames) == 1
    assert frames[0]['data']['content'] == 'Conversation is locked'


def test_a_guardrail_refusal_is_reported_once(sio_all, handler, parsed_payload):
    """The input guardrail answers through the stream and then raises an error that carries no socket: the
    wrapper lets it through untouched, so the sender is not told twice."""
    sio_all.auth.is_sio_user_in_project.return_value = True
    utils = sio_helper('sio_utils')
    reported = utils.SioValidationError(
        sio=handler.context.sio, sid=None, event='chat_predict', error='Blocked by policy', stream_id='conv-uuid-1',
    )
    handler.chat_predict_sio.side_effect = reported

    with pytest.raises(utils.SioValidationError) as raised:
        sio_all.SIO.predict(handler, 'sid-1', {})

    assert raised.value is reported
    handler.context.sio.emit.assert_not_called()


def test_application_continue_message_anonymous_socket_gets_a_reply(sio_all, handler):
    """application_continue_message used to silently return when the project-membership check failed (#7024).
    The sender now gets a socket_validation_error frame so the client can settle the reply placeholder."""
    sio_all.auth.is_sio_user_in_project.return_value = False

    with pytest.raises(sio_all.SioValidationError):
        sio_all.SIO.application_continue_message(handler, 'sid-1', {
            'project_id': 1, 'message_id': 'msg-uuid-1',
        })

    emitted = _emitted(handler)
    assert emitted['to'] == 'sid-1'
    assert emitted['event'] == 'socket_validation_error'
    assert emitted['data']['event'] == 'application_continue_message'
    assert emitted['data']['code'] == 'socket_unauthenticated'
    assert emitted['data']['message_id'] == 'msg-uuid-1'


def test_every_socket_class_function_is_bound_by_pylon():
    """An undecorated member is not on the module, so calling it from a handler raises AttributeError (#8130)."""
    tree = ast.parse((Path(__file__).parents[2] / 'sio' / 'all.py').read_text())
    (handlers,) = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'SIO']

    unbound = [node.name for node in handlers.body if isinstance(node, ast.FunctionDef) and not node.decorator_list]

    assert unbound == []
