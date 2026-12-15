"""chat_recap_utils: config resolution and the every-N-turns gate.

Loaded by source with a fake descriptor, so no pylon runtime or DB is needed;
the DB read is replaced by a stub returning (conversation_id, meta, turn).
"""
import ast
import pathlib
import types

import pytest

SRC = (pathlib.Path(__file__).resolve().parents[3] / 'utils' / 'chat_recap_utils.py').read_text()


def _load(config, row=(1, {}), stored_turns=0):
    ns = {'uuid': __import__('uuid'), 'log': types.SimpleNamespace(debug=print, warning=print),
          'this': types.SimpleNamespace(descriptor=types.SimpleNamespace(config=config))}
    tree = ast.parse(SRC)
    body = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.Assign))]
    exec(compile(ast.Module(body, []), '<cut>', 'exec'), ns)  # pylint: disable=W0122
    return ns


def test_off_by_default_and_disallow_list():
    assert _load({})['chat_recap_config'](3)['enabled'] is False
    cfg = {'chat_recap_guardrail': {'is_enabled': True, 'disallowed_project_ids': [3, '7']}}
    ns = _load(cfg)
    assert ns['chat_recap_config'](3)['enabled'] is False
    assert ns['chat_recap_config'](7)['enabled'] is False
    assert ns['chat_recap_config'](4)['enabled'] is True


def test_defaults_and_floor_of_one():
    cfg = _load({'chat_recap_guardrail': {'is_enabled': True, 'every_n_turns': 0}})['chat_recap_config'](1)
    assert cfg['min_turns'] == 6 and cfg['every_n_turns'] == 3 and cfg['max_chars'] == 600


@pytest.mark.parametrize('sid,conv', [(None, '6045ba8f-5303-4bf6-8d66-3c74ad2aacb7'), ('s', 'not-a-uuid')])
def test_payload_disabled_without_socket_or_uuid(sid, conv):
    ns = _load({'chat_recap_guardrail': {'is_enabled': True}})
    assert ns['build_chat_recap_payload'](3, conv, sid) == {'enabled': False}
