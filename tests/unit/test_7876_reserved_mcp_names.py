"""#7876: a local MCP server may not take a platform kind name the platform compares by equality.

``application``, ``mcp`` and ``artifact`` (exactly, case-sensitive) are declined with ``reserved_name`` on both
registration paths; every other name, integration names included, registers. ``sio/mcp.py`` runs through the shared
``fixtures/sio_harness.py`` loader with the real ``ServersStorage``.
"""
import json
import pathlib
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from fixtures.sio_harness import SIO_PKG, load_sio_module, unload_sio_module  # noqa: E402  pylint: disable=C0413

SID = 'sid-1'
PROJECT_ID = 13
RESERVED = ['application', 'mcp', 'artifact']


@pytest.fixture
def mcp():
    load_sio_module()
    module = sys.modules[f'{SIO_PKG}.sio.mcp']
    module.auth.is_sio_user_in_project.reset_mock()
    module.auth.is_sio_user_in_project.return_value = True
    module.auth.sio_users = {SID: {'user_id': 1}}
    module.auth.current_user.side_effect = lambda auth_data: {'id': auth_data['user_id']}
    module.mcp_notification_to_sid.reset_mock()
    yield module
    unload_sio_module()


@pytest.fixture
def platform():
    storage = sys.modules[f'{SIO_PKG}.utils.mcp_servers_storage'].ServersStorage()
    return SimpleNamespace(servers_storage=storage, context=SimpleNamespace(sio=MagicMock()))


def _payload(*names):
    return {'project_id': PROJECT_ID, 'timeout_tools_list': 30, 'timeout_tools_call': 60,
            'toolkit_configs': [{'name': name, 'tools': []} for name in names]}


def _snapshot(*names):
    return {**_payload(*names), 'protocol': 2, 'client_id': 'client-1',
            'epoch': '0190a000-0000-7000-8000-000000000001', 'generation': 1}


def _connect(mcp, platform, data):
    return json.loads(json.dumps(mcp.SIO.mcp_connect(platform, SID, data)))


@pytest.mark.parametrize('build', [_payload, _snapshot], ids=['add', 'snapshot'])
@pytest.mark.parametrize('name', RESERVED)
def test_a_platform_kind_name_is_declined_as_reserved(mcp, platform, build, name):
    ack = _connect(mcp, platform, build('jira', name))

    assert ack['registered'] == ['jira']
    assert ack['declined'] == [{'name': name, 'reason': 'reserved_name'}]
    assert set(platform.servers_storage.get_servers_dict(PROJECT_ID)) == {'jira'}


@pytest.mark.parametrize('build', [_payload, _snapshot], ids=['add', 'snapshot'])
def test_the_reserved_name_is_matched_after_sanitizing(mcp, platform, build):
    ack = _connect(mcp, platform, build('1application-'))

    assert ack['declined'] == [{'name': '1application-', 'reason': 'reserved_name'}]


@pytest.mark.parametrize('build', [_payload, _snapshot], ids=['add', 'snapshot'])
@pytest.mark.parametrize('name', ['Application', 'MCP', 'Artifact', 'memory', 'my_application', 'jira', 'mcp_atlassian'])
def test_any_other_name_registers(mcp, platform, build, name):
    ack = _connect(mcp, platform, build(name))

    assert ack['registered'] == [name] and ack['declined'] == []


def test_the_add_path_tells_the_client_the_reason(mcp, platform):
    _connect(mcp, platform, _payload('application', '123'))

    notified = [call.args[1] for call in mcp.mcp_notification_to_sid.call_args_list]
    assert notified == ['application - declined (reserved name).', '123 - declined (invalid name).']


def _snapshot_with_failed(*failed):
    return {**_snapshot('jira'), 'failed_servers': [
        {'name': name, 'transport': 'stdio', 'kind': 'exited', 'message': 'exited during start.'} for name in failed]}


@pytest.mark.parametrize('name', [*RESERVED, '123', '-'])
def test_a_failed_server_with_a_reserved_or_invalid_name_is_dropped(mcp, platform, name):
    ack = _connect(mcp, platform, _snapshot_with_failed(name))

    assert ack['failed'] == []


@pytest.mark.parametrize('name', ['Mcp', 'my_server'])
def test_a_failed_server_with_any_other_name_is_kept(mcp, platform, name):
    ack = _connect(mcp, platform, _snapshot_with_failed(name))

    assert ack['failed'] == [name]
    assert platform.servers_storage.get_failed_server(PROJECT_ID, name) is not None
