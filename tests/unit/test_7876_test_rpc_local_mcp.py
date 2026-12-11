"""#7876: the toolkit Test and MCP connection test tell the runtime a local MCP is one, and skip the built-in validator.

``test_toolkit_tool_sio``, ``test_mcp_connection_sio`` and ``_test_toolkit_is_local_mcp`` are compiled from
``rpc/application.py`` (too heavy to import) with the real ``utils/toolkit_meta.py``; every other name they read is a
mock. What the run is handed is captured where the rebuilt config goes to ``resolve_internal_mcp_tools``.
"""
import ast
import builtins
import contextlib
import importlib.util
import pathlib
import types
from unittest import mock

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PROJECT_ID, USER_ID, SID = 2, 3, 'sid-1'
FUNCTIONS = ('test_toolkit_tool_sio', 'test_mcp_connection_sio')


def _toolkit_meta():
    spec = importlib.util.spec_from_file_location('toolkit_meta_7876_rpc', PLUGIN_ROOT / 'utils' / 'toolkit_meta.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _nodes():
    tree = ast.parse((PLUGIN_ROOT / 'rpc' / 'application.py').read_text())
    rpc = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'RPC')
    found = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == '_test_toolkit_is_local_mcp']
    found += [node for node in rpc.body if isinstance(node, ast.FunctionDef) and node.name in FUNCTIONS]
    for node in found:
        node.decorator_list = []
    return found


class Env:
    def __init__(self):
        self.registered = {}
        self.stored_meta = None
        self.expanded = []
        self.validated = []
        self.pat_checked = []
        self.handed = []
        self.row_reads = []
        nodes = _nodes()
        read = {name.id for node in nodes for name in ast.walk(node)
                if isinstance(name, ast.Name) and isinstance(name.ctx, ast.Load)}
        namespace = {name: mock.MagicMock() for name in read if not hasattr(builtins, name)}
        toolkit_meta = _toolkit_meta()
        namespace.update(
            Optional=mock.MagicMock(), uuid4=lambda: 'uuid', INDEX_WRITE_TOOLS={},
            strip_platform_fields=lambda data: [], run_identity_applies=lambda sid: False,
            is_local_mcp=toolkit_meta.is_local_mcp, with_local_mcp=toolkit_meta.with_local_mcp,
            get_mcp_schemas=lambda project_id, user_id: self.registered,
            expand_toolkit_settings=self._expand, require_internal_mcp_pat=self._pat,
            resolve_internal_mcp_tools=self._handed,
            InternalMcpPatError=type('InternalMcpPatError', (Exception,), {}),
            db=types.SimpleNamespace(get_session=self._session),
            EliteATool=types.SimpleNamespace(meta='meta', id=mock.MagicMock()),
            auth=types.SimpleNamespace(is_sio_user_in_project=lambda sid, project_id: True,
                                       sio_users={SID: {'id': USER_ID}},
                                       current_user=lambda auth_data=None: {'id': USER_ID}),
        )
        exec(compile(ast.Module(nodes, []), 'rpc/application.py', 'exec'), namespace)  # pylint: disable=W0122
        self.namespace = namespace
        self.module = mock.MagicMock()
        self.module.toolkit_settings_validator = self._validate

    def _expand(self, toolkit_type, settings, project_id=None, user_id=None):
        self.expanded.append(toolkit_type)
        return {**settings, 'expanded': True}

    def _validate(self, settings, type_, project_id, user_id):
        self.validated.append(type_)
        return {'ok': True}

    def _pat(self, toolkit_config, user_id):
        self.pat_checked.append(dict(toolkit_config))

    def _handed(self, tools, user_id, project_id, **kwargs):
        self.handed.extend(dict(tool) for tool in tools)

    @contextlib.contextmanager
    def _session(self, project_id):
        self.row_reads.append(project_id)
        stored = None if self.stored_meta is None else types.SimpleNamespace(meta=self.stored_meta)
        query = mock.MagicMock()
        query.where.return_value.first.return_value = stored
        yield types.SimpleNamespace(query=lambda *_: query)

    def run(self, function, toolkit_config):
        data = {'toolkit_config': dict(toolkit_config), 'tool_name': 'get_issue', 'project_id': PROJECT_ID}
        with contextlib.suppress(Exception):
            self.namespace[function](self.module, SID, data)
        [handed] = self.handed
        return handed


@pytest.fixture
def env():
    return Env()


SAVED = {'toolkit_id': 9, 'type': 'mcp_jira', 'toolkit_name': 'Mine', 'settings': {'selected_tools': ['get_issue']}}
UNSAVED = {'type': 'mcp_jira', 'toolkit_name': 'Mine', 'settings': {'selected_tools': ['get_issue']}}


@pytest.mark.parametrize('function', FUNCTIONS)
@pytest.mark.parametrize('stored', [{'local_mcp': True}, {'mcp': True, 'categories': ['MCP']}])
def test_a_saved_local_mcp_is_marked_from_its_row_and_not_validated_as_the_built_in(env, function, stored):
    env.stored_meta = stored

    handed = env.run(function, SAVED)

    assert handed['meta'] == {'local_mcp': True}
    assert handed['settings'] == SAVED['settings']
    assert env.expanded == [] and env.validated == []
    assert env.pat_checked[0]['meta']['local_mcp'] is True


@pytest.mark.parametrize('function', FUNCTIONS)
def test_a_saved_built_in_stays_one_whatever_the_caller_claims(env, function):
    env.stored_meta = {}
    env.registered = {'mcp_jira': {}}

    handed = env.run(function, {**SAVED, 'meta': {'local_mcp': True}})

    assert handed['meta'] == {}
    assert env.expanded == ['mcp_jira'] and env.validated == ['mcp_jira']


@pytest.mark.parametrize('function', FUNCTIONS)
def test_an_unsaved_local_mcp_is_marked_when_its_server_is_registered(env, function):
    env.registered = {'mcp_jira': {}}

    handed = env.run(function, {**UNSAVED, 'meta': {'local_mcp': True}})

    assert handed['meta'] == {'local_mcp': True}
    assert env.expanded == []


@pytest.mark.parametrize('function', FUNCTIONS)
def test_an_unsaved_claim_without_a_registered_server_is_dropped(env, function):
    handed = env.run(function, {**UNSAVED, 'meta': {'local_mcp': True}})

    assert handed['meta'] == {}
    assert env.expanded == ['mcp_jira'] and env.validated == ['mcp_jira']


class TestWhichRowDecides:
    """``_test_toolkit_is_local_mcp`` reads only a row of this project, and only for an integer id."""

    def test_a_toolkit_of_another_project_is_not_read_from_this_one(self, env):
        env.stored_meta = {'local_mcp': True}
        is_local = env.namespace['_test_toolkit_is_local_mcp']

        assert is_local(PROJECT_ID, USER_ID, {**SAVED, 'toolkit_id': 5, 'project_id': 1, 'meta': {}}) is False
        assert env.row_reads == []

    def test_a_toolkit_of_another_project_is_decided_by_its_meta_and_the_registry(self, env):
        env.registered = {'mcp_jira': {}}
        is_local = env.namespace['_test_toolkit_is_local_mcp']

        assert is_local(PROJECT_ID, USER_ID, {**SAVED, 'project_id': 99, 'meta': {'local_mcp': True}}) is True
        assert is_local(PROJECT_ID, USER_ID, {**SAVED, 'project_id': 99, 'type': 'github',
                                              'meta': {'local_mcp': True}}) is False
        assert env.row_reads == []

    def test_a_toolkit_of_this_project_is_read_here(self, env):
        env.stored_meta = {'local_mcp': True}
        is_local = env.namespace['_test_toolkit_is_local_mcp']

        assert is_local(PROJECT_ID, USER_ID, {**SAVED, 'project_id': PROJECT_ID, 'meta': {}}) is True
        assert env.row_reads == [PROJECT_ID]

    @pytest.mark.parametrize('toolkit_id', ['9', 'x', 9.0, None])
    def test_an_id_that_is_not_an_integer_is_never_looked_up(self, env, toolkit_id):
        env.registered = {'mcp_jira': {}}
        is_local = env.namespace['_test_toolkit_is_local_mcp']

        assert is_local(PROJECT_ID, USER_ID, {**SAVED, 'toolkit_id': toolkit_id, 'meta': {'local_mcp': True}}) is True
        assert is_local(PROJECT_ID, USER_ID, {**SAVED, 'toolkit_id': toolkit_id, 'meta': {}}) is False
        assert env.row_reads == []


def _participant_payload_function():
    tree = ast.parse((PLUGIN_ROOT / 'rpc' / 'chat_all.py').read_text())
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'generate_toolkit_participant_payload')
    namespace = {name: mock.MagicMock() for name in
                 {n.id for n in ast.walk(node) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
                 if not hasattr(builtins, name)}
    return node, namespace


@pytest.mark.parametrize('stored_meta, carried', [({'local_mcp': True, 'mcp': True}, {'local_mcp': True, 'mcp': True}),
                                                  (None, {})])
def test_a_chat_toolkit_participant_hands_the_test_its_meta(stored_meta, carried):
    node, namespace = _participant_payload_function()
    toolkit = {'name': 'Mine', 'type': 'jira', 'settings': {'selected_tools': ['get_issue']}, 'meta': stored_meta}
    namespace['this'] = types.SimpleNamespace(module=types.SimpleNamespace(get_toolkit_by_id=lambda **kw: toolkit))
    exec(compile(ast.Module([node], []), 'rpc/chat_all.py', 'exec'), namespace)  # pylint: disable=W0122
    msg_group = types.SimpleNamespace(sent_to=types.SimpleNamespace(entity_meta={'id': 9, 'project_id': 99}))
    predict = mock.MagicMock(llm_settings=None, conversation_uuid=None)

    payload = namespace['generate_toolkit_participant_payload'](mock.MagicMock(), msg_group, predict)

    assert payload['toolkit_config']['meta'] == carried
    assert payload['toolkit_config']['project_id'] == 99


class TestLocalMcpCheckFailure:
    """A failing lookup tests the toolkit as not local instead of escaping the socket handler's error handling."""

    def test_a_registry_that_raises_is_not_local(self, env):
        def unreachable(project_id, user_id):
            raise TimeoutError('rpc timeout')
        env.namespace['get_mcp_schemas'] = unreachable

        assert env.namespace['_test_toolkit_is_local_mcp'](
            PROJECT_ID, USER_ID, {**UNSAVED, 'meta': {'local_mcp': True}}) is False

    def test_a_database_that_raises_is_not_local(self, env):
        def broken(project_id):
            raise ConnectionError('db down')
        env.namespace['db'] = types.SimpleNamespace(get_session=broken)

        assert env.namespace['_test_toolkit_is_local_mcp'](PROJECT_ID, USER_ID, SAVED) is False

    @pytest.mark.parametrize('function', FUNCTIONS)
    def test_the_test_still_runs_as_a_built_in_when_the_check_fails(self, env, function):
        def broken(project_id):
            raise ConnectionError('db down')
        env.namespace['db'] = types.SimpleNamespace(get_session=broken)

        handed = env.run(function, SAVED)

        assert handed['meta'] == {}
        assert env.expanded == ['mcp_jira']


# --- #7915: the MCP connection test is not an admitted task, so its saved login is never deferred -------------------

def test_7915_the_mcp_connection_test_injects_the_saved_login_at_once(env):
    # Under enforce an admitted run waits for the credential decision (deferred); this task is never admitted, so
    # deferring would leave the mark unconsumed and the saved login unused. It must inject straight away.
    calls = []
    env.namespace['inject_stored_logins'] = lambda payload, project_id, user_id, **kwargs: calls.append(kwargs)
    env.registered = {'mcp_jira': {}}

    env.run('test_mcp_connection_sio', UNSAVED)

    assert calls == [{'defer': False}]
