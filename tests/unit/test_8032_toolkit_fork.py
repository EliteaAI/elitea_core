"""#8032: a toolkit fork finishes, and the copy keeps its credentials, enabled tools and link to the source.

Runs the real ``fork_toolkit`` handler, import wizard and import models on settings sanitized by the real export helpers.
"""
import ast
import contextlib
import importlib.util
import pathlib
import re
import sys
import types
from typing import Any

import pytest

pytestmark = pytest.mark.unit

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'forkpkg_8032'
SOURCE, TARGET, AUTHOR = 508, 540, 3
MISSING_CREDENTIAL = '{"error_type": "%s", "credential_id": "gh"}'


def _module(name, **attrs):
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    mod.__path__ = []
    sys.modules[name] = mod
    return mod


def _load(dotted, relative):
    spec = importlib.util.spec_from_file_location(dotted, PLUGIN_ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[dotted] = module
    spec.loader.exec_module(module)
    return module


def _export_settings(settings):
    """Sanitize ``settings`` with the export's own helpers, lifted out of their heavy module."""
    source = (PLUGIN_ROOT / 'utils' / 'export_import.py').read_text()
    wanted = {'SETTINGS_EXCLUDE_KEYS', '_sanitize_pgvector_configuration', '_filter_internal_keys'}
    nodes = [node for node in ast.parse(source).body
             if getattr(node, 'name', None) in wanted
             or isinstance(node, ast.Assign) and getattr(node.targets[0], 'id', None) in wanted]
    assert len(nodes) == len(wanted)
    namespace = {'Any': Any}
    exec(compile(ast.Module(nodes, []), 'export_import', 'exec'), namespace)  # pylint: disable=W0122
    return namespace['_filter_internal_keys'](namespace['_sanitize_pgvector_configuration'](settings))


class SecretString:
    _secret_pattern = re.compile(r'^{{secret\..+}}$')

    def __init__(self, value):
        self.value = value

    def store_secret(self):
        return '{{secret.stored}}'


def _lifted_secret_wrap():
    source = (PLUGIN_ROOT / 'utils' / 'application_tools.py').read_text()
    [node] = [node for node in ast.parse(source).body
              if getattr(node, 'name', None) == 'wrap_provider_hub_secret_fields']
    namespace = {'find_toolkit_schema_by_type_everywhere': lambda *a: (None, False)}
    exec(compile(ast.Module([node], []), 'application_tools', 'exec'), namespace)  # pylint: disable=W0122
    return namespace['wrap_provider_hub_secret_fields']


class Platform:
    """The target project: what was sent to creation, what rows were written, which forks exist."""

    def __init__(self):
        self.create_error = None
        self.created = []
        self.minimal_rows = []
        self.enabled_tools = {}
        self.existing_fork = None
        self.fork_lookups = []

    def applications_import_toolkit(self, payload, project_id, author_id):
        if self.create_error:
            raise RuntimeError(self.create_error)
        self.created.append(payload)
        return {'id': 77, 'name': payload['name'], 'meta': payload['meta']}

    def find_existing_toolkit_fork(self, **lookup):
        self.fork_lookups.append(lookup)
        return self.existing_fork

    def get_toolkit_by_id(self, project_id, toolkit_id):
        return {'id': toolkit_id}


@pytest.fixture
def platform(isolated_sys_modules):
    platform = Platform()
    for stubbed in [name for name, mod in sys.modules.items()
                    if name.split('.')[0] in ('sqlalchemy', 'pydantic') and getattr(mod, '__file__', None) is None]:
        del sys.modules[stubbed]
    noop = lambda *a, **k: None  # noqa: E731
    passthrough = lambda *a, **k: (lambda f: f)  # noqa: E731

    @contextlib.contextmanager
    def session(project_id):
        yield types.SimpleNamespace(add=platform.minimal_rows.append, commit=noop)

    class EliteATool:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs, id=88)

    class RpcMixin:
        rpc = types.SimpleNamespace(call=platform)

    class PermissionChecker:
        def __init__(self, project_id):
            pass

        def check_permissions(self, permissions):
            return {}, 200

    request = types.SimpleNamespace(json=None)
    _module('flask', request=request, send_file=noop)
    _module('pylon')
    _module('pylon.core')
    _module('pylon.core.tools', web=types.SimpleNamespace(rpc=passthrough),
            log=types.SimpleNamespace(debug=noop, info=noop, warning=noop, error=noop))
    _module('tools', SecretString=SecretString, VaultClient=lambda project: None, db=types.SimpleNamespace(get_session=session), rpc_tools=types.SimpleNamespace(RpcMixin=RpcMixin),
            api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, with_modes=lambda params: params,
                                            endpoint_metrics=lambda f: f),
            auth=types.SimpleNamespace(current_user=lambda: {'id': AUTHOR},
                                       decorators=types.SimpleNamespace(check_api=passthrough)),
            config=types.SimpleNamespace(ADMINISTRATION_MODE='administration', DEFAULT_MODE='default'))
    for name in (PKG, *(f'{PKG}.{sub}' for sub in ('api', 'api.v2', 'rpc', 'models', 'models.pd', 'utils'))):
        _module(name)
    _module(f'{PKG}.models.all', EliteATool=EliteATool)
    _module(f'{PKG}.models.pd.skill', SkillImportResultModel=None)
    _module(f'{PKG}.models.pd.tool', local_mcp_claim_holds=lambda *a: False)
    _module(f'{PKG}.utils.application_tools', wrap_provider_hub_secret_fields=_lifted_secret_wrap())
    _module(f'{PKG}.utils.skill_utils', attach_skill_to_agent=None, SkillError=Exception,
            SkillLimitExceededError=Exception)
    _module(f'{PKG}.utils.permissions', ProjectPermissionChecker=PermissionChecker)
    _module(f'{PKG}.utils.folder_access', fork_payload_access_error=noop)
    _module(f'{PKG}.utils.constants', PROMPT_LIB_MODE='prompt_lib')

    for real in ('models.pd.import_wizard', 'models.pd.fork', 'utils.toolkit_meta', 'utils.export_import_utils'):
        _load(f'{PKG}.{real}', f'{real.replace(".", "/")}.py')
    wizard = _load(f'{PKG}.rpc.import_wizzard', 'rpc/import_wizzard.py')
    wizard._find_existing_toolkit = noop
    wizard._check_configuration_exists = lambda project_id, title: False
    wizard._update_toolkit_selected_tools = \
        lambda project_id, toolkit_id, selected_tools: platform.enabled_tools.update({toolkit_id: selected_tools})
    platform.import_wizard = wizard.RPC().import_wizard

    handler = _load(f'{PKG}.api.v2.fork_toolkit', 'api/v2/fork_toolkit.py').PromptLibAPI()
    handler.module = platform

    def fork(**overrides):
        request.json = {'toolkits': [{**exported_toolkit(), **overrides}]}
        return handler.post(project_id=TARGET)

    platform.fork = fork
    return platform


def exported_toolkit():
    settings = {
        'bucket': 'docs',
        'github_configuration': {'elitea_title': 'gh', 'private': True, 'configuration_uuid': 'u'},
        'pgvector_configuration': {'elitea_title': 'elitea-pgvector', 'private': True, 'connection_string': 'secret'},
        'selected_tools': ['read_file'],
    }
    return {
        'id': 41, 'type': 'github', 'name': 'Repo', 'description': 'd', 'owner_id': SOURCE, 'author_id': 9,
        'entity': 'toolkits', 'import_uuid': 'uuid-1', 'meta': {}, 'selected_tools': settings['selected_tools'],
        'settings': _export_settings(settings),
    }


def test_a_fork_creates_the_toolkit_and_records_its_source(platform):
    answer, status = platform.fork()

    assert status == 201
    [copy] = answer['result']['toolkits']
    assert (copy['id'], copy['index']) == (77, 0)
    assert copy['meta'] == {'parent_entity_id': 41, 'parent_project_id': SOURCE, 'parent_author_id': 9}


def test_credentials_reach_creation_as_plain_references(platform):
    """A private credential is kept although the project lacks it: it resolves in the user's own project."""
    platform.fork()

    assert platform.created[0]['settings'] == {
        'bucket': 'docs',
        'github_configuration': {'elitea_title': 'gh', 'private': True},
        'pgvector_configuration': {'elitea_title': 'elitea-pgvector', 'private': False},
    }


def test_the_enabled_tools_are_kept(platform):
    platform.fork()

    assert platform.enabled_tools == {77: ['read_file']}


@pytest.mark.parametrize('error_type', ['credential_not_found', 'private_credential_not_found'])
def test_a_missing_credential_creates_a_toolkit_to_configure(platform, error_type):
    platform.create_error = MISSING_CREDENTIAL % error_type

    answer, status = platform.fork()

    assert status == 201
    [copy] = answer['result']['toolkits']
    assert (copy['id'], copy['name'], copy['meta']['import_incomplete']) == (88, 'Repo', True)
    [row] = platform.minimal_rows
    assert row.settings['selected_tools'] == ['read_file']
    assert row.meta['parent_entity_id'] == 41


def test_a_secret_is_not_saved_as_plain_text_when_a_credential_is_missing(platform):
    platform.create_error = MISSING_CREDENTIAL % 'credential_not_found'

    platform.fork(type='mcp', settings={'url': 'https://mcp.test', 'client_secret': 'plain'})

    [row] = platform.minimal_rows
    assert row.settings['client_secret'] == '{{secret.stored}}'


def test_a_complete_copy_does_not_inherit_the_incomplete_mark(platform):
    platform.fork(meta={'label': 'GitHub', 'import_incomplete': True, 'import_note': 'n'})

    assert platform.created[0]['meta'] == {
        'label': 'GitHub', 'parent_entity_id': 41, 'parent_project_id': SOURCE, 'parent_author_id': 9}


def test_any_other_error_still_rejects_the_toolkit(platform):
    platform.create_error = 'settings.bucket: Field required'

    answer, status = platform.fork()

    assert status == 400
    assert answer['errors']['toolkits'] == [{'index': 0, 'msg': 'settings.bucket: Field required'}]
    assert platform.minimal_rows == []


@pytest.mark.parametrize('meta, parent', [
    ({}, (41, SOURCE)),
    (None, (41, SOURCE)),
    ({'parent_entity_id': 5, 'parent_project_id': 6}, (5, 6)),
])
def test_an_earlier_fork_is_reported_instead_of_copied_again(platform, meta, parent):
    platform.existing_fork = 55

    answer, status = platform.fork(meta=meta)

    assert status == 200
    assert [toolkit['id'] for toolkit in answer['already_exists']['toolkits']] == [55]
    assert platform.created == []
    assert platform.fork_lookups == [
        {'target_project_id': TARGET, 'parent_entity_id': parent[0], 'parent_project_id': parent[1]}]
