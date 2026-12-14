"""#7876: the import fallback that writes a toolkit row past Pydantic keeps a local MCP claim only where it can hold.

``_create_minimal_toolkit`` runs from the real ``rpc/import_wizzard.py`` with the real ``utils/toolkit_meta.py`` and the
real ``local_mcp_claim_holds`` lifted out of ``models/pd/tool.py``; the registries and the database are fakes.
"""
import ast
import contextlib
import importlib.util
import pathlib
import sys
import textwrap
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'wizardpkg_7876'
PROJECT_ID, AUTHOR_ID = 2, 3
LOCAL = {'local_mcp': True, 'mcp': True, 'categories': ['MCP']}
LEGACY = {'mcp': True, 'categories': ['MCP']}
INCOMPLETE = {'import_incomplete': True, 'import_note': 'Created with missing credentials - requires configuration'}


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


def _lifted_claim_check(namespace):
    source = (PLUGIN_ROOT / 'models' / 'pd' / 'tool.py').read_text()
    node = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == 'local_mcp_claim_holds')
    exec(textwrap.dedent('\n'.join(source.splitlines()[node.lineno - 1:node.end_lineno])), namespace)  # pylint: disable=W0122
    return namespace['local_mcp_claim_holds']


class Env:
    def __init__(self):
        self.toolkit_schemas = {'github': {}}
        self.registered = {}
        self.provider_hub = {}
        self.saved = []

    def get_tool_schemas_provider_hub(self, project_id, user_id):
        return self.provider_hub


@pytest.fixture
def env(isolated_sys_modules):
    env = Env()
    for stubbed in [name for name, mod in sys.modules.items()
                    if name.split('.')[0] in ('sqlalchemy', 'pydantic') and getattr(mod, '__file__', None) is None]:
        del sys.modules[stubbed]
    for name in (PKG, f'{PKG}.rpc', f'{PKG}.models', f'{PKG}.models.pd', f'{PKG}.utils'):
        _module(name)
    toolkit_meta = _load(f'{PKG}.utils.toolkit_meta', 'utils/toolkit_meta.py')
    claim_holds = _lifted_claim_check({
        'this': types.SimpleNamespace(module=env), 'is_local_mcp': toolkit_meta.is_local_mcp,
        'get_mcp_schemas': lambda project_id, user_id: env.registered,
        '_stored_toolkit': lambda project_id, toolkit_id: None,
    })
    _module(f'{PKG}.models.pd.tool', local_mcp_claim_holds=claim_holds)
    _module(f'{PKG}.models.pd.import_wizard', IMPORT_MODEL_ENTITY_MAPPER={}, DEPRECATED_ENTITIES=())
    _module(f'{PKG}.models.pd.skill', SkillImportResultModel=None)
    _module(f'{PKG}.utils.application_tools', wrap_provider_hub_secret_fields=lambda type_, settings, project_id, blank_on_error=False: None)
    _module(f'{PKG}.utils.skill_utils', attach_skill_to_agent=None, SkillError=Exception,
            SkillLimitExceededError=Exception)
    _module(f'{PKG}.utils.export_import_utils', ENTITY_IMPORT_MAPPER={}, _wrap_import_error=None,
            _wrap_import_result=None)

    class EliteATool:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs, id=len(env.saved) + 1)
            env.saved.append(self)

    _module(f'{PKG}.models.all', EliteATool=EliteATool)

    @contextlib.contextmanager
    def session(project_id):
        yield types.SimpleNamespace(add=lambda row: None, commit=lambda: None)

    noop = lambda *a, **k: None  # noqa: E731
    _module('tools', rpc_tools=types.SimpleNamespace(RpcMixin=object), db=types.SimpleNamespace(get_session=session))
    _module('pylon')
    _module('pylon.core')
    _module('pylon.core.tools', web=types.SimpleNamespace(rpc=lambda *a, **k: (lambda f: f)),
            log=types.SimpleNamespace(debug=noop, info=noop, warning=noop, error=noop))
    env.wizard = _load(f'{PKG}.rpc.import_wizzard', 'rpc/import_wizzard.py')
    return env


def saved_meta(env, toolkit_type, meta, settings=None):
    env.wizard._create_minimal_toolkit(PROJECT_ID, AUTHOR_ID, toolkit_type, 'Imported', settings=settings,
                                       selected_tools=['get_issue'], meta=dict(meta))
    [row] = env.saved
    return row.meta


@pytest.mark.parametrize('claim', [LOCAL, LEGACY])
def test_a_claim_on_a_built_in_with_no_server_is_not_saved(env, claim):
    meta = saved_meta(env, 'github', claim)

    assert meta == INCOMPLETE


@pytest.mark.parametrize('claim', [LOCAL, LEGACY])
def test_a_claim_on_a_registered_server_is_saved_with_the_marker(env, claim):
    env.registered = {'github': {}}

    assert saved_meta(env, 'github', claim) == {**claim, 'local_mcp': True, **INCOMPLETE}


def test_a_claim_on_a_type_no_built_in_has_is_saved(env):
    assert saved_meta(env, 'my_server', LOCAL) == {**LOCAL, **INCOMPLETE}


@pytest.mark.parametrize('toolkit_type', ['github', 'my_server'])
def test_no_claim_saves_the_meta_as_before(env, toolkit_type):
    env.registered = {toolkit_type: {}}

    assert saved_meta(env, toolkit_type, {'icon_meta': {'name': 'x'}}) == {'icon_meta': {'name': 'x'}, **INCOMPLETE}


def test_a_claim_on_a_provider_hub_toolkit_is_not_saved(env):
    env.registered = {'hub': {}}

    meta = saved_meta(env, 'hub', {'local_mcp': True}, settings={'module': 'hub_loader'})

    assert meta == INCOMPLETE
