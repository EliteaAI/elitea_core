"""#6524: a write to an agent or skill in a folder the user may only read, or not see, is refused before anything is saved."""
import importlib.abc
import importlib.util
import sys
import types
from unittest.mock import MagicMock

import pytest

from fixtures.schedule_sqlite import LenientModule

PKG = 'plugins.elitea_core'
PROJECT, AGENT, AGENT_V, CHILD, CHILD_V, SKILL, SKILL_V, TOOLKIT = 3, 1, 11, 2, 21, 5, 51, 8
AGENT_TYPES = ('agent', 'pipeline')
PARENT = {'entity_id': 999, 'entity_version_id': AGENT_V, 'entity_type': 'agent', 'has_relation': True}


class Finder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """Handlers, the folder check and skill_utils are real; every other module of the plugin is a stand-in."""

    def __init__(self, root):
        self.root = root

    def find_spec(self, name, path, target=None):
        if name != 'plugins' and not name.startswith('plugins.'):
            return None
        rel = name[len(PKG) + 1:]
        if rel.startswith('api.v2.') or rel in ('utils.folder_access', 'utils.skill_utils'):
            return importlib.util.spec_from_file_location(name, (self.root / rel.replace('.', '/')).with_suffix('.py'))
        return importlib.util.spec_from_loader(name, self, is_package=True)

    def create_module(self, spec):
        return LenientModule(spec.name)

    def exec_module(self, module):
        module.__path__ = []


@pytest.fixture()
def env(monkeypatch, plugin_root, isolated_sys_modules):
    for name in [n for n in sys.modules if n == 'plugins' or n.startswith('plugins.')]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setattr(sys, 'meta_path', [Finder(plugin_root), *sys.meta_path])
    state = types.SimpleNamespace(levels={}, asked=[], session=MagicMock(), request=MagicMock(args={}, files={}))

    def resolve(project_id, entity_type, entity_id, user_id=None):
        types_ = (entity_type,) if isinstance(entity_type, str) else tuple(entity_type)
        state.asked.append((types_, entity_id))
        return state.levels.get((types_[0], entity_id), 'full')

    rpc = types.SimpleNamespace(timeout=lambda _: types.SimpleNamespace(
        social_resolve_entity_access=resolve,
        social_resolve_entities_access_bulk=lambda project_id, entity_type, entity_ids, user_id=None: {
            i: state.levels[('agent', i)] for i in entity_ids if ('agent', i) in state.levels}))

    def through(*_args, **_kwargs):
        return lambda handler: handler

    def stub(name, **attrs):
        module = LenientModule(name)
        module.__path__ = []
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)

    for name in ('pylon', 'pylon.core', 'pylon.core.tools', 'sqlalchemy', 'sqlalchemy.exc', 'sqlalchemy.orm'):
        stub(name)
    sys.modules['sqlalchemy.exc'].IntegrityError = type('IntegrityError', (Exception,), {})
    stub('flask', request=state.request)
    opened = MagicMock()
    opened.__enter__.return_value = state.session
    stub('tools', register_openapi=through, rpc_tools=types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(rpc=rpc)),
         db=types.SimpleNamespace(get_session=lambda _: opened, with_project_schema_session=lambda _: opened),
         auth=types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=through), current_user=lambda: {'id': 7}),
         api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, with_modes=lambda params: params,
                                         endpoint_metrics=lambda handler: handler))
    models = importlib.import_module(f'{PKG}.models.pd.application')
    tool, skill = (importlib.import_module(f'{PKG}.models.pd.{n}') for n in ('tool', 'skill'))
    body = types.SimpleNamespace(version_id=AGENT_V, entity_version_id=AGENT_V, has_relation=True, skill_version_id=SKILL_V)
    models.ApplicationRelationModel = tool.ToolUpdateRelationModel = MagicMock(parse_obj=lambda _: body)
    skill.SkillUpdateRelationModel = MagicMock(model_validate=lambda _: body)
    tools = importlib.import_module(f'{PKG}.utils.application_tools')
    for name in ('ToolkitChangeRelationError', 'ValidatorNotSupportedError', 'ConfigurationExpandError'):
        setattr(tools, name, type(name, (Exception,), {}))

    def call(module, method, owner=None, body=None, **ids):
        # the owner of the version the endpoint looks up
        state.session.query.return_value.filter.return_value.scalar.return_value = owner
        state.request.json = body or {}
        state.request.get_json.return_value = state.request.json
        handler = importlib.import_module(f'{PKG}.api.v2.{module}').PromptLibAPI()
        handler.module = MagicMock()
        return getattr(handler, method)(project_id=PROJECT, **ids), handler.module
    state.call = call
    return state


AGENT_IDS = {'application_id': AGENT, 'version_id': AGENT_V}
WRITES = {  # endpoint: (module, method, ids of the URL, owner of the version, body, the item that is checked)
    'instruction patch': ('version_instruction_patch', 'post', AGENT_IDS, None, None, (AGENT_TYPES, AGENT)),
    'instruction apply': ('version_instruction_apply', 'post', AGENT_IDS, None, None, (AGENT_TYPES, AGENT)),
    'instruction fork': ('version_instruction_fork', 'post', AGENT_IDS, None, None, (AGENT_TYPES, AGENT)),
    'agent icon': ('upload_icon', 'put', {'application_version_id': AGENT_V}, AGENT, None, (AGENT_TYPES, AGENT)),
    'agent icon upload': ('upload_icon', 'post', {'application_version_id': AGENT_V}, AGENT, None, (AGENT_TYPES, AGENT)),
    'skill icon': ('upload_skill_icon', 'put', {'skill_version_id': SKILL_V}, SKILL, None, (('skill',), SKILL)),
    'skill icon upload': ('upload_skill_icon', 'post', {'skill_version_id': SKILL_V}, SKILL, None, (('skill',), SKILL)),
    'skill default version': ('skill_default_version', 'patch', {'skill_id': SKILL}, None, None, (('skill',), SKILL)),
    'add an agent to an agent': ('application_relation', 'patch', {'application_id': CHILD, 'version_id': CHILD_V},
                                 AGENT, PARENT, (AGENT_TYPES, AGENT)),
    'add a toolkit to an agent': ('tool', 'patch', {'tool_id': TOOLKIT}, AGENT, PARENT, (AGENT_TYPES, AGENT)),
    'add a skill to an agent': ('skill', 'patch', {'skill_id': SKILL}, AGENT, PARENT, (AGENT_TYPES, AGENT)),
}


@pytest.mark.parametrize('level,status', [('read_only', 403), ('no_access', 404)])
@pytest.mark.parametrize('name', WRITES)
def test_a_write_without_write_access_is_refused_and_nothing_is_saved(env, name, level, status):
    module, method, ids, owner, body, item = WRITES[name]
    env.levels[(item[0][0], item[1])] = level
    answer, plugin = env.call(module, method, owner=owner, body=body, **ids)
    assert answer[1] == status and answer[0]['ok'] is False
    assert env.asked[-1] == item
    env.session.commit.assert_not_called()
    plugin.context.rpc_manager.call.social_save_image.assert_not_called()


def test_an_agent_in_a_read_only_folder_can_be_added_to_another_and_a_hidden_one_can_not(env):
    ids = {'application_id': CHILD, 'version_id': CHILD_V}
    env.levels[('agent', CHILD)] = 'read_only'
    assert env.call('application_relation', 'patch', owner=AGENT, body=PARENT, **ids)[0][1] == 201
    env.levels[('agent', CHILD)] = 'no_access'
    assert env.call('application_relation', 'patch', owner=AGENT, body=PARENT, **ids)[0][1] == 404


def test_a_public_skill_is_attached_only_to_agents_the_user_may_change(env):
    utils = importlib.import_module(f'{PKG}.utils.skill_utils')
    attached = []
    utils.attach_skill_to_agent = lambda entity_version_id, **_: attached.append(entity_version_id)
    query = env.session.query.return_value
    query.join.return_value.filter.return_value.all.return_value = [(11, 1), (21, 2), (31, 3)]
    query.filter.return_value.order_by.return_value.first.return_value = (SKILL, SKILL_V)
    query.filter.return_value.distinct.return_value.all.return_value = []
    query.filter.return_value.all.return_value = []
    env.levels.update({('agent', 1): 'read_only', ('agent', 2): 'no_access'})

    results = utils.attach_public_skill_to_agents(PROJECT, 9, 9, [11, 21, 31, 41], session=env.session)

    assert [(r['agent_version_id'], r['ok'], r.get('http_status')) for r in results] == [
        (11, False, 403), (21, False, 404), (31, True, None), (41, False, 404)]
    assert results[1]['error'] == results[3]['error'] and attached == [31]
