"""#8045, #8046, #8051: tag edits, a skill's default version and MCP deletes, with the real handlers, guards and models
on SQLite. The delete itself is a stand-in, because the real ones use PostgreSQL-only statements."""
import contextlib
import datetime
import importlib.abc
import importlib.util
import sys
import types
import uuid

import pytest

from fixtures.schedule_sqlite import LenientModule, REAL_SQLALCHEMY, orm, sa

PKG = 'plugins.elitea_core'
PROJECT, AGENT, OTHER_AGENT, SKILL, OTHER_SKILL, TOOLKIT, OTHER_TOOLKIT = 3, 1, 2, 5, 6, 8, 9
AGENT_V, OTHER_AGENT_V, SKILL_V, SKILL_V2, OTHER_SKILL_V = 11, 21, 51, 52, 61
NOW = datetime.datetime(2026, 12, 29)
# only these run for real; every other module of the plugin is a stand-in
REAL = {'models', 'models.enums', 'models.enums.all', 'models.mixins', 'models.all', 'models.skill',
        'models.elitea_tools', 'models.agent_identity', 'models.entity_schedule', 'utils.tag_edit',
        'utils.mcp_delete_guard', 'utils.toolkit_delete_guard', 'api.v2.version_tags', 'api.v2.skill_version_tags',
        'api.v2.skill_default_version', 'api.v2.skill', 'api.v2.tool'}


class Finder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, root):
        self.root = root

    def find_spec(self, name, path, target=None):
        if name != 'plugins' and not name.startswith('plugins.'):
            return None
        rel = name[len(PKG) + 1:]
        place = self.root / rel.replace('.', '/')
        if rel in REAL:
            if place.is_dir():
                return importlib.util.spec_from_file_location(
                    name, place / '__init__.py', submodule_search_locations=[str(place)])
            return importlib.util.spec_from_file_location(name, place.with_suffix('.py'))
        return importlib.util.spec_from_loader(name, self, is_package=True)

    def create_module(self, spec):
        return LenientModule(spec.name)

    def exec_module(self, module):
        module.__path__ = []


@pytest.fixture()
def env(monkeypatch, plugin_root, isolated_sys_modules):
    for name in [n for n in sys.modules if n == 'plugins' or n.startswith('plugins.')]:
        monkeypatch.delitem(sys.modules, name)
    for name, module in REAL_SQLALCHEMY.items():
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.setattr(sys, 'meta_path', [Finder(plugin_root), *sys.meta_path])

    def through(*_args, **_kwargs):
        return lambda handler: handler

    base = orm.declarative_base()
    log = []
    session = types.SimpleNamespace(engine=None)

    @contextlib.contextmanager
    def project_session(project_id):
        assert project_id == PROJECT
        with orm.Session(session.engine) as opened:
            yield opened

    def stub(name, **attrs):
        module = LenientModule(name)
        module.__path__ = []
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)

    stub('pylon'); stub('pylon.core')
    stub('pylon.core.tools', log=types.SimpleNamespace(**dict.fromkeys(
        ('debug', 'info', 'warning', 'error', 'exception'), lambda *_, **__: None)))
    request = types.SimpleNamespace(json=None, args={}, environ={}, get_json=lambda **_: request.json)
    stub('flask', request=request)
    stub('tools', register_openapi=through,
         config=types.SimpleNamespace(ADMINISTRATION_MODE='a', DEFAULT_MODE='d', POSTGRES_TENANT_SCHEMA='tenant',
                                      POSTGRES_SCHEMA='tenant'),
         db=types.SimpleNamespace(Base=base, with_project_schema_session=project_session, get_session=project_session),
         db_tools=types.SimpleNamespace(AbstractBaseMixin=type('Mixin', (), {})),
         auth=types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=through)),
         api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, with_modes=lambda params: params,
                                         endpoint_metrics=lambda handler: handler))

    def of(name):
        return importlib.import_module(f'{PKG}.{name}')

    of('utils.folder_access').require_folder_access = through
    of('utils.constants').PROMPT_LIB_MODE = 'prompt_lib'
    of('utils.mcp_versioning').INTERNAL_MCP_ENVIRON_KEY = 'mcp'
    of('utils.category_utils').get_active_categories = lambda: ['Finance']
    of('utils.skill_category_utils').get_active_skill_categories = lambda: ['Finance']
    skill_utils, app_tools = of('utils.skill_utils'), of('utils.application_tools')
    skill_utils.SkillError = app_tools.ToolkitChangeRelationError = app_tools.ValidatorNotSupportedError = \
        app_tools.ConfigurationExpandError = type('Refused', (Exception,), {})

    m = types.SimpleNamespace(**{k: v for name in ('all', 'skill', 'elitea_tools', 'agent_identity', 'entity_schedule')
                                 for k, v in vars(of(f'models.{name}')).items() if not k.startswith('_')})
    m.Conversation = type('Conversation', (base,), {  # models/all.py names it; its own module is a stand-in
        '__tablename__': m.CONVERSATION_TABLE_NAME, '__table_args__': {'schema': 'tenant'},
        'id': sa.Column(sa.Integer, primary_key=True),
        'share_tokens': orm.relationship('ConversationShareToken', back_populates='conversation')})

    engine = sa.create_engine('sqlite://', poolclass=sa.pool.StaticPool)
    session.engine = engine.execution_options(schema_translate_map={'tenant': None})
    tables = [x.__table__ for x in (
        m.Tag, m.Application, m.ApplicationVersion, m.EliteATool, m.EntityToolMapping, m.Skill, m.SkillVersion,
        m.EntitySkillMapping, m.AutonomousMandate, m.EntitySchedule)] + [m.ApplicationVersionTagAssociation, m.SkillVersionTagAssociation]
    for table in tables:
        # the checks and the ::jsonb defaults are PostgreSQL only
        table.constraints = {c for c in table.constraints if not isinstance(c, sa.CheckConstraint)}
        for column in table.columns:
            if '::' in str(getattr(column.server_default, 'arg', '')):
                column.server_default = None
        table.create(session.engine)

    def agent(i, version_id):
        return [m.Application(id=i, name=f'agent {i}', owner_id=PROJECT),
                m.ApplicationVersion(id=version_id, application_id=i, name='base', author_id=1, instructions='keep')]

    def add(*rows):
        with orm.Session(session.engine) as opened:
            opened.add_all(rows)
            opened.commit()

    add(*agent(AGENT, AGENT_V), *agent(OTHER_AGENT, OTHER_AGENT_V),
        *[m.Skill(id=i, name=f'skill {i}', description='d', owner_id=PROJECT, author_id=1, meta={'icon': 'kept'})
          for i in (SKILL, OTHER_SKILL)],
        *[m.SkillVersion(id=i, skill_id=s, name=n, instructions='keep', author_id=1) for i, s, n in (
            (SKILL_V, SKILL, 'base'), (SKILL_V2, SKILL, 'v2'), (OTHER_SKILL_V, OTHER_SKILL, 'base'))],
        *[m.EliteATool(id=i, type='artifact', name=f'toolkit {i}', author_id=1) for i in (TOOLKIT, OTHER_TOOLKIT)],
        m.Tag(id=1, name='red'), m.Tag(id=2, name='blue'))

    def remove(opened, row):
        opened.delete(row)
        opened.commit()
        return {'id': row.id}

    def delete_skill(project_id, skill_id):
        with project_session(project_id) as opened:
            opened.query(m.SkillVersion).filter(m.SkillVersion.skill_id == skill_id).delete()
            opened.query(m.Skill).filter(m.Skill.id == skill_id).delete()
            opened.commit()

    app_tools.delete_toolkit = lambda opened, project_id, tool: remove(opened, tool)
    skill_utils.delete_skill = delete_skill
    def details(project_id, skill_id):
        with project_session(project_id) as opened:
            return {'data': {'id': skill_id, 'meta': dict(opened.get(m.Skill, skill_id).meta)}}
    skill_utils.get_skill_details = details

    def call(module, method, *ids, body=None, mcp=True):
        request.json, request.environ = body, ({'mcp': True} if mcp else {})
        if module == 'skill':
            of('api.v2.skill').resolve_version_id = lambda version_id: (version_id, None)
        handler = of(f'api.v2.{module}').PromptLibAPI()
        handler.module = types.SimpleNamespace(context=types.SimpleNamespace(event_manager=types.SimpleNamespace(
            fire_event=lambda *event: log.append(event))))
        return getattr(handler, method)(PROJECT, *ids)

    def rows(model):
        with orm.Session(session.engine) as opened:
            return {row.id: {c.key: getattr(row, c.key) for c in sa.inspect(model).column_attrs if c.key != 'run_settings'}
                    for row in opened.query(model)}

    def tags(model, version_id):
        with orm.Session(session.engine) as opened:
            return sorted(t.name for t in opened.get(model, version_id).tags)

    return types.SimpleNamespace(m=m, add=add, call=call, rows=rows, tags=tags, events=log)


TAGS = [('version_tags', 'ApplicationVersion', AGENT, AGENT_V, OTHER_AGENT_V),
        ('skill_version_tags', 'SkillVersion', SKILL, SKILL_V, OTHER_SKILL_V)]


@pytest.mark.parametrize('module,model,owner,version_id,foreign', TAGS, ids=['agent', 'skill'])
def test_tags_are_added_and_removed_and_nothing_else_changes(env, module, model, owner, version_id, foreign):
    model = getattr(env.m, model)
    before, known = env.rows(model), env.rows(env.m.Tag)

    def edit(**body):
        payload, status = env.call(module, 'patch', owner, version_id, body=body)
        return status, env.tags(model, version_id)

    assert edit(add=['red', 'blue']) == (200, ['blue', 'red'])
    assert edit(add=['red']) == (200, ['blue', 'red'])
    assert edit(remove=['red', 'absent']) == (200, ['blue'])
    assert edit(add=['green']) == edit(add=['Finance']) == edit() == (400, ['blue'])
    assert env.rows(model) == before and env.rows(env.m.Tag) == known and env.tags(model, foreign) == []


@pytest.mark.parametrize('module,model,owner,version_id,foreign', TAGS, ids=['agent', 'skill'])
def test_tags_of_a_foreign_or_published_version_stay(env, module, model, owner, version_id, foreign):
    model = getattr(env.m, model)
    assert env.call(module, 'patch', owner, foreign, body={'add': ['red']})[1] == 404
    with_status = {'application_id': owner} if model is env.m.ApplicationVersion else {'skill_id': owner}
    env.add(model(id=99, name='live', author_id=1, instructions='x', status='published', **with_status))
    assert env.call(module, 'patch', owner, 99, body={'add': ['red']})[1] == 400
    assert env.tags(model, foreign) == env.tags(model, 99) == []


def test_the_default_version_of_a_skill_changes_and_a_foreign_one_is_refused(env):
    versions = env.rows(env.m.SkillVersion)
    for _ in range(2):
        payload, status = env.call('skill_default_version', 'patch', SKILL, body={'version_id': SKILL_V2})
        assert status == 200 and payload['meta'] == {'icon': 'kept', 'default_version_id': SKILL_V2}
    for bad, code in ((OTHER_SKILL_V, 404), (999, 404), ('abc', 400), (None, 400)):
        assert env.call('skill_default_version', 'patch', SKILL, body={'version_id': bad})[1] == code
    skills = env.rows(env.m.Skill)
    assert skills[SKILL]['meta']['default_version_id'] == SKILL_V2 and skills[OTHER_SKILL]['meta'] == {'icon': 'kept'}
    assert env.rows(env.m.SkillVersion) == versions


def test_a_free_skill_is_deleted_and_an_attached_one_only_over_http(env):
    link = env.m.EntitySkillMapping(entity_version_id=AGENT_V, entity_type='agent', skill_id=SKILL,
                                    skill_version_id=SKILL_V)
    env.add(link)
    payload, status = env.call('skill', 'delete', SKILL)
    assert status == 409 and 'attached to 1' in payload['error']
    assert set(env.rows(env.m.Skill)) == {SKILL, OTHER_SKILL} and len(env.rows(env.m.EntitySkillMapping)) == 1
    assert env.call('skill', 'delete', OTHER_SKILL) == ('', 204)
    assert set(env.rows(env.m.Skill)) == {SKILL}
    assert env.call('skill', 'delete', SKILL, mcp=False) == ('', 204)


def test_an_unused_toolkit_is_deleted_and_the_others_stay(env):
    assert env.call('tool', 'delete', TOOLKIT) == ('', 204)
    assert set(env.rows(env.m.EliteATool)) == {OTHER_TOOLKIT} and len(env.events) == 1
    payload, status = env.call('tool', 'delete', TOOLKIT)
    assert status == 400 and payload['error'] == 'Tool is not found' and len(env.events) == 1


def _mandate(m, state, revision=1, **target):
    return m.AutonomousMandate(
        id=uuid.uuid4(), project_id=PROJECT, owner_user_id=1, owner_user_ref={}, allowed_operations=[],
        allowed_targets=[], max_runtime_s=1, valid_until=NOW, state=state, created_by=1, revision=revision, **target)


def _schedule(m, **target):
    return m.EntitySchedule(entity_type='x', name='s', created_by=1, principal={}, **target)


REFERENCES = {
    'linked': lambda m, i: m.EntityToolMapping(tool_id=i, entity_id=AGENT, entity_version_id=AGENT_V, entity_type='agent'),
    'attachment toolkit': lambda m, i: m.ApplicationVersion(id=98, application_id=AGENT, name='v', author_id=1,
                                                            # text: SQLite's ->> keeps a number, PostgreSQL's does not
                                                            meta={'attachment_toolkit_id': str(i)}),
    'index schedule': lambda m, i: _schedule(m, toolkit_id=i),
    'mandate': lambda m, i: _mandate(m, 'active', toolkit_id=i),
}


@pytest.mark.parametrize('reason', REFERENCES)
def test_a_toolkit_in_use_is_refused_over_mcp_and_its_references_stay(env, reason):
    env.add(REFERENCES[reason](env.m, TOOLKIT))
    models = (env.m.EliteATool, env.m.EntityToolMapping, env.m.ApplicationVersion, env.m.EntitySchedule)
    before = [env.rows(model) for model in models]
    payload, status = env.call('tool', 'delete', TOOLKIT)
    assert status == 409 and reason in payload['error']
    assert [env.rows(model) for model in models] == before and env.events == []
    assert env.call('tool', 'delete', OTHER_TOOLKIT) == ('', 204)


def test_a_shared_toolkit_and_one_that_cannot_be_checked_are_refused(env, monkeypatch):
    env.add(env.m.EliteATool(id=7, type='artifact', name='shared', author_id=1, meta={'shared': True}))
    payload, status = env.call('tool', 'delete', 7)
    assert status == 409 and 'shared' in payload['error']
    guard = importlib.import_module(f'{PKG}.utils.toolkit_delete_guard')
    monkeypatch.setattr(guard, 'delete_refusal', lambda *_: 1 / 0)
    payload, status = env.call('tool', 'delete', TOOLKIT)
    assert status == 409 and 'Could not verify' in payload['error']
    assert set(env.rows(env.m.EliteATool)) == {7, TOOLKIT, OTHER_TOOLKIT}


def test_the_references_of_an_agent_and_of_a_version_are_counted(env):
    guard = importlib.import_module(f'{PKG}.utils.mcp_delete_guard')
    assert guard.application_delete_refusal(PROJECT, AGENT) is guard.version_delete_refusal(PROJECT, AGENT_V) is None
    env.add(env.m.EliteATool(id=30, type='application', name='a', author_id=1, settings={'application_id': AGENT}),
            env.m.EntityToolMapping(tool_id=30, entity_id=OTHER_AGENT, entity_version_id=OTHER_AGENT_V,
                                    entity_type='agent'),
            _schedule(env.m, application_id=OTHER_AGENT, version_id=OTHER_AGENT_V, enabled=False),
            _mandate(env.m, 'revoked', application_id=OTHER_AGENT, agent_version=OTHER_AGENT_V),
            _schedule(env.m, application_id=AGENT, version_id=AGENT_V, enabled=True))
    assert 'toolkit by 1' in guard.application_delete_refusal(PROJECT, AGENT)
    assert '1 enabled schedule' in guard.version_delete_refusal(PROJECT, AGENT_V)
    # a schedule that is off and a revoked mandate do not block
    assert guard.application_delete_refusal(PROJECT, OTHER_AGENT) is None
    assert guard.version_delete_refusal(PROJECT, OTHER_AGENT_V) is None
    env.add(_mandate(env.m, 'active', revision=2, application_id=OTHER_AGENT, agent_version=OTHER_AGENT_V))
    assert '1 live' in guard.application_delete_refusal(PROJECT, OTHER_AGENT)
    assert '1 live' in guard.version_delete_refusal(PROJECT, OTHER_AGENT_V)
