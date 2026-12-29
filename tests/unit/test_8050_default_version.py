"""#8050: setting the default version of an agent or pipeline, with the real handler and folder check on SQLite."""
import contextlib
import importlib.util
import pathlib
import sys
import types

import pytest

from fixtures.schedule_sqlite import REAL_SQLALCHEMY, orm, sa

ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'plugins.elitea_core'
PROJECT, AGENT, OTHER_AGENT = 3, 1, 2
BASE, SECOND, FOREIGN = 11, 12, 21


@pytest.fixture()
def default_version(monkeypatch):
    for name, module in REAL_SQLALCHEMY.items():
        monkeypatch.setitem(sys.modules, name, module)
    from sqlalchemy.ext.mutable import MutableDict

    def stub(name, **attrs):
        module = types.ModuleType(name)
        module.__path__ = []
        module.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, module)

    def real(name):
        spec = importlib.util.spec_from_file_location(f'{PKG}.{name}', ROOT / (name.replace('.', '/') + '.py'))
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, spec.name, module)
        spec.loader.exec_module(module)
        return module

    Base = orm.declarative_base()

    class Application(Base):
        __tablename__ = 'applications'
        id = sa.Column(sa.Integer, primary_key=True)
        meta = sa.Column(MutableDict.as_mutable(sa.JSON))
        versions = orm.relationship('ApplicationVersion', back_populates='application')

    class ApplicationVersion(Base):
        __tablename__ = 'application_versions'
        id = sa.Column(sa.Integer, primary_key=True)
        application_id = sa.Column(sa.ForeignKey('applications.id'))
        application = orm.relationship('Application', back_populates='versions')

    engine = sa.create_engine('sqlite://', poolclass=sa.pool.StaticPool)
    Base.metadata.create_all(engine)
    with orm.Session(engine) as session:
        session.add_all([
            Application(id=AGENT, meta={'icon': 'kept'}), Application(id=OTHER_AGENT),
            ApplicationVersion(id=BASE, application_id=AGENT), ApplicationVersion(id=SECOND, application_id=AGENT),
            ApplicationVersion(id=FOREIGN, application_id=OTHER_AGENT)])
        session.commit()

    @contextlib.contextmanager
    def project_session(project_id):
        assert project_id == PROJECT
        with orm.Session(engine) as session:
            yield session

    def through(*_args, **_kwargs):
        return lambda handler: handler

    access = {'level': 'full'}
    rpc = types.SimpleNamespace(timeout=lambda _: types.SimpleNamespace(
        social_resolve_entity_access=lambda **_: access['level']))
    for name in ('plugins', PKG, f'{PKG}.api', f'{PKG}.api.v2', f'{PKG}.models', f'{PKG}.models.pd', f'{PKG}.utils',
                 'pylon', 'pylon.core'):
        stub(name)
    stub('flask', request=None)
    stub('pylon.core.tools', log=types.SimpleNamespace(debug=lambda *_: None))
    stub('tools', register_openapi=through, config=types.SimpleNamespace(ADMINISTRATION_MODE='a', DEFAULT_MODE='d'),
         db=types.SimpleNamespace(with_project_schema_session=project_session),
         auth=types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=through)),
         rpc_tools=types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(rpc=rpc)),
         api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, with_modes=lambda params: params,
                                         endpoint_metrics=lambda handler: handler))
    stub(f'{PKG}.models.all', Application=Application, ApplicationVersion=ApplicationVersion)
    stub(f'{PKG}.models.pd.application', ApplicationDetailModel=types.SimpleNamespace(
        from_orm=lambda app: types.SimpleNamespace(model_dump=lambda mode: {'id': app.id, 'meta': dict(app.meta)})))
    stub(f'{PKG}.utils.constants', PROMPT_LIB_MODE='prompt_lib')
    real('utils.folder_access')
    module = real('api.v2.default_version')

    def patch(version_id, application_id=AGENT):
        monkeypatch.setattr(module, 'request', types.SimpleNamespace(json={'version_id': version_id}))
        return module.PromptLibAPI().patch(project_id=PROJECT, application_id=application_id)

    def stored():
        with orm.Session(engine) as session:
            return ({a.id: a.meta for a in session.query(Application)},
                    [(v.id, v.application_id) for v in session.query(ApplicationVersion).order_by(ApplicationVersion.id)])

    return types.SimpleNamespace(patch=patch, stored=stored, access=access)


def test_the_default_changes_and_selecting_it_again_changes_nothing(default_version):
    _, versions = default_version.stored()
    for _ in range(2):
        payload, status = default_version.patch(SECOND)
        assert status == 200 and payload['meta'] == {'icon': 'kept', 'default_version_id': SECOND}
        assert default_version.stored() == ({AGENT: payload['meta'], OTHER_AGENT: None}, versions)


def test_an_agent_without_settings_gets_its_default(default_version):
    assert default_version.patch(FOREIGN, OTHER_AGENT)[1] == 200
    assert default_version.stored()[0][OTHER_AGENT] == {'default_version_id': FOREIGN}


@pytest.mark.parametrize('version_id,application_id,status', [
    (999, AGENT, 404), (FOREIGN, AGENT, 404), (SECOND, 999, 404), ('abc', AGENT, 400), (None, AGENT, 400),
], ids=['missing version', 'version of another agent', 'missing agent', 'not a number', 'no version'])
def test_an_invalid_target_is_refused_and_the_default_stays(default_version, version_id, application_id, status):
    default_version.patch(SECOND)
    before = default_version.stored()
    assert default_version.patch(version_id, application_id)[1] == status
    assert default_version.stored() == before


@pytest.mark.parametrize('level,status', [('read_only', 403), ('no_access', 404)])
def test_without_write_access_to_the_folder_nothing_changes(default_version, level, status):
    before = default_version.stored()
    default_version.access['level'] = level
    assert default_version.patch(SECOND)[1] == status
    assert default_version.stored() == before
