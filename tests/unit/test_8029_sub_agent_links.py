"""#8029: an imported or forked agent keeps each sub-agent, at the version it had in the source.

Runs the real import wizard, its toolkit lookup and import models, and the real export helpers, on an in-memory project.
"""
import ast
import contextlib
import copy
import importlib.util
import itertools
import json
import pathlib
import sys
import types
import uuid
from unittest.mock import MagicMock

import pytest
from dateutil import parser

pytestmark = pytest.mark.unit

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = 'importpkg_8029'
TARGET, AUTHOR = 540, 3
BOTH_VERSIONS = {('Parent/base', 'Child/base'), ('Parent/v2', 'Child/v2')}


def _module(name, **attrs):
    mod = types.ModuleType(name)
    mod.__dict__.update(attrs)
    mod.__path__ = []
    sys.modules[name] = mod


def _load(relative):
    dotted = f'{PKG}.{relative[:-3].replace("/", ".")}'
    spec = importlib.util.spec_from_file_location(dotted, PLUGIN_ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    sys.modules[dotted] = module
    spec.loader.exec_module(module)
    return module


def _export_helpers():
    """Lift the pure export functions out of their heavy module."""
    source = (PLUGIN_ROOT / 'utils' / 'export_import.py').read_text()
    wanted = {'generate_repeatable_uuid', '_post_export', '_deduplicate_by_import_uuid', '_merge_versions_by_import_uuid'}
    nodes = [node for node in ast.parse(source).body if getattr(node, 'name', None) in wanted]
    assert len(nodes) == len(wanted)
    namespace = {'json': json, 'uuid': uuid}
    exec(compile(ast.Module(nodes, []), 'export_import', 'exec'), namespace)  # pylint: disable=W0122
    return types.SimpleNamespace(**namespace)


def _real_application_import(create_application):
    """Lift the real agent import, which names the versions, out of its heavy module."""
    tree = ast.parse((PLUGIN_ROOT / 'rpc' / 'application.py').read_text())
    [function] = [node for node in ast.walk(tree) if getattr(node, 'name', None) == 'applications_import_application']
    function.decorator_list = []
    namespace = {
        'Tuple': tuple, 'deepcopy': copy.deepcopy, 'parser': parser, 'ValidationError': ValueError,
        'db': MagicMock(), 'log': MagicMock(), 'selectinload': MagicMock(), 'ApplicationVersion': MagicMock(),
        'ApplicationVersionDetailModel': MagicMock(), 'import_starters_errors': lambda name, versions: [],
        'ApplicationImportModel': types.SimpleNamespace(model_validate=lambda payload: payload),
        'ApplicationDetailModel': types.SimpleNamespace(from_orm=lambda application: application),
        'create_application': create_application,
    }
    exec(compile(ast.Module([function], []), 'application', 'exec'), namespace)  # pylint: disable=W0122
    return namespace['applications_import_application']


class Column:
    """A model attribute whose comparisons are predicates over a stored row."""

    def __init__(self, read):
        self.read = read

    def __getitem__(self, key):
        return Column(lambda row: (self.read(row) or {}).get(key))

    @property
    def astext(self):
        return self

    def cast(self, _type):
        return self

    def __eq__(self, value):
        return lambda row: self.read(row) == value

    __hash__ = None


class Query:
    def __init__(self, rows):
        self.rows = rows

    def filter(self, *predicates):
        return Query([row for row in self.rows if all(matches(row) for matches in predicates)])

    def first(self):
        return next(iter(self.rows), None)


class Project:
    """The target project: agents, link rows, and which agent version uses which link row."""

    def __init__(self):
        self.ids = itertools.count(100)
        self.agents, self.toolkits, self.mappings, self.skill_mappings = {}, [], [], []

    def applications_import_application(self, data, project_id, author_id):
        return _real_application_import(self._create)(None, data, project_id, author_id)

    def _create(self, data, session, project_id):
        versions = [{'id': next(self.ids), 'name': version['name'], 'instructions': version.get('instructions')}
                    for version in data['versions']]
        agent = {'id': next(self.ids), 'name': data['name'], 'label': data['description'], 'versions': versions}
        self.agents[agent['id']] = agent
        return types.SimpleNamespace(
            versions=[types.SimpleNamespace(id=version['id'], llm_settings=None) for version in versions],
            model_dump=lambda mode: copy.deepcopy(agent))

    def applications_import_skill(self, data, project_id, author_id, **kwargs):
        return {'id': next(self.ids), 'name': data['name'],
                'versions': {version['name']: next(self.ids) for version in data['versions']}}, []

    def attach_skill(self, entity_version_id, **kwargs):
        self.skill_mappings.append(entity_version_id)

    def applications_import_toolkit(self, payload, project_id, author_id):
        toolkit = {'id': next(self.ids), **{key: payload.get(key) for key in ('type', 'name', 'settings', 'meta')}}
        self.toolkits.append(toolkit)
        return dict(toolkit)

    def applications_toolkit_link(self, project_id, toolkit_id, payload):
        self.mappings.append((payload['entity_version_id'], toolkit_id))

    def applications_get_application_by_id(self, project_id, application_id):
        return copy.deepcopy(self.agents[application_id])

    @property
    def labels(self):
        return {(agent['id'], version['id']): f"{agent['label']}/{version['name']}"
                for agent in self.agents.values() for version in agent['versions']}

    @property
    def versions_with_skills(self):
        by_version = {version_id: label for (_, version_id), label in self.labels.items()}
        return [by_version[version_id] for version_id in self.skill_mappings]

    @property
    def links(self):
        labels = self.labels
        by_version = {version_id: label for (_, version_id), label in labels.items()}
        settings = {toolkit['id']: toolkit['settings'] for toolkit in self.toolkits}
        return {
            (by_version[version_id],
             labels.get((settings[row]['application_id'], settings[row]['application_version_id']), 'mismatched pair'))
            for version_id, row in self.mappings
        }


@pytest.fixture
def project(isolated_sys_modules):
    for stubbed in [name for name, mod in sys.modules.items()
                    if name.split('.')[0] in ('sqlalchemy', 'pydantic') and getattr(mod, '__file__', None) is None]:
        del sys.modules[stubbed]
    project = Project()
    noop = lambda *a, **k: None  # noqa: E731

    @contextlib.contextmanager
    def session(project_id):
        yield types.SimpleNamespace(query=lambda model: Query(project.toolkits), commit=noop)

    class EliteATool:
        type = Column(lambda row: row['type'])
        name = Column(lambda row: row['name'])
        settings = Column(lambda row: row['settings'])

    class ToolDetails:
        from_orm = staticmethod(lambda row: types.SimpleNamespace(model_dump=lambda mode: copy.deepcopy(row)))

    class RpcMixin:
        rpc = types.SimpleNamespace(call=project)

    _module('pylon')
    _module('pylon.core')
    _module('pylon.core.tools', web=types.SimpleNamespace(rpc=lambda *a, **k: lambda f: f),
            log=types.SimpleNamespace(debug=noop, info=noop, warning=noop, error=noop))
    _module('tools', db=types.SimpleNamespace(get_session=session), rpc_tools=types.SimpleNamespace(RpcMixin=RpcMixin))
    for name in (PKG, *(f'{PKG}.{sub}' for sub in ('rpc', 'models', 'models.pd', 'utils'))):
        _module(name)
    _module(f'{PKG}.models.all', EliteATool=EliteATool)
    _module(f'{PKG}.models.pd.skill', SkillImportResultModel=types.SimpleNamespace)
    _module(f'{PKG}.models.pd.tool', ToolDetails=ToolDetails, local_mcp_claim_holds=noop)
    _module(f'{PKG}.utils.application_tools', wrap_provider_hub_secret_fields=noop)
    _module(f'{PKG}.utils.skill_utils', attach_skill_to_agent=project.attach_skill, SkillError=Exception,
            SkillLimitExceededError=Exception)
    for real in ('models/pd/import_wizard.py', 'utils/toolkit_meta.py', 'utils/export_import_utils.py'):
        _load(real)
    wizard = _load('rpc/import_wizzard.py').RPC()
    project.run = lambda items: wizard.import_wizard(copy.deepcopy(items), TARGET, AUTHOR)
    return project


def agent(label, *versions, name=None, uid=None):
    uid = uid or label
    return {'entity': 'agents', 'import_uuid': uid, 'name': name or label, 'description': label, 'versions': [
        {'name': version, 'import_version_uuid': f'{uid}-{version}', 'tools': tools} for version, tools in versions]}


def exported_link(import_uuid, target, version):
    return {'entity': 'toolkits', 'type': 'application', 'name': target, 'import_uuid': import_uuid,
            'settings': {'import_uuid': target, 'import_version_uuid': f'{target}-{version}'}}


def fork_link(target, version, name=None):
    return {'type': 'application', 'name': name or target, 'toolkit_name': name or target,
            'settings': {'import_uuid': target, 'import_version_uuid': f'{target}-{version}'}}


def named_link(name, version=None):
    return {'type': 'application', 'name': name, 'toolkit_name': name, 'settings': {}, 'application_version': version}


def parent(base_links, v2_links):
    return agent('Parent', ('base', base_links), ('v2', v2_links))


CHILD = agent('Child', ('base', []), ('v2', []))


def json_export():
    return [parent([{'import_uuid': 'l1'}], [{'import_uuid': 'l2'}]), CHILD,
            exported_link('l1', 'Child', 'base'), exported_link('l2', 'Child', 'v2')]


def test_a_json_export_imports_with_every_version_linked(project):
    result, errors = project.run(json_export())

    assert project.links == BOTH_VERSIONS
    assert not any(errors.values())


def test_a_link_with_raw_database_ids_is_still_refused_without_variables(project):
    link = {**exported_link('l1', 'Child', 'base'), 'settings': {'application_id': 336, 'application_version_id': 723}}

    _, errors = project.run([agent('Parent', ('base', [{'import_uuid': 'l1'}])), link])

    assert project.toolkits == []
    assert errors['toolkits']


def test_a_fork_links_each_version_to_its_own_sub_agent_version(project):
    project.run([parent([fork_link('Child', 'base')], [fork_link('Child', 'v2')]), CHILD])

    assert project.links == BOTH_VERSIONS


def test_a_fork_keeps_two_sub_agents_that_share_a_name(project):
    project.run([
        agent('Parent', ('base', [fork_link('First', 'base', 'Twin'), fork_link('Second', 'base', 'Twin')])),
        agent('First', ('base', []), name='Twin'), agent('Second', ('base', []), name='Twin'),
    ])

    assert project.links == {('Parent/base', 'First/base'), ('Parent/base', 'Second/base')}


def test_a_fork_without_the_sub_agent_does_not_link_another_agent_of_that_name(project):
    project.run([agent('Parent', ('base', [fork_link('Gone', 'base', 'Twin')])),
                 agent('Other', ('base', []), name='Twin')])

    assert project.links == set()


def test_a_fork_links_a_sub_agent_whose_only_version_was_renamed_to_base(project):
    project.run([agent('Parent', ('base', [fork_link('Child', 'v2')])), agent('Child', ('v2', []))])

    assert project.links == {('Parent/base', 'Child/base')}


@pytest.mark.parametrize('version, linked', [('v2', 'Child/v2'), (None, 'Child/base'), ('not-there', 'Child/base')])
def test_a_link_by_name_uses_the_named_version_or_base(project, version, linked):
    project.run([agent('Parent', ('base', [named_link('Child', version)])), CHILD])

    assert project.links == {('Parent/base', linked)}


def test_versions_that_use_the_same_sub_agent_version_share_one_link_row(project):
    project.run([agent('Parent', ('base', [named_link('Child', 'base')]), ('v2', [named_link('Child', 'v2')]),
                       ('v3', [named_link('Child', 'v2')])), CHILD])

    assert project.links == {*BOTH_VERSIONS, ('Parent/v3', 'Child/v2')}
    assert len(project.toolkits) == 2


def test_the_result_names_the_sub_agents_a_version_lacks(project):
    result, _ = project.run([parent([named_link('Child', 'base')], [named_link('Gone', 'base')]), CHILD])

    created = next(item for item in result['agents'] if item['name'] == 'Parent')
    assert created['missing_sub_agents'] == [{'version_name': 'v2', 'name': 'Gone'}]


def test_the_result_says_nothing_when_no_sub_agent_is_missing(project):
    result, _ = project.run([parent([fork_link('Child', 'base')], [fork_link('Child', 'v2')]), CHILD])

    assert all('missing_sub_agents' not in item for item in result['agents'])


def test_links_to_different_versions_get_different_export_ids():
    export_id = _export_helpers().generate_repeatable_uuid

    ids = {export_id('T', {'application_id': 336, 'application_version_id': version}, 'Child')
           for version in range(700, 800)}

    assert len(ids) == 100
    assert export_id('T', {'a': 1, 'b': 2}, 'Child') == export_id('T', {'b': 2, 'a': 1}, 'Child')


def test_a_sub_agent_used_at_two_depths_is_exported_once_and_linked_at_both(project):
    exported = _export_helpers()._post_export(0, {'toolkits': [], 'applications': [
        agent('Parent', ('base', [fork_link('Child', 'base'), fork_link('Middle', 'base')])),
        agent('Child', ('base', [])),
        agent('Middle', ('base', [fork_link('Child', 'v2')])),
        agent('Child', ('v2', [])),
    ]}, {})['applications']

    project.run(exported)

    assert [item['name'] for item in exported] == ['Parent', 'Child', 'Middle']
    assert project.links == {
        ('Parent/base', 'Child/base'), ('Parent/base', 'Middle/base'), ('Middle/base', 'Child/v2')}


def two_copies_of_one_agent():
    return [agent('Child', ('base', [])), agent('Child', ('v2', []))]


def test_an_older_fork_payload_listing_a_sub_agent_twice_links_each_version(project):
    result, errors = project.run([parent([fork_link('Child', 'base')], [fork_link('Child', 'v2')]),
                                  *two_copies_of_one_agent()])

    assert project.links == BOTH_VERSIONS
    assert [(item['index'], item['name']) for item in result['agents']] == [(1, 'Child'), (0, 'Parent')]
    assert not any(errors.values())


def test_an_older_json_export_listing_a_sub_agent_twice_links_each_version(project):
    exported = json_export()

    _, errors = project.run([exported[0], *two_copies_of_one_agent(), *exported[2:]])

    assert project.links == BOTH_VERSIONS
    assert not any(errors.values())


def test_a_repeated_agent_without_versions_is_reported_not_raised(project):
    broken = {'entity': 'agents', 'import_uuid': 'Child', 'name': 'Child', 'description': 'Child'}

    result, errors = project.run([CHILD, broken])

    assert [item['name'] for item in result['agents']] == ['Child']
    assert [error['index'] for error in errors['agents']] == [1]


def test_a_missing_sub_agent_is_reported_on_the_version_name_the_import_created(project):
    result, _ = project.run([agent('Parent', ('v2', [named_link('Gone', 'v2')]))])

    assert result['agents'][0]['missing_sub_agents'] == [{'version_name': 'base', 'name': 'Gone'}]


def test_a_toolkit_keeps_its_export_id_when_its_tools_are_reordered():
    export_id = _export_helpers().generate_repeatable_uuid

    assert (export_id('T', {'selected_tools': ['read', 'write'], 'url': 'x'}, 'Repo')
            == export_id('T', {'selected_tools': ['write', 'read'], 'url': 'x'}, 'Repo'))


def _versions_of(project, label):
    return [version['name'] for agent in project.agents.values() if agent['label'] == label
            for version in agent['versions']]


def test_a_sub_agent_used_only_in_named_versions_gets_a_base_with_its_own_links(project):
    project.run([
        parent([fork_link('Child', 'v2')], [fork_link('Child', 'v3')]),
        agent('Child', ('v2', [fork_link('Helper', 'base')]), ('v3', [fork_link('Helper', 'base')])),
        agent('Helper', ('base', [])),
    ])

    assert _versions_of(project, 'Child') == ['base', 'v2']
    assert project.links == {
        ('Parent/base', 'Child/v2'), ('Parent/v2', 'Child/base'),
        ('Child/base', 'Helper/base'), ('Child/v2', 'Helper/base')}


def test_a_link_by_name_follows_the_version_renamed_to_base(project):
    project.run([parent([named_link('Child', 'v2')], [named_link('Child', 'v3')]), agent('Child', ('v2', []), ('v3', []))])

    assert project.links == {('Parent/base', 'Child/v2'), ('Parent/v2', 'Child/base')}


def test_the_newest_named_version_becomes_the_default_base(project):
    child = agent('Child', ('v3', []), ('v2', []))
    for version, day in zip(child['versions'], (20, 10)):
        version.update(created_at=f'2026-12-{day}T10:00:00', instructions=version['name'])

    result, _ = project.run([child])

    assert [(version['name'], version['instructions']) for version in result['agents'][0]['versions']] == [
        ('base', 'v3'), ('v2', 'v2')]


def test_an_agent_with_a_base_version_keeps_its_version_names(project):
    project.run([agent('Child', ('v2', []), ('base', []))])

    assert _versions_of(project, 'Child') == ['v2', 'base']


SKILL = {'entity': 'skills', 'import_uuid': 'skill', 'name': 'forms', 'description': 'Fill forms.',
         'versions': [{'name': 'base', 'instructions': 'Fill.'}]}


def _with_skill(exported, version_name):
    for version in exported['versions']:
        if version['name'] == version_name:
            version['skills'] = [{'import_uuid': 'skill', 'version_name': 'base'}]
    return exported


def test_a_skill_of_the_version_renamed_to_base_is_attached_to_it(project):
    project.run([SKILL, _with_skill(_with_skill(agent('Child', ('v2', []), ('v3', [])), 'v2'), 'v3')])

    assert project.versions_with_skills == ['Child/v2', 'Child/base']


@pytest.mark.parametrize('second_versions', [('base',), ('v5', 'v6')])
def test_a_skill_stays_on_its_own_agent_when_another_has_the_same_name(project, second_versions):
    project.run([SKILL, _with_skill(agent('First', ('v2', []), ('v3', []), name='Twin'), 'v3'),
                 agent('Second', *((version, []) for version in second_versions), name='Twin')])

    assert project.versions_with_skills == ['First/base']
