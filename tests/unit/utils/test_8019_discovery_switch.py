"""#8019 - the per-entity switch of capability discovery: a toolkit, or one version of an agent or pipeline, held
back from automatic discovery.

The registry and the fetch run as written over the harness of the #6748 tests; the switch's own reads and writes
run over in-memory rows; the toolkit and version saves run their real handlers.
"""
import ast
import contextlib
import importlib.util
import pathlib
import sys
import types
from unittest.mock import MagicMock

import pytest
from fixtures.cut_source import load_cut

FETCH_TESTS = pathlib.Path(__file__).with_name('test_6748_capability_fetch.py')
_fetch_spec = importlib.util.spec_from_file_location('capability_fetch_tests_for_8019', FETCH_TESTS)
fetch_tests = importlib.util.module_from_spec(_fetch_spec)
_fetch_spec.loader.exec_module(fetch_tests)
step_one = fetch_tests.step_one

SAVE_TESTS = pathlib.Path(__file__).parents[1] / 'test_7876_toolkit_marker_save.py'
_save_spec = importlib.util.spec_from_file_location('toolkit_save_tests_for_8019', SAVE_TESTS)
save_tests = importlib.util.module_from_spec(_save_spec)
_save_spec.loader.exec_module(save_tests)

MARKDOWN_TESTS = pathlib.Path(__file__).parents[1] / 'test_7183_skill_spec_frontmatter.py'
_markdown_spec = importlib.util.spec_from_file_location('agent_markdown_tests_for_8019', MARKDOWN_TESTS)
markdown_tests = importlib.util.module_from_spec(_markdown_spec)
_markdown_spec.loader.exec_module(markdown_tests)

CHECK_TESTS = pathlib.Path(__file__).parent / 'test_6746_description_check.py'
_check_spec = importlib.util.spec_from_file_location('description_check_tests_for_8019', CHECK_TESTS)
check_tests = importlib.util.module_from_spec(_check_spec)
_check_spec.loader.exec_module(check_tests)

fill, views, entity = check_tests.fill, check_tests.views, check_tests.entity
world, cap, fetch, env = step_one.world, step_one.cap, fetch_tests.fetch, save_tests.env
md, agent_markdown = markdown_tests.md, markdown_tests.agent_markdown
PACKAGE, PLUGIN_ROOT = step_one.PACKAGE, step_one.PLUGIN_ROOT
agent, toolkit_row, registry, refs = step_one.agent, step_one.toolkit_row, step_one.registry, step_one.refs
FakeApplication, FakeVersion = step_one.FakeApplication, step_one.FakeVersion
fetched, github = fetch_tests.fetched, fetch_tests.github
OFF = {'discovery_off': True}


@pytest.fixture
def rules():
    spec = importlib.util.spec_from_file_location('discovery_switch_rules', PLUGIN_ROOT / 'utils/discovery_switch.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestRules:
    @pytest.mark.parametrize('meta', [None, {}, {'discovery_off': None}, {'discovery_off': False}, 'discovery_off'])
    def test_an_entity_without_the_switch_or_with_it_false_is_on(self, rules, meta):
        assert rules.is_discovery_off(meta) is False

    @pytest.mark.parametrize('value', [True, 'true', 'false', 1, 0, '', [], {}])
    def test_any_other_stored_value_holds_the_entity_back(self, rules, value):
        assert rules.is_discovery_off({'discovery_off': value}) is True

    def test_off_is_stored_as_true_and_on_by_removing_the_key_with_the_rest_of_meta_kept(self, rules):
        assert rules.with_discovery_switch({'mcp': True}, True) == {'mcp': True, 'discovery_off': True}
        assert rules.with_discovery_switch({'mcp': True, 'discovery_off': 'yes'}, False) == {'mcp': True}
        assert rules.with_discovery_switch(None, False) == {}

    @pytest.mark.parametrize('sent, stored, kept', [
        ({'discovery_off': False, 'icon': 1}, OFF, {'icon': 1, 'discovery_off': True}),
        ({'icon': 1}, OFF, {'icon': 1, 'discovery_off': True}),
        ({'discovery_off': True, 'icon': 1}, {}, {'icon': 1}),
        (None, OFF, OFF),
    ])
    def test_a_general_save_keeps_the_stored_switch_whatever_the_client_sent(self, rules, sent, stored, kept):
        assert rules.with_stored_discovery_switch(sent, stored) == kept

    @pytest.mark.parametrize('meta, source_off, saved', [
        ({'step_limit': 5}, True, {'step_limit': 5, 'discovery_off': True}),
        ({'step_limit': 5, 'discovery_off': True}, False, {'step_limit': 5}),
        ({'step_limit': 5, 'discovery_off': 'yes'}, None, {'step_limit': 5, 'discovery_off': True}),
        ({'step_limit': 5}, None, {'step_limit': 5}),
        (None, None, None),
    ])
    def test_a_new_version_takes_the_switch_of_the_version_it_was_saved_from(self, rules, meta, source_off, saved):
        assert rules.with_inherited_discovery_switch(meta, source_off) == saved


class TestRegistry:
    def test_a_toolkit_turned_off_is_not_offered_and_the_others_are(self, cap, world):
        world.toolkits = [toolkit_row(1, 'Jira', meta=OFF), toolkit_row(2, 'GitHub')]

        assert refs(registry(cap)) == ['toolkit:2']

    def test_an_agent_whose_default_version_is_turned_off_is_not_offered(self, cap, world):
        world.applications = [agent(1, 10, meta=OFF), agent(2, 20)]

        assert refs(registry(cap)) == ['agent:2']

    def test_only_the_default_version_decides_for_its_agent(self, cap, world):
        held_default = FakeApplication(1, 'one', [FakeVersion(10), FakeVersion(11, name='v2', meta=OFF)],
                                       description='Does 1.', meta={'default_version_id': 11})
        free_default = FakeApplication(2, 'two', [FakeVersion(20, meta=OFF), FakeVersion(21, name='v2')],
                                       description='Does 2.', meta={'default_version_id': 21})
        world.applications = [held_default, free_default]

        assert refs(registry(cap)) == ['agent:2']

    def test_a_switch_stored_as_text_still_holds_the_entity_back(self, cap, world):
        world.toolkits = [toolkit_row(1, 'Jira', meta={'discovery_off': 'false'})]
        world.applications = [agent(1, 10, meta={'discovery_off': 'false'})]

        assert refs(registry(cap)) == []

    def test_an_agent_that_is_on_is_offered_while_a_toolkit_and_a_sub_agent_it_uses_are_off(self, cap, world):
        child = agent(2, 20, meta=OFF)
        parent = agent(1, 10, tools=[step_one.sub_agent(2, 20)],
                       toolkits=[step_one.FakeTool('github', {'repo': 'a/b'}, tool_id=5, meta=OFF)])
        world.applications = [parent, child]

        assert refs(registry(cap)) == ['agent:1']

    def test_an_entity_turned_off_takes_no_place_from_one_that_is_on(self, cap, world):
        world.toolkits = [toolkit_row(index, f'Kit {index}', meta=OFF if index <= 2000 else None)
                          for index in range(1, 2002)]

        assert refs(registry(cap)) == ['toolkit:2001']


class TestFetch:
    def test_a_toolkit_turned_off_is_refused_like_one_that_does_not_exist(self, fetch, world):
        world.toolkits = [github(meta=OFF)]

        assert fetched(fetch, world, 'toolkit:135') == {'ok': False, 'error': 'not_found'}

    def test_an_agent_whose_default_version_is_turned_off_is_refused_like_one_that_does_not_exist(self, fetch, world):
        world.applications = [agent(1, 10, meta=OFF)]

        assert fetched(fetch, world, 'agent:1') == {'ok': False, 'error': 'not_found'}

    def test_an_agent_is_fetched_while_a_version_that_is_not_its_default_is_turned_off(self, fetch, world):
        world.applications = [FakeApplication(1, 'one', [FakeVersion(10), FakeVersion(11, name='v2', meta=OFF)],
                                              description='Does 1.')]
        world.prefetched = {'1:10': {'name': 'n', 'description': '', 'version_details': {}}}

        assert fetched(fetch, world, 'agent:1')['ok'] is True


class Rows(step_one.FakeQuery):
    def filter(self, *predicates):
        return Rows(super().filter(*predicates).rows)

    def with_for_update(self):
        return self


def stored(**fields):
    return types.SimpleNamespace(**fields)


@pytest.fixture
def store(cap):
    step_one._stub(f'{PACKAGE}.models.all', ApplicationVersion=step_one._model(  # pylint: disable=W0212
        'ApplicationVersion', 'id', 'application_id', 'meta', 'status'))
    step_one._stub(f'{PACKAGE}.models.elitea_tools', EliteATool=step_one._model(  # pylint: disable=W0212
        'EliteATool', 'id', 'type', 'meta'))
    return step_one._load('utils/discovery_switch_store.py', f'{PACKAGE}.utils.discovery_switch_store')  # pylint: disable=W0212


def session_over(rows):
    return types.SimpleNamespace(query=lambda *columns: Rows(rows))


class TestSwitchWrites:
    def test_turning_a_toolkit_off_and_on_changes_only_the_switch(self, store):
        toolkit = stored(id=7, type='github', meta={'mcp': True, 'indexes_meta': {'a': 1}})

        assert store.switch_toolkit(session_over([toolkit]), 7, True) is False
        assert toolkit.meta == {'mcp': True, 'indexes_meta': {'a': 1}, 'discovery_off': True}
        assert store.switch_toolkit(session_over([toolkit]), 7, False) is True
        assert toolkit.meta == {'mcp': True, 'indexes_meta': {'a': 1}}

    @pytest.mark.parametrize('rows', [[], [stored(id=7, type='application', meta={})], [stored(id=8, type='github', meta={})]])
    def test_a_toolkit_that_is_missing_or_is_an_agent_link_has_no_switch(self, store, rows):
        with pytest.raises(store.SwitchTargetMissing):
            store.switch_toolkit(session_over(rows), 7, True)

    def test_turning_a_version_off_changes_only_the_switch(self, store):
        version = stored(id=10, application_id=1, status='draft', meta={'step_limit': 25})

        assert store.switch_version(session_over([version]), 1, 10, True) is False
        assert version.meta == {'step_limit': 25, 'discovery_off': True}

    @pytest.mark.parametrize('status', ['published', 'embedded'])
    def test_a_published_version_keeps_the_switch_it_was_published_with(self, store, status):
        version = stored(id=10, application_id=1, status=status, meta=dict(OFF))

        with pytest.raises(store.SwitchFrozen):
            store.switch_version(session_over([version]), 1, 10, False)
        assert version.meta == OFF

    def test_a_version_of_another_agent_is_not_switched(self, store):
        version = stored(id=10, application_id=2, status='draft', meta={})

        with pytest.raises(store.SwitchTargetMissing):
            store.switch_version(session_over([version]), 1, 10, True)
        assert version.meta == {}

    @pytest.mark.parametrize('version_id, expected', [(10, True), ('10', True), (11, False), (12, None), ('x', None), (None, None)])
    def test_the_switch_of_a_source_version_is_read_only_within_its_own_agent(self, store, version_id, expected):
        rows = [stored(id=10, application_id=1, meta=dict(OFF)), stored(id=11, application_id=1, meta={}),
                stored(id=12, application_id=2, meta=dict(OFF))]

        assert store.read_version_switch(session_over(rows), 1, version_id) is expected

    @pytest.mark.parametrize('status, meta, shown', [
        ('draft', {}, {'discovery_off': False, 'frozen': False}),
        ('draft', dict(OFF), {'discovery_off': True, 'frozen': False}),
        ('published', dict(OFF), {'discovery_off': True, 'frozen': True}),
        ('embedded', {}, {'discovery_off': False, 'frozen': True}),
    ])
    def test_an_editor_is_shown_the_switch_of_its_version_and_whether_it_is_frozen(self, store, status, meta, shown):
        rows = [stored(id=10, application_id=1, status=status, meta=meta), stored(id=11, application_id=2, status='draft', meta={})]

        assert store.version_switch_state(session_over(rows), 1, 10) == shown
        with pytest.raises(store.SwitchTargetMissing):
            store.version_switch_state(session_over(rows), 1, 11)

    def test_an_editor_is_shown_the_switch_of_its_toolkit(self, store):
        rows = [stored(id=7, type='github', meta=dict(OFF)), stored(id=8, type='application', meta={})]

        assert store.toolkit_switch_state(session_over(rows), 7) == {'discovery_off': True, 'frozen': False}
        with pytest.raises(store.SwitchTargetMissing):
            store.toolkit_switch_state(session_over(rows), 8)

    def test_a_list_is_shown_the_switch_of_each_version_and_whether_it_is_frozen(self, store, monkeypatch):
        found = [(10, None, 'draft'), (11, True, 'published'), (12, 'yes', 'embedded'), (13, False, 'draft')]
        monkeypatch.setattr(store, 'select', lambda *columns: types.SimpleNamespace(where=lambda *clauses: None))
        session = types.SimpleNamespace(execute=lambda query: types.SimpleNamespace(all=lambda: found))

        assert store.listed_version_switches(session, [10, 11, 12, 13]) == {
            10: {'discovery_off': False, 'frozen': False}, 11: {'discovery_off': True, 'frozen': True},
            12: {'discovery_off': True, 'frozen': True}, 13: {'discovery_off': False, 'frozen': False}}
        assert store.listed_version_switches(None, []) == {}

    @pytest.mark.parametrize('body', [{'off': 'true'}, {'off': 1}, {}, {'off': True, 'forced': True}])
    def test_a_switch_request_takes_a_boolean_and_nothing_else(self, store, body):
        with pytest.raises(Exception):  # noqa: B017
            store.DiscoverySwitch.model_validate(body)


class TestDiscoverabilityRows:
    def test_an_agent_whose_default_version_is_published_is_listed_as_frozen(self, fill, world):
        world.applications = [agent(1, 10, status='published', meta=OFF), agent(2, 20)]

        listed = fill.list_checkable_applications(step_one.FakeSession(world), step_one.CHAT_PROJECT_ID, [])

        assert [(row['entity_id'], row['version_id'], row['discovery_off'], row['frozen']) for row in listed] == [
            (1, 10, True, True), (2, 20, False, False)]

    def test_a_toolkit_is_never_listed_as_frozen(self, fill, world):
        world.toolkits = [toolkit_row(1, 'Jira', meta=OFF), toolkit_row(2, 'GitHub')]

        listed = fill.list_checkable_toolkits(step_one.FakeSession(world), step_one.CHAT_PROJECT_ID, [])

        assert [(row['entity_id'], row['discovery_off'], row['frozen']) for row in listed] == [
            (1, True, False), (2, False, False)]

    def test_the_page_tells_which_rows_are_frozen(self, views, world):
        world.entities = [{**entity(10), 'version_id': 100, 'discovery_off': True, 'frozen': True},
                          {**entity(11), 'version_id': 110, 'discovery_off': False, 'frozen': False}]
        world.checks = {'filled': True, 'rows': {}}

        page = views.build_discoverability_page(step_one.CHAT_PROJECT_ID, 5)

        assert {row['entity_id']: (row['discovery_off'], row['frozen']) for row in page['rows']} == {
            10: (True, True), 11: (False, False)}


def saved_toolkit_meta(env, stored_meta, sent_meta):
    """Run the real toolkit update handler and return the ``meta`` it writes."""
    env.stored_meta = stored_meta
    env.request.json = {'type': 'jira', 'name': 'Mine', 'settings': {}, 'meta': sent_meta}
    env.update_api.put(save_tests.PROJECT_ID, save_tests.TOOL_ID)
    return env.updated[-1]['meta']


class TestToolkitSave:
    def test_a_form_opened_before_the_toolkit_was_turned_off_does_not_turn_it_back_on(self, env):
        assert saved_toolkit_meta(env, {'discovery_off': True}, {'discovery_off': False}).get('discovery_off') is True

    def test_a_save_that_does_not_mention_the_switch_keeps_the_toolkit_off(self, env):
        assert saved_toolkit_meta(env, {'discovery_off': True}, {}).get('discovery_off') is True

    def test_a_save_cannot_turn_a_toolkit_off(self, env):
        assert 'discovery_off' not in saved_toolkit_meta(env, {}, {'discovery_off': True})


def saved_version_meta(rules, stored_meta, sent_meta):
    """Run the real ``applications_update_version`` on a fake version and return the ``meta`` it stores."""
    source = (PLUGIN_ROOT / 'utils/application_utils.py').read_text()
    function = next(node for node in ast.parse(source).body
                    if isinstance(node, ast.FunctionDef) and node.name == 'applications_update_version')
    namespace = load_cut([function], {
        'ApplicationVersion': MagicMock(), 'ApplicationVariable': MagicMock(), 'Tag': MagicMock(),
        'ApplicationVersionDetailModel': MagicMock(), 'VersionNotUpdatableError': Exception,
        'validate_model_selection_surface': lambda *a, **k: None, 'loads': lambda _: {}, 'IntegrityError': ValueError,
        'log': MagicMock(), 'with_stored_discovery_switch': rules.with_stored_discovery_switch,
    }, 'utils/application_utils.py')
    version = types.SimpleNamespace(id=1, name='v1', status='draft', agent_type='openai', llm_settings={},
                                    pipeline_settings={}, meta=stored_meta)
    session = MagicMock()
    session.query.return_value.filter.return_value.first.return_value = version
    body = types.SimpleNamespace(id=1, model_fields={'id': object()}, model_fields_set={'meta'}, name=None,
                                 variables=None, tags=None, project_id=1, model_dump=lambda **kw: {'meta': sent_meta})
    namespace['applications_update_version'](body, session, commit=False)
    return version.meta


class TestVersionSave:
    def test_a_form_opened_before_the_version_was_turned_off_does_not_turn_it_back_on(self, rules):
        assert saved_version_meta(rules, {'discovery_off': True}, {'step_limit': 9, 'discovery_off': False}) == {
            'step_limit': 9, 'discovery_off': True}

    def test_a_save_that_does_not_mention_the_switch_keeps_the_version_off(self, rules):
        assert saved_version_meta(rules, {'discovery_off': True}, {'step_limit': 9}) == {
            'step_limit': 9, 'discovery_off': True}

    def test_a_save_cannot_turn_a_version_off(self, rules):
        assert saved_version_meta(rules, {}, {'step_limit': 9, 'discovery_off': True}) == {'step_limit': 9}


@pytest.fixture
def publish(cap):
    return sys.modules[f'{PACKAGE}.utils.publish_utils']


class TestPublish:
    def test_the_published_copys_default_version_is_held_back_with_its_source(self, publish):
        assert publish._build_base_version_dict({'meta': dict(OFF)}, 5, 1)['meta'] == OFF  # pylint: disable=W0212
        assert publish._build_base_version_dict({'meta': {'step_limit': 5}}, 5, 1)['meta'] == {}  # pylint: disable=W0212

    def test_a_pipeline_carried_by_a_published_agent_keeps_its_switch(self, publish):
        node = publish._pipeline_node_content({'meta': {'discovery_off': True, 'notes': 'private'}})  # pylint: disable=W0212

        assert node['meta'] == OFF

    def test_the_published_version_keeps_its_switch(self, publish):
        published = publish._build_published_version_dict(  # pylint: disable=W0212
            {'meta': {key: value for key, value in {'discovery_off': True, 'notes': 'private'}.items()
                      if key in publish._META_ALLOWLIST}},  # pylint: disable=W0212
            'v1', 5, 1, {'project_id': 2, 'application_id': 3, 'version_id': 4})

        assert published['meta']['discovery_off'] is True
        assert 'notes' not in published['meta']


def published_copy(*versions, source_project=2):
    return types.SimpleNamespace(id=9, shared_owner_id=source_project), [
        stored(id=version_id, application_id=9, name=name, status=status, meta=meta)
        for version_id, name, status, meta in versions]


class TestPublishedCopyWithSeveralVersions:
    @pytest.mark.parametrize('first, second, stub_off', [({}, dict(OFF), True), (dict(OFF), {}, False)])
    def test_the_public_copy_follows_its_newest_published_version(self, publish, first, second, stub_off):
        application, versions = published_copy(
            (1, 'base', 'draft', dict(first)), (2, 'v1', 'published', first), (3, 'v2', 'published', second))

        publish.follow_newest_published_switch(session_over(versions), application)

        assert ('discovery_off' in versions[0].meta) is stub_off
        assert versions[1].meta == first and versions[2].meta == second

    def test_unpublishing_the_newest_version_hands_the_decision_to_the_one_left(self, publish):
        application, versions = published_copy((1, 'base', 'draft', {}), (2, 'v1', 'published', dict(OFF)))

        publish.follow_newest_published_switch(session_over(versions), application)

        assert versions[0].meta == OFF

    def test_an_embedded_sub_agent_version_does_not_decide_for_the_copy(self, publish):
        application, versions = published_copy(
            (1, 'base', 'draft', {}), (2, 'v1', 'published', {}), (3, 'sub', 'embedded', dict(OFF)))

        publish.follow_newest_published_switch(session_over(versions), application)

        assert versions[0].meta == {}

    def test_an_agent_published_in_place_keeps_the_switch_of_its_own_base_version(self, publish):
        application, versions = published_copy(
            (1, 'base', 'draft', dict(OFF)), (2, 'v1', 'published', {}), source_project=None)

        publish.follow_newest_published_switch(session_over(versions), application)

        assert versions[0].meta == OFF

    def test_versions_of_another_agent_are_not_read(self, publish):
        application, versions = published_copy((1, 'base', 'draft', {}), (2, 'v1', 'published', {}))
        foreign = stored(id=7, application_id=8, name='v9', status='published', meta=dict(OFF))

        publish.follow_newest_published_switch(session_over([*versions, foreign]), application)

        assert versions[0].meta == {}


class PublicQuery(Rows):
    def __init__(self, rows, by_id):
        super().__init__(rows)
        self.by_id = by_id

    def filter(self, *predicates):
        return PublicQuery(super().filter(*predicates).rows, self.by_id)

    def get(self, row_id):
        return self.by_id(row_id)

    def count(self):
        return len(self.rows)


class PublicSession:
    """The public project as the unpublish paths use it: one copy and its versions."""

    def __init__(self, publish, application, versions):
        self.publish, self.application, self.versions = publish, application, versions

    def query(self, model):
        if model is self.publish.Application:
            return PublicQuery([self.application], lambda application_id: self.application)
        return PublicQuery(self.versions, lambda version_id: next(
            (version for version in self.versions if version.id == version_id), None))

    def delete(self, row):
        if row in self.versions:
            self.versions.remove(row)

    def flush(self):
        pass

    def commit(self):
        pass


@pytest.fixture
def unpublishing(publish, monkeypatch):
    """Run an unpublish path over a copy with v1 on and v2 off, so its stub starts off."""
    application, versions = published_copy(
        (1, 'base', 'draft', dict(OFF)), (2, 'v1', 'published', {}), (3, 'v2', 'published', dict(OFF)))
    session = PublicSession(publish, application, versions)

    @contextlib.contextmanager
    def session_for(project_id):
        yield session

    monkeypatch.setattr(publish, 'db', types.SimpleNamespace(get_session=session_for))
    for cascade in ('cascade_delete_attached_skills', 'cascade_delete_sub_agents'):
        monkeypatch.setattr(publish, cascade, lambda *args, **kwargs: None)
    monkeypatch.setattr(publish, '_find_embedded_version_ids', lambda *args, **kwargs: [])
    return versions


class TestUnpublish:
    def test_an_author_unpublishing_the_newest_version_releases_the_copy_with_the_version_left(self, publish, unpublishing):
        publish.delete_public_version(1, 3)

        assert [version.name for version in unpublishing] == ['base', 'v1']
        assert unpublishing[0].meta == {}

    def test_an_admin_taking_the_newest_version_down_releases_the_copy_with_the_version_left(self, publish, unpublishing):
        publish.delete_inplace_admin_version(1, 3)

        assert [version.name for version in unpublishing] == ['base', 'v1']
        assert unpublishing[0].meta == {}

    def test_taking_an_older_version_down_leaves_the_copy_with_its_newest_version(self, publish, unpublishing):
        publish.delete_inplace_admin_version(1, 2)

        assert unpublishing[0].meta == OFF


def exported_markdown(agent_markdown, meta):
    version = {'name': 'base', 'agent_type': 'openai', 'instructions': 'Run payroll.', 'meta': meta}
    return agent_markdown._application_to_md({'name': 'Payroll', 'description': 'Runs payroll', 'versions': [version]}, [])  # pylint: disable=W0212


class TestMarkdownExport:
    def test_a_version_turned_off_is_exported_as_turned_off(self, agent_markdown):
        assert 'discovery_off: true' in exported_markdown(agent_markdown, {'step_limit': 9, 'discovery_off': True})

    def test_a_version_that_is_on_is_exported_without_the_switch(self, agent_markdown):
        assert 'discovery_off' not in exported_markdown(agent_markdown, {'step_limit': 9})
