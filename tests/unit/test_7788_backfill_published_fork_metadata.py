"""#7788: backfill_published_fork_metadata fills the nested descriptions of legacy published versions.

The original entity may be gone (its project, its version, or a nested agent or pipeline); each case must skip only
what it cannot read, and the task must never overwrite or blank a value.
"""
import importlib.util
import os
import sys
import types
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_6724_chat_templates import _make_migration_stubs  # noqa: E402  pylint: disable=C0413

LINK = {'source_project_id': 2, 'source_application_id': 10, 'source_version_id': 79}


@pytest.fixture
def admin_mod(monkeypatch):
    for name, module in _make_migration_stubs({}).items():
        monkeypatch.setitem(sys.modules, name, module)
    for pkg in ("elitea_core", "elitea_core.scripts", "elitea_core.utils", "elitea_core.models",
                "elitea_core.methods"):
        if pkg not in sys.modules:
            package = types.ModuleType(pkg)
            package.__path__ = [str(PLUGIN_ROOT)]
            monkeypatch.setitem(sys.modules, pkg, package)
    spec = importlib.util.spec_from_file_location(
        "elitea_core.methods.admin_tasks", os.path.join(PLUGIN_ROOT, "methods", "admin_tasks.py"))
    mod = importlib.util.module_from_spec(spec)
    mod.__package__ = "elitea_core.methods"
    monkeypatch.setitem(sys.modules, spec.name, mod)
    spec.loader.exec_module(mod)
    return mod


def snapshot_node(key, name, agent_type='pipeline', **extra):
    return {'key': key, 'name': name, 'agent_type': agent_type,
            'version': {'agent_type': agent_type, 'meta': {'step_limit': 5}}, 'toolkits': [], 'links': [], **extra}


def source_node(name, agent_type='pipeline', description='', notes='EDITOR-ONLY notes'):
    meta = {'notes': notes} if notes else {}
    return {'key': 'x', 'name': name, 'description': description,
            'version': {'agent_type': agent_type, 'meta': meta}, 'tools': [], 'links': []}


def legacy_meta(*nodes, **extra):
    return {**LINK, 'step_limit': 25, 'fork_pipelines': {'attached': [], 'nodes': list(nodes)}, **extra}


def by_name(meta):
    return {node['name']: node for node in meta['fork_pipelines']['nodes']}


# --- which versions are legacy ------------------------------------------------------------------------------------

def test_snapshot_node_without_a_description_key_marks_a_legacy_version(admin_mod):
    assert admin_mod._is_legacy_published_version(legacy_meta(snapshot_node('n1', 'P1')))


def test_version_published_with_the_fix_is_not_legacy(admin_mod):
    node = snapshot_node('n1', 'P1', description='')  # an empty description is still a published one

    assert not admin_mod._is_legacy_published_version(legacy_meta(node))


def test_version_without_a_pipeline_snapshot_has_nothing_to_fill(admin_mod):
    assert not admin_mod._is_legacy_published_version({**LINK})


# --- what is filled -----------------------------------------------------------------------------------------------

def test_fills_the_description_of_every_nested_node(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1'), snapshot_node('n2', 'A1', 'openai'))
    nodes = [source_node('P1', description='P1 desc'), source_node('A1', 'openai', description='A1 desc')]

    new_meta, filled = admin_mod._plan_published_fork_backfill(meta, nodes)

    assert by_name(new_meta)['P1']['description'] == 'P1 desc'
    assert by_name(new_meta)['A1']['description'] == 'A1 desc'
    assert filled == {'nodes': ['P1', 'A1'], 'unmatched': []}


def test_editor_notes_are_never_copied(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1'))

    new_meta, _ = admin_mod._plan_published_fork_backfill(meta, [source_node('P1', description='d')])

    assert 'notes' not in new_meta
    assert 'notes' not in by_name(new_meta)['P1']['version']['meta']
    assert 'EDITOR-ONLY' not in repr(new_meta)


def test_keeps_the_rest_of_the_published_meta(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1'))

    new_meta, _ = admin_mod._plan_published_fork_backfill(meta, [source_node('P1', description='d')])

    assert new_meta['step_limit'] == 25
    assert new_meta['source_version_id'] == 79
    assert by_name(new_meta)['P1']['version']['meta']['step_limit'] == 5


def test_does_not_change_the_meta_it_was_given(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1'))
    before = deepcopy(meta)

    admin_mod._plan_published_fork_backfill(meta, [source_node('P1', description='d')])

    assert meta == before


# --- never overwrite, never blank ---------------------------------------------------------------------------------

def test_does_not_overwrite_a_description_the_node_already_has(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1', description='published'), snapshot_node('n2', 'P2'))

    new_meta, _ = admin_mod._plan_published_fork_backfill(
        meta, [source_node('P1', description='edited'), source_node('P2', description='d2')])

    assert by_name(new_meta)['P1']['description'] == 'published'
    assert by_name(new_meta)['P2']['description'] == 'd2'


def test_an_original_without_a_description_adds_none(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1'))

    new_meta, filled = admin_mod._plan_published_fork_backfill(meta, [source_node('P1', description='   ')])

    assert 'description' not in by_name(new_meta)['P1']
    assert filled['nodes'] == []


def test_running_again_finds_nothing_to_fill(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1'))
    nodes = [source_node('P1', description='d')]
    first, _ = admin_mod._plan_published_fork_backfill(meta, nodes)

    second, filled = admin_mod._plan_published_fork_backfill(first, nodes)

    assert second == first
    assert filled == {'nodes': [], 'unmatched': []}


# --- the original is partly or wholly gone ------------------------------------------------------------------------

def test_a_deleted_nested_entity_is_skipped_and_the_others_are_filled(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1'), snapshot_node('n2', 'A1', 'openai'))

    new_meta, filled = admin_mod._plan_published_fork_backfill(
        meta, [source_node('P1', description='P1 desc')])  # A1 was deleted

    assert by_name(new_meta)['P1']['description'] == 'P1 desc'
    assert 'description' not in by_name(new_meta)['A1']
    assert filled['nodes'] == ['P1']
    assert filled['unmatched'] == ['A1']


def test_a_nested_entity_that_changed_type_is_not_matched(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'Helper', 'openai'))

    new_meta, filled = admin_mod._plan_published_fork_backfill(
        meta, [source_node('Helper', 'pipeline', description='other')])

    assert 'description' not in by_name(new_meta)['Helper']
    assert filled['unmatched'] == ['Helper']


def test_two_nested_entities_with_one_name_and_type_are_not_guessed(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'Helper', 'openai'))
    twins = [source_node('Helper', 'openai', description='first'), source_node('Helper', 'openai', description='second')]

    new_meta, filled = admin_mod._plan_published_fork_backfill(meta, twins)

    assert 'description' not in by_name(new_meta)['Helper']
    assert filled['unmatched'] == ['Helper']


def test_a_published_snapshot_with_two_same_named_nodes_is_not_guessed(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'Helper', 'openai'), snapshot_node('n2', 'Helper', 'openai'))

    new_meta, filled = admin_mod._plan_published_fork_backfill(
        meta, [source_node('Helper', 'openai', description='d')])

    assert all('description' not in node for node in new_meta['fork_pipelines']['nodes'])
    assert filled['unmatched'] == ['Helper', 'Helper']


def test_original_unreadable_leaves_the_meta_as_published(admin_mod):
    meta = legacy_meta(snapshot_node('n1', 'P1'))

    new_meta, filled = admin_mod._plan_published_fork_backfill(meta, None)

    assert new_meta == meta
    assert filled['nodes'] == []


# --- reading the original -----------------------------------------------------------------------------------------

class _Db:
    """get_session yields a session; a project in `gone` has no schema to read, like a deleted project."""

    def __init__(self, gone=()):
        self.gone = set(gone)

    @contextmanager
    def get_session(self, project_id):
        if project_id in self.gone:
            raise RuntimeError(f'schema p_{project_id} does not exist')
        yield object()


def _original(application_id=10, notes='EDITOR-ONLY root notes'):
    version = types.SimpleNamespace(application_id=application_id)
    version.to_dict = lambda: {'meta': {'notes': notes} if notes else {}, 'tools': []}
    return version


@pytest.fixture
def source_env(admin_mod, monkeypatch):
    publish = types.ModuleType('elitea_core.utils.publish_utils')
    state = types.SimpleNamespace(version=_original(), nodes=[source_node('P1', description='d')])
    publish._load_version_with_tools = lambda session, version_id, cache=None: state.version
    publish._collect_pipeline_graph = lambda project_id, tools: {'attached': [], 'nodes': state.nodes}
    monkeypatch.setitem(sys.modules, 'elitea_core.utils.publish_utils', publish)
    monkeypatch.setattr(admin_mod, 'db', _Db(), raising=False)
    return state


def test_reads_the_pipeline_nodes_of_the_original(admin_mod, source_env):
    why_not, nodes = admin_mod._read_backfill_source(LINK)

    assert why_not is None
    assert [node['name'] for node in nodes] == ['P1']


def test_a_deleted_source_version_is_reported(admin_mod, source_env):
    source_env.version = None

    assert admin_mod._read_backfill_source(LINK) == ('source_version_deleted', None)


def test_a_deleted_source_project_is_reported_and_does_not_raise(admin_mod, source_env, monkeypatch):
    monkeypatch.setattr(admin_mod, 'db', _Db(gone={2}), raising=False)

    assert admin_mod._read_backfill_source(LINK) == ('source_project_unavailable', None)


def test_a_source_version_that_moved_to_another_application_is_not_trusted(admin_mod, source_env):
    source_env.version = _original(application_id=999)

    assert admin_mod._read_backfill_source(LINK) == ('source_mismatch', None)


def test_a_failure_while_walking_the_pipelines_is_reported_and_does_not_raise(admin_mod, source_env, monkeypatch):
    def boom(project_id, tools):
        raise RuntimeError('a nested version was deleted mid-walk')

    sys.modules['elitea_core.utils.publish_utils']._collect_pipeline_graph = boom

    assert admin_mod._read_backfill_source(LINK) == ('source_project_unavailable', None)


# --- one version, end to end --------------------------------------------------------------------------------------

class _Published:
    def __init__(self, meta, created_at=datetime(2026, 11, 1)):
        self.meta, self.created_at, self.committed = meta, created_at, False


class _PublishedDb:
    def __init__(self, version):
        self.version = version

    @contextmanager
    def get_session(self, project_id):
        version = self.version
        session = types.SimpleNamespace(
            query=lambda model: types.SimpleNamespace(get=lambda version_id: version),
            commit=lambda: setattr(version, 'committed', True),
        )
        yield session


@pytest.fixture
def one_version(admin_mod, source_env, monkeypatch):
    models = types.ModuleType('elitea_core.models.all')
    models.ApplicationVersion = type('ApplicationVersion', (), {})
    monkeypatch.setitem(sys.modules, 'elitea_core.models.all', models)
    published = _Published(legacy_meta(snapshot_node('n1', 'P1')))
    source_env.published = published

    class Router:
        """Reads of the public project go to the published version; reads of the source project to the original."""
        @contextmanager
        def get_session(self, project_id):
            if project_id == 1:
                with _PublishedDb(published).get_session(project_id) as session:
                    yield session
            else:
                yield object()

    monkeypatch.setattr(admin_mod, 'db', Router(), raising=False)
    return source_env


def test_a_dry_run_reports_the_fill_and_writes_nothing(admin_mod, one_version):
    before = deepcopy(one_version.published.meta)

    row = admin_mod._backfill_published_version(1, 5, dry_run=True)

    assert row['outcome'] == 'filled'
    assert row['filled']['nodes'] == ['P1']
    assert one_version.published.meta == before
    assert one_version.published.committed is False


def test_a_real_run_writes_the_filled_meta_and_commits(admin_mod, one_version):
    row = admin_mod._backfill_published_version(1, 5, dry_run=False)

    assert row['outcome'] == 'filled'
    assert by_name(one_version.published.meta)['P1']['description'] == 'd'
    assert one_version.published.committed is True


def test_a_deleted_original_leaves_the_published_version_untouched(admin_mod, one_version):
    one_version.version = None
    before = deepcopy(one_version.published.meta)

    row = admin_mod._backfill_published_version(1, 5, dry_run=False)

    assert row['outcome'] == 'source_version_deleted'
    assert one_version.published.meta == before
    assert one_version.published.committed is False


def test_a_version_without_a_source_link_is_skipped(admin_mod, one_version):
    one_version.published.meta = {'fork_pipelines': {'nodes': [snapshot_node('n1', 'P1')]}}

    assert admin_mod._backfill_published_version(1, 5, False)['outcome'] == 'no_source_link'


def test_a_version_published_with_the_fix_is_left_alone(admin_mod, one_version):
    one_version.published.meta = legacy_meta(snapshot_node('n1', 'P1', description=''))

    row = admin_mod._backfill_published_version(1, 5, dry_run=False)

    assert row['outcome'] == 'not_legacy'
    assert one_version.published.committed is False


def test_nothing_missing_in_the_original_is_nothing_to_fill(admin_mod, one_version):
    one_version.nodes = [source_node('P1', description='')]
    one_version.published.meta = legacy_meta(snapshot_node('n1', 'P1'))

    row = admin_mod._backfill_published_version(1, 5, dry_run=False)

    assert row['outcome'] == 'nothing_to_fill'
    assert one_version.published.committed is False


# --- editor notes are author-only: a real run never writes them --------------------------------------------------

def test_a_real_run_writes_no_editor_notes(admin_mod, one_version):
    row = admin_mod._backfill_published_version(1, 5, dry_run=False)

    assert row['outcome'] == 'filled'
    assert 'EDITOR-ONLY' not in repr(one_version.published.meta)
    assert 'notes' not in one_version.published.meta


# --- paging -------------------------------------------------------------------------------------------------------

class _IdQuery:
    def __init__(self, ids):
        self.ids = ids

    def filter(self, *conditions):
        return self

    def order_by(self, *a):
        return self

    def limit(self, n):
        self.ids = self.ids[:n]
        return self

    def all(self):
        return [(i,) for i in self.ids]


@pytest.fixture
def paged(admin_mod, monkeypatch):
    models = types.ModuleType('elitea_core.models.all')
    class Column:
        def __gt__(self, other):
            return object()

        def in_(self, values):
            return object()

    models.ApplicationVersion = type('ApplicationVersion', (), {'id': Column(), 'status': Column()})
    enums = types.ModuleType('elitea_core.models.enums.all')
    enums.PublishStatus = types.SimpleNamespace(published='published', embedded='embedded')
    monkeypatch.setitem(sys.modules, 'elitea_core.models.all', models)
    monkeypatch.setitem(sys.modules, 'elitea_core.models.enums.all', enums)
    state = types.SimpleNamespace(ids=[3, 24, 40, 53, 55, 57, 61], after=None, done=[])

    class Db:
        @contextmanager
        def get_session(self, project_id):
            def query(*columns):
                q = _IdQuery([i for i in state.ids if i > state.after])
                return q
            yield types.SimpleNamespace(query=query)

    monkeypatch.setattr(admin_mod, 'db', Db(), raising=False)
    monkeypatch.setattr(admin_mod, '_backfill_published_version',
                        lambda pid, vid, dry: state.done.append(vid) or
                        {'version_id': vid, 'outcome': 'filled'})
    return state


def _run(admin_mod, state, limit, after_id):
    state.after = after_id
    return admin_mod._run_published_fork_backfill(1, True, limit, after_id)


def test_without_a_limit_one_run_does_every_version(admin_mod, paged):
    result = _run(admin_mod, paged, None, 0)

    assert paged.done == [3, 24, 40, 53, 55, 57, 61]
    assert result['next_after_id'] is None


def test_a_limited_run_stops_and_says_where_to_continue(admin_mod, paged):
    result = _run(admin_mod, paged, 3, 0)

    assert paged.done == [3, 24, 40]
    assert result['scanned'] == 3
    assert result['next_after_id'] == 40


def test_paging_covers_every_version_once_and_ends(admin_mod, paged):
    after, seen = 0, []
    for _ in range(10):
        paged.done = []
        result = _run(admin_mod, paged, 3, after)
        seen += paged.done
        if result['next_after_id'] is None:
            break
        after = result['next_after_id']

    assert seen == [3, 24, 40, 53, 55, 57, 61]


def test_a_limit_that_fits_exactly_ends_the_run(admin_mod, paged):
    result = _run(admin_mod, paged, 7, 0)

    assert result['scanned'] == 7
    assert result['next_after_id'] is None


# --- the task's parameters ----------------------------------------------------------------------------------------

@pytest.fixture
def task(admin_mod, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        'elitea_core.utils.admin_task_params', os.path.join(PLUGIN_ROOT, 'utils', 'admin_task_params.py'))
    params = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(params)
    monkeypatch.setitem(sys.modules, 'elitea_core.utils.admin_task_params', params)
    calls = []
    monkeypatch.setattr(admin_mod, 'get_public_project_id', lambda: 1)
    monkeypatch.setattr(admin_mod, '_run_published_fork_backfill',
                        lambda *args: calls.append(args) or {'rows': [], 'next_after_id': None})
    return calls, admin_mod


def _call(admin_mod, param):
    owner = next(v for v in vars(admin_mod).values()
                 if isinstance(v, type) and hasattr(v, 'backfill_published_fork_metadata'))
    return owner.backfill_published_fork_metadata(types.SimpleNamespace(), param=param)


def test_default_is_a_dry_run_without_paging(task):
    calls, admin_mod = task

    _call(admin_mod, '')

    assert calls == [(1, True, None, 0)]


def test_limit_and_after_id_are_read(task):
    calls, admin_mod = task

    _call(admin_mod, 'dry_run=false;limit=200;after_id=57')

    assert calls == [(1, False, 200, 57)]


@pytest.mark.parametrize('param', ['limit=0', 'limit=abc', 'after_id=-1', 'after_id=x'])
def test_a_bad_parameter_is_refused_and_nothing_runs(task, param):
    calls, admin_mod = task

    result = _call(admin_mod, param)

    assert 'error' in result
    assert calls == []
