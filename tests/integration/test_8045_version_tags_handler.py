"""#8045: the tag-edit handler, with a fake session. Only the version's tags change."""
import importlib.util
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]


class FakeTag:
    _next = 100
    def __init__(self, name, id=None):
        FakeTag._next += 1
        self.name, self.id = name, id or FakeTag._next


class FakeQuery:
    def __init__(self, rows): self.rows = rows
    def filter(self, *_): return self
    def all(self): return self.rows


class FakeSession:
    def __init__(self, known): self.known, self.added, self.commits = known, [], 0
    def query(self, _): return FakeQuery(list(self.known.values()))
    def add(self, tag): self.added.append(tag); self.known[tag.name] = tag
    def flush(self): pass
    def rollback(self): pass
    def commit(self): self.commits += 1


class Col:
    def in_(self, _): return None


@pytest.fixture()
def mod(monkeypatch):
    for name in ('plugins', 'plugins.elitea_core', 'plugins.elitea_core.api', 'plugins.elitea_core.api.v2',
                 'plugins.elitea_core.models', 'plugins.elitea_core.models.enums', 'plugins.elitea_core.utils'):
        m = sys.modules.get(name) or types.ModuleType(name)
        m.__path__ = []
        monkeypatch.setitem(sys.modules, name, m)
    ident = lambda *a, **k: (lambda f: f)
    monkeypatch.setitem(sys.modules, 'tools', types.SimpleNamespace(
        api_tools=types.SimpleNamespace(APIModeHandler=object, APIBase=object, endpoint_metrics=lambda f: f,
                                        with_modes=lambda x: x),
        config=types.SimpleNamespace(ADMINISTRATION_MODE='a', DEFAULT_MODE='d'), db=None,
        auth=types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=ident)), register_openapi=ident))
    def stub(name, **attrs):
        m = types.ModuleType(f'plugins.elitea_core.{name}'); m.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, m.__name__, m)
    stub('models.all', Tag=type('Tag', (FakeTag,), {'name': Col()}), ApplicationVersion=type('AV', (), {}))
    stub('models.enums.all', PublishStatus=types.SimpleNamespace(published='published', embedded='embedded'))
    stub('utils.constants', PROMPT_LIB_MODE='prompt_lib')
    stub('utils.folder_access', require_folder_access=ident, APPLICATION_ENTITY_TYPES=['agent'])
    stub('utils.category_utils', get_active_categories=lambda: ['Finance', 'Other'])
    for name, path in (('plugins.elitea_core.utils.tag_edit', ROOT / 'utils' / 'tag_edit.py'),
                       ('plugins.elitea_core.api.v2.version_tags', ROOT / 'api' / 'v2' / 'version_tags.py')):
        spec = importlib.util.spec_from_file_location(name, path)
        m = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, m)
        spec.loader.exec_module(m)
    # Tag(name=...) in the handler is the stubbed class
    return sys.modules['plugins.elitea_core.api.v2.version_tags']


def version(names, status='draft', other='keep'):
    return types.SimpleNamespace(id=7, status=status, other=other,
                                 tags=[FakeTag(n, id=i + 1) for i, n in enumerate(names)])


def run(mod, v, body, known=None):
    session = FakeSession({t.name: t for t in v.tags} | (known or {}))
    return mod.apply_tag_edit(session, v, body), session


def test_add_one_leaves_other_fields_and_tags(mod):
    v = version(['a'])
    (payload, status), session = run(mod, v, {'add': ['b']}, {'b': FakeTag('b', id=9)})
    assert status == 200 and [t['name'] for t in payload['tags']] == ['a', 'b']
    assert payload['added'] == ['b'] and v.other == 'keep' and session.commits == 1


def test_only_existing_tags_are_added(mod):
    known = FakeTag('shared', id=55)
    v = version([])
    (payload, status), session = run(mod, v, {'add': ['shared']}, {'shared': known})
    assert status == 200 and known in v.tags and session.added == []


def test_an_unknown_tag_is_refused_and_creates_nothing(mod):
    v = version(['a'])
    (payload, status), session = run(mod, v, {'add': ['brand-new']})
    assert status == 400 and 'brand-new' in payload['error']
    assert session.added == [] and [t.name for t in v.tags] == ['a'] and session.commits == 0


def test_a_category_is_refused_and_the_version_keeps_its_one(mod):
    v = version(['Finance'])
    session = FakeSession({t.name: t for t in v.tags})
    payload, status = mod.apply_tag_edit(session, v, {'remove': ['Finance']}, reserved=['Finance', 'Other'])
    assert status == 400 and 'category' in payload['error']
    assert [t.name for t in v.tags] == ['Finance'] and session.commits == 0


def test_duplicate_add_and_absent_remove_change_nothing_and_do_not_commit(mod):
    v = version(['a'])
    (payload, status), session = run(mod, v, {'add': ['a'], 'remove': ['zzz']})
    assert status == 200 and payload['added'] == [] and payload['removed'] == [] and session.commits == 0


def test_remove_one(mod):
    v = version(['a', 'b'])
    (payload, status), _ = run(mod, v, {'remove': ['a']})
    assert status == 200 and [t['name'] for t in payload['tags']] == ['b'] and payload['removed'] == ['a']


@pytest.mark.parametrize('status_name', ['published', 'embedded'])
def test_published_version_is_refused_and_unchanged(mod, status_name):
    v = version(['a'], status=status_name)
    (payload, status), session = run(mod, v, {'add': ['b']})
    assert status == 400 and 'Unpublish' in payload['error']
    assert [t.name for t in v.tags] == ['a'] and session.commits == 0


@pytest.mark.parametrize('body', [{}, {'add': [], 'remove': []}, {'add': ['x'], 'remove': ['x']}, {'add': ['']}, {'add': 'nope'}])
def test_bad_bodies_are_400_and_change_nothing(mod, body):
    v = version(['a'])
    (_, status), session = run(mod, v, body)
    assert status == 400 and [t.name for t in v.tags] == ['a'] and session.commits == 0
