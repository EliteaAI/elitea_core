"""#6746 - saving a new agent, pipeline, toolkit or skill starts its project's description check: the create
endpoints tell of the new entity once it is committed, and the check listens."""
import ast
import importlib.util
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = '_created_events_6746'


@pytest.fixture
def listeners(monkeypatch):
    started = []
    events = importlib.util.spec_from_file_location('events_enum_6746', ROOT / 'models/enums/events.py')
    enum_module = importlib.util.module_from_spec(events)
    events.loader.exec_module(enum_module)
    heard = {}

    def event(name):
        def register(listener):
            heard[name] = listener
            return listener
        return register

    plugin = object()
    for name, module in {
        'pylon': types.ModuleType('pylon'), 'pylon.core': types.ModuleType('pylon.core'),
        'pylon.core.tools': types.SimpleNamespace(web=types.SimpleNamespace(event=event)),
        'tools': types.SimpleNamespace(this=types.SimpleNamespace(module=plugin)),
        PACKAGE: types.ModuleType(PACKAGE), f'{PACKAGE}.events': types.ModuleType(f'{PACKAGE}.events'),
        f'{PACKAGE}.models': types.ModuleType(f'{PACKAGE}.models'),
        f'{PACKAGE}.models.enums': types.ModuleType(f'{PACKAGE}.models.enums'),
        f'{PACKAGE}.models.enums.events': enum_module,
        f'{PACKAGE}.utils': types.ModuleType(f'{PACKAGE}.utils'),
        f'{PACKAGE}.utils.discovery_check_fill': types.SimpleNamespace(
            check_after_change=lambda module, project_id: started.append((module is plugin, project_id))),
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    spec = importlib.util.spec_from_file_location(f'{PACKAGE}.events.discovery_check', ROOT / 'events/discovery_check.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return types.SimpleNamespace(heard=heard, started=started, handlers=module.Event())


@pytest.mark.parametrize('name', [
    'application_created', 'toolkit_created', 'skill_created', 'application_updated', 'toolkit_updated', 'skill_saved',
])
def test_a_created_or_changed_entity_starts_the_check_of_its_project(listeners, name):
    listeners.heard[name](listeners.handlers, None, name, {'id': 7, 'owner_id': 42})

    assert listeners.started == [(True, 42)]


def test_the_check_listens_to_nothing_else(listeners):
    assert sorted(listeners.heard) == [
        'application_created', 'application_updated', 'skill_created', 'skill_saved', 'toolkit_created',
        'toolkit_updated',
    ]


def created_event_of(endpoint: str):
    """``(event name, payload keys, line of the fire, line of the commit before it)`` in the endpoint's ``post``."""
    tree = ast.parse((ROOT / 'api/v2' / endpoint).read_text())
    post = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == 'post')
    calls = [node for node in ast.walk(post) if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)]
    fire, = [call for call in calls if call.func.attr == 'fire_event']
    commits = [call.lineno for call in calls if call.func.attr == 'commit' and call.lineno < fire.lineno]
    guarded = [handler for handler in ast.walk(post) if isinstance(handler, ast.Try)
               and handler.lineno < fire.lineno <= handler.body[-1].end_lineno]
    name, payload = fire.args
    return name.value.attr, [key.value for key in payload.keys], ast.unparse(payload.values[1]), commits, guarded


@pytest.mark.parametrize('endpoint, event', [
    ('applications.py', 'application_created'), ('tools.py', 'toolkit_created'), ('skills.py', 'skill_created'),
])
def test_a_create_endpoint_tells_of_the_new_entity_after_it_is_committed(endpoint, event):
    name, keys, owner, commits_before, guarded = created_event_of(endpoint)

    assert (name, keys, owner) == (event, ['id', 'owner_id'], 'project_id')
    assert commits_before
    assert not guarded, 'a failing notification would answer a saved entity with the error of its handler'
