"""The schedule tick runs no legacy migration step; both RPC names still run it.

Contract under test: rpc/entity_schedules_check.py. The schedule steps find nothing due and the lock
connection is faked by key, so the test pins that the tick takes no lock and calls no migration.
"""
import ast
import contextlib
import functools
import pathlib
import sys
import types

import pytest
from unit._tool_spend_loader import load

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[3]


def _module(name, **attrs):
    module = types.ModuleType(name)
    vars(module).update(attrs)
    return module


class LockConnection:
    """One connection that answers pg_try_advisory_lock and pg_advisory_unlock by key."""

    def __init__(self, world):
        self.world, self.options = world, {}

    def execution_options(self, **options):
        self.options.update(options)
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, statement, params):
        key, sql = params["key"], str(statement)
        if "pg_try_advisory_lock" in sql:
            self.world.locks.append(("lock", key))
            return types.SimpleNamespace(scalar=lambda: key not in self.world.held)
        assert "pg_advisory_unlock" in sql
        self.world.locks.append(("unlock", key))
        return types.SimpleNamespace(scalar=lambda: True)


class QuerySession:
    """A project session whose database clock answers none and whose rows are never due."""

    def __init__(self, project_id):
        self.project_id = project_id

    def execute(self, _statement):
        return types.SimpleNamespace(scalar=lambda: None)

    def commit(self):
        pass

    def rollback(self):
        pass


class World:
    def __init__(self):
        self.projects, self.held = [1, 2], set()
        self.events, self.locks, self.migrated = [], [], []
        self.connection = LockConnection(self)

    def select_due(self, session, entity_types, limit):
        self.events.append(("select", session.project_id))
        return []

    def migrate(self, project_id, dry_run, enforce_limits=False):
        self.migrated.append((project_id, dry_run))
        return {"found": 0, "errors": [], "held": []}

    def check_project(self, project_id, yield_to_hub):
        self.events.append(("legacy", project_id))

    @contextlib.contextmanager
    def get_session(self, project_id):
        yield QuerySession(project_id)

    def project_list(self, **_):
        return [{"id": p} for p in self.projects]


@pytest.fixture
def world(monkeypatch):
    world = World()
    quiet = lambda *a, **k: None
    stubs = {
        "utils.maintenance_gate": {"is_maintenance_active": lambda: False},
        "utils.governance": {"governance_lifecycle_active": lambda _module: False},  # no governed deadline sweep
        "utils.utils": {"make_yield_to_hub": lambda _runtime: quiet, "end_ambient_transaction": quiet},
        "utils.schedule_claim": {
            "select_due_schedules": world.select_due, "claim_schedule": None, "insert_cron_run": None,
            "legacy_lock_key": lambda project_id: 1000 + project_id, "fail_run": None,
        },
        "utils.schedule_dispatch": {
            "RUN_STARTERS": {"pipeline": print}, "start_schedule_run": None, "START_FAILED": "",
        },
        "utils.schedule_timing": {"compute_next_run": None},
        "utils.schedule_runs": {"record_skipped_run": None, "fail_stale_runs": lambda *a: 0,
                                "expire_waiting_runs": lambda *a: 0,
                                "probe_project_work": lambda *a: (None, True, True)},
        "rpc.pipeline_scheduling": {"_check_project_pipelines": world.check_project},
        "utils.legacy_schedule_migration": {"migrate_project": world.migrate},
    }
    for dotted, names in stubs.items():
        name = "plugins.elitea_core." + dotted
        monkeypatch.setitem(sys.modules, name, _module(name, **names))
    world.warnings = []
    pylon_tools = _module("pylon.core.tools", web=types.SimpleNamespace(rpc=lambda *a, **k: (lambda f: f)),
                          log=types.SimpleNamespace(info=quiet, exception=quiet,
                                                    warning=lambda *a, **k: world.warnings.append(a)))
    monkeypatch.setitem(sys.modules, "pylon.core.tools", pylon_tools)
    monkeypatch.setitem(sys.modules, "plugins.elitea_core.rpc.entity_schedules_check", None)
    tick = load("rpc/entity_schedules_check.py", fresh=True)
    world.db = types.SimpleNamespace(get_session=world.get_session, engine=types.SimpleNamespace(
        connect=lambda: world.connection))
    monkeypatch.setattr(tick, "db", world.db)
    rpc = types.SimpleNamespace(timeout=lambda _n: types.SimpleNamespace(project_list=world.project_list))
    monkeypatch.setattr(tick, "rpc_tools", types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(rpc=rpc)))
    settings = {"scheduler": {"schedules": {"dispatch_cap": 100}}}
    monkeypatch.setattr(tick, "this", types.SimpleNamespace(
        module=types.SimpleNamespace(descriptor=types.SimpleNamespace(config=settings))))
    world.settings = settings["scheduler"]["schedules"]
    world.module = tick
    world.tick = lambda: tick.RPC().entity_schedules_check.__func__(
        types.SimpleNamespace(context=types.SimpleNamespace(web_runtime="flask")))
    return world


def test_the_tick_runs_no_legacy_step(world, monkeypatch):
    index_module = "plugins.elitea_core.utils.legacy_index_schedule_migration"
    index_calls = []
    monkeypatch.setitem(sys.modules, index_module, _module(
        index_module, has_legacy_index_toolkits=lambda pid: True,
        migrate_index_project=lambda pid, **kw: index_calls.append(pid) or {"found": 0, "errors": []}))
    world.settings["legacy_step_enabled"] = True
    world.settings["legacy_index_step_enabled"] = True
    world.tick()
    assert world.events == [("select", 1), ("select", 2)]
    assert world.migrated == [] and index_calls == []
    assert world.locks == []
    assert world.warnings == []


def test_both_rpc_names_run_the_tick_bound_as_pylon_binds_them(world):
    # Pylon calls each RPC with the plugin Module as `self`, so a sibling method is not on it
    ticks = []
    world.module._run_tick = ticks.append
    plugin_module = types.SimpleNamespace()
    for method in (world.module.RPC.entity_schedules_check, world.module.RPC.pipelines_check_scheduling):
        functools.partial(method, plugin_module)()
    assert ticks == [plugin_module, plugin_module]


REMOVED_TICK_NAMES = (
    "_run_legacy_step", "_run_legacy_index_step", "_migrate_legacy_triggers", "_migrate_index_projects",
    "_has_legacy", "LEGACY_RECHECK_SECONDS", "MIGRATION_RETRY_SECONDS", "INDEX_STEP_LOCK_ID",
    "INDEX_STEP_PROJECTS_PER_PASS", "_legacy_idle_until", "_legacy_index_idle", "LEGACY_LOCK", "LEGACY_UNLOCK",
)


def test_the_tick_module_defines_no_legacy_step_helper(world):
    assert [name for name in REMOVED_TICK_NAMES if hasattr(world.module, name)] == []


def _defined_names(path):
    tree = ast.parse((PLUGIN_ROOT / path).read_text())
    names = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            names.update(target.id for target in node.targets if isinstance(target, ast.Name))
    return names


@pytest.mark.parametrize("path, name", [
    ("utils/constants.py", "LEGACY_INDEX_STEP_DEFAULT"),
    ("utils/legacy_schedule_migration.py", "has_legacy_versions"),
    ("utils/legacy_index_schedule_migration.py", "has_legacy_index_toolkits"),
])
def test_the_tick_only_probes_and_constants_are_gone_from_the_utils(path, name):
    assert name not in _defined_names(path)


@pytest.mark.parametrize("path, name", [
    ("utils/legacy_schedule_migration.py", "migrate_project"),
    ("utils/legacy_index_schedule_migration.py", "migrate_index_project"),
])
def test_the_admin_task_migrate_functions_stay(path, name):
    assert name in _defined_names(path)


def test_both_legacy_admin_tasks_stay_registered():
    tree = ast.parse((PLUGIN_ROOT / "module.py").read_text())
    registered = {
        node.args[0].value for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        and node.func.attr == "register_admin_task" and node.args and isinstance(node.args[0], ast.Constant)
    }
    assert {"migrate_legacy_pipeline_schedules", "migrate_legacy_index_schedules"} <= registered
