"""#6603: a project's temporary budget for the current month.

The real models, storage RPCs, limit ladder and admin endpoint run over SQLite, so the month
filter, "newest row wins" and the number of queries are those of the real statements.
"""
import contextlib
import importlib.util
import pathlib
import sys
import types

import pytest

from fixtures.schedule_sqlite import REAL_SQLALCHEMY, orm, sa

ROOT = pathlib.Path(__file__).resolve().parents[2]
PKG = "elitea_pkg_6603"
NOW, NEXT = "202612", "202701"
DEFAULTS = {"enabled": True, "project_monthly_limit": 30.0}


def _identity(*_args, **_kwargs):
    return lambda func: func


class Env:
    """Loaded modules plus one object that is both the plugin's RPC mixin and the RPC client."""

    def __init__(self, monkeypatch):
        self.engine = sa.create_engine("sqlite://").execution_options(schema_translate_map={"centry": None})
        self.statements = []
        self.warnings = []
        self.request = types.SimpleNamespace(args={}, json={}, method="PUT", get_json=lambda silent=True: self.request.json)
        base = type("Base", (orm.DeclarativeBase,), {})
        sessions = orm.sessionmaker(self.engine)

        @contextlib.contextmanager
        def session(_project_id):
            with sessions() as opened:
                yield opened

        for name, module in REAL_SQLALCHEMY.items():
            monkeypatch.setitem(sys.modules, name, module)
        log = types.SimpleNamespace(
            warning=lambda *a, **k: self.warnings.append(a), exception=lambda *a, **k: None, info=lambda *a, **k: None,
        )
        tools = types.ModuleType("tools")
        tools.db = types.SimpleNamespace(Base=base, with_project_schema_session=session)
        tools.config = types.SimpleNamespace(
            POSTGRES_SCHEMA="centry", DEFAULT_MODE="default", ADMINISTRATION_MODE="administration",
        )
        tools.context = types.SimpleNamespace(rpc_manager=None)
        tools.api_tools = types.SimpleNamespace(
            APIModeHandler=object, APIBase=object, with_modes=lambda params: params, endpoint_metrics=lambda f: f,
        )
        tools.auth = types.SimpleNamespace(
            current_user=lambda: {"id": 7, "email": "ada@example.com"},
            decorators=types.SimpleNamespace(check_api=_identity),
        )
        tools.register_openapi = _identity
        tools.rpc_tools = types.SimpleNamespace(RpcMixin=lambda: types.SimpleNamespace(rpc=self.plugin))
        pylon_tools = types.ModuleType("pylon.core.tools")
        pylon_tools.log, pylon_tools.web = log, types.SimpleNamespace(rpc=_identity, method=_identity)
        flask = types.ModuleType("flask")
        flask.request = self.request
        for module in (tools, pylon_tools, flask):
            monkeypatch.setitem(sys.modules, module.__name__, module)
        for name in ("", ".models", ".rpc", ".utils", ".api", ".api.v2"):
            package = types.ModuleType(PKG + name)
            package.__path__ = []
            monkeypatch.setitem(sys.modules, PKG + name, package)
        self._monkeypatch = monkeypatch

        self.budget = self._load("models/project_budget.py").ProjectBudget
        self.override = self._load("models/project_budget_override.py").ProjectBudgetOverride
        self._load("models/user_budget.py")
        self._load("utils/budget_periods.py")
        self._load("utils/constants.py")
        self._load("utils/tool_spend_features.py", optional=True)
        self._load("utils/feature_budget_admin.py")
        self.storage = self._load("rpc/project_budgets.py")
        ladder = self._load("rpc/budget_limits.py")
        self.api = self._load("api/v2/project_budget.py")
        self.listing = self._load("api/v2/project_budgets.py")
        base.metadata.create_all(self.engine)
        self.set_month(NOW)

        plugin = type("Plugin", (self.storage.RPC, ladder.RPC), {
            "is_personal_project": lambda self, project_id, **kwargs: False,
            "timeout": lambda self, _seconds: self,
            "__getattr__": lambda self, name: getattr(self, name.removeprefix("elitea_core_"))
            if name.startswith("elitea_core_") else (_ for _ in ()).throw(AttributeError(name)),
            "usage_get_project_spend": lambda self, **kwargs: {"spend": 40.0, "available": True},
            "usage_get_projects_spend": lambda self, **kwargs: {},
            "auth_list_users": lambda self, **kwargs: [],
            "project_list_paginated": lambda self, **kwargs: {
                "rows": [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}], "total": 2,
            },
        })()
        plugin.descriptor = types.SimpleNamespace(config={"cost_budgets": {"defaults": DEFAULTS}})
        self.plugin = plugin
        sa.event.listen(
            self.engine, "before_cursor_execute",
            lambda conn, cur, statement, *rest: self.statements.append(statement),
        )

    def _load(self, relative, optional=False):
        name = f"{PKG}." + relative[:-3].replace("/", ".")
        if optional:
            module = types.ModuleType(name)
            module.validate_feature_period = lambda *a, **k: None
            self._monkeypatch.setitem(sys.modules, name, module)
            return module
        spec = importlib.util.spec_from_file_location(name, ROOT / relative)
        module = importlib.util.module_from_spec(spec)
        self._monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        return module

    def set_month(self, period):
        for module in (self.storage, self.api, sys.modules[f"{PKG}.utils.budget_periods"]):
            self._monkeypatch.setattr(module, "current_period", lambda now=None: period)

    def put(self, **body):
        self.request.json = body
        return self.api.AdminAPI().put(1)

    def limit(self, project_id=1):
        """What the usage gate enforces."""
        return self.plugin.get_effective_budget_limits(project_id)["project_limit"]

    def rows(self):
        with orm.Session(self.engine) as session:
            return session.query(self.override).order_by(self.override.id).all()


@pytest.fixture
def env(monkeypatch):
    return Env(monkeypatch)


def test_it_raises_the_limit_this_month_and_ends_by_itself(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)

    body, status = env.put(temporary_limit=150, period=NOW)

    assert status == 200
    assert (body["effective_limit"], body["normal_limit"], body["temporary_limit"]) == (150.0, 100.0, 150.0)
    assert (body["limit_source"], body["monthly_limit"]) == ("temporary", 100.0)
    assert env.limit() == 150.0

    env.set_month(NEXT)
    assert env.limit() == 100.0
    assert env.plugin.get_project_budget(1)["temporary_limit"] is None


def test_a_project_on_the_platform_default_goes_back_to_it(env):
    assert env.put(temporary_limit=50)[0]["effective_limit"] == 50.0
    env.set_month(NEXT)
    assert env.limit() == 30.0


def test_the_newest_change_wins_and_every_change_is_kept_for_audit(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    env.put(temporary_limit=150)
    env.put(temporary_limit=120)
    assert env.limit() == 120.0

    body, _ = env.put(temporary_limit=None)
    assert (body["effective_limit"], body["limit_source"]) == (100.0, "explicit")

    rows = env.rows()
    assert [(row.limit_usd, row.period) for row in rows] == [(150.0, NOW), (120.0, NOW), (None, NOW)]
    assert {(row.created_by, row.created_by_email) for row in rows} == {(7, "ada@example.com")}
    assert all(row.created_at for row in rows)


@pytest.mark.parametrize("value", [100, 99.99, 0, -5, "abc", "nan", float("inf"), [1]])
def test_a_value_that_does_not_raise_the_limit_is_refused(env, value):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    body, status = env.put(temporary_limit=value)
    assert status == 400 and body["error"]
    assert env.rows() == []


def test_refused_for_an_unlimited_project(env):
    env.plugin.set_project_budget(1, monthly_limit=None, enabled=False)
    assert env.put(temporary_limit=500)[1] == 400


def test_refused_for_another_month_or_together_with_the_normal_budget(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    assert env.put(temporary_limit=150, period=NEXT)[1] == 400
    assert env.put(temporary_limit=150, monthly_limit=5)[1] == 400
    assert env.plugin.get_project_budget(1)["monthly_limit"] == 100.0
    assert env.rows() == []


def test_a_normal_budget_edit_keeps_the_temporary_one_and_never_lowers_below_it(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    env.put(temporary_limit=150)

    env.put(monthly_limit=80, enabled=True)
    assert env.limit() == 150.0
    env.put(monthly_limit=200, enabled=True)
    assert env.limit() == 200.0
    env.put(monthly_limit=None, enabled=False)
    assert env.limit() is None


def test_alerts_start_again_for_the_raised_limit(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    assert env.plugin.claim_budget_alert(1, NOW, 100) is True
    assert env.plugin.claim_budget_alert(1, NOW, 100) is False
    env.put(temporary_limit=150)
    assert env.plugin.claim_budget_alert(1, NOW, 100) is True


def test_the_hot_path_still_reads_the_project_with_one_query(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    env.put(temporary_limit=150)
    env.statements.clear()
    assert env.limit() == 150.0
    assert len(env.statements) == 1


def test_the_listing_agrees_with_the_enforced_limit_and_has_no_per_project_query(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    env.put(temporary_limit=150)
    env.plugin.set_project_temporary_budget(1, 160.0, NOW)
    env.plugin.set_project_temporary_budget(2, 60.0, "202611")
    env.statements.clear()
    env.request.args = {"period": NOW}
    module = sys.modules[f"{PKG}.utils.budget_periods"]
    env._monkeypatch.setattr(module, "validate_period", lambda period: NOW)

    body, status = env.listing.AdminAPI().get()

    assert status == 200
    first, second = body["rows"]
    assert (first["effective_limit"], first["normal_limit"], first["limit_source"]) == (160.0, 100.0, "temporary")
    assert (second["effective_limit"], second["normal_limit"], second["limit_source"]) == (30.0, 30.0, "default")
    assert first["effective_limit"] == env.limit(1)
    assert len(env.statements) <= 7


def test_a_failed_read_of_the_normal_limit_breaks_neither_the_save_nor_the_list(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    env.plugin.set_project_temporary_budget(1, 150.0, NOW)
    for name in ("get_effective_project_limit", "get_effective_project_limits"):
        real = getattr(type(env.plugin), name)

        def flaky(self, *args, include_temporary=True, _real=real, **kwargs):
            if not include_temporary:
                raise RuntimeError("timeout")
            return _real(self, *args, **kwargs)

        env._monkeypatch.setattr(type(env.plugin), name, flaky)
    env._monkeypatch.setattr(sys.modules[f"{PKG}.utils.budget_periods"], "validate_period", lambda period: NOW)

    assert env.put(temporary_limit=None)[1] == 200
    env.plugin.set_project_temporary_budget(1, 150.0, NOW)
    assert env.api._budget_state(1)["effective_limit"] == 150.0
    env.request.args = {"period": NOW}
    body, status = env.listing.AdminAPI().get()
    assert status == 200 and body["rows"][0]["effective_limit"] == 150.0


def test_normal_limits_stay_enforced_when_the_new_table_is_missing(env):
    env.plugin.set_project_budget(1, monthly_limit=100.0)
    # SQLite reports a missing table as OperationalError; Postgres as ProgrammingError
    env._monkeypatch.setattr(env.storage, "ProgrammingError", REAL_SQLALCHEMY["sqlalchemy.exc"].OperationalError)
    env.override.__table__.drop(env.engine)

    assert env.limit() == 100.0
    assert env.plugin.get_effective_project_limits([1]) == {1: 100.0}
    assert env.warnings
