"""#7911: the tick's per-project probe and the dispatcher must agree on what is due, on a real PostgreSQL schema.

If they drift, a schedule is skipped by the probe and never fires. Set ELITEA_7011_PG_DSN as for
test_7011_tick_claim.py; the test creates its own schema `t7911_<pid>` and drops it afterwards.
"""
import importlib.util
import os
import pathlib
import sys
import types
from datetime import UTC, datetime, timedelta

import pytest
from integration.test_7011_entity_schedule_tables import REAL_SQLALCHEMY

DSN = os.environ.get("ELITEA_7011_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ELITEA_7011_PG_DSN is not set")
SCHEMA = f"t7911_{os.getpid()}"
PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = "plugins.elitea_core"


def _module(name, **attrs):
    module = types.ModuleType(name)
    module.__path__ = []
    vars(module).update(attrs)
    return module


@pytest.fixture
def world(monkeypatch, request):
    for name, module in REAL_SQLALCHEMY.items():
        monkeypatch.setitem(sys.modules, name, module)
    sa, orm = REAL_SQLALCHEMY["sqlalchemy"], REAL_SQLALCHEMY["sqlalchemy.orm"]
    engine = sa.create_engine(DSN).execution_options(schema_translate_map={"tenant": SCHEMA})
    with engine.begin() as conn:
        conn.execute(sa.text(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE"))
        conn.execute(sa.text(f"CREATE SCHEMA {SCHEMA}"))

    def drop_schema():
        with engine.begin() as conn:
            conn.execute(sa.text(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE"))
        engine.dispose()

    request.addfinalizer(drop_schema)

    class Base(orm.DeclarativeBase):
        pass

    for parent in ("applications", "application_versions", "elitea_tools"):
        sa.Table(parent, Base.metadata, sa.Column("id", sa.Integer, primary_key=True), schema="tenant")
    stubs = {
        PACKAGE: _module(PACKAGE),
        f"{PACKAGE}.utils": _module(f"{PACKAGE}.utils"),
        f"{PACKAGE}.models": _module(
            f"{PACKAGE}.models", db=types.SimpleNamespace(Base=Base),
            db_tools=types.SimpleNamespace(AbstractBaseMixin=type("Mixin", (), {})),
            config=types.SimpleNamespace(POSTGRES_TENANT_SCHEMA="tenant")),
    }
    for name, module in stubs.items():
        monkeypatch.setitem(sys.modules, name, module)

    def load(relative):
        name = f"{PACKAGE}.{relative[:-3].replace('/', '.')}"
        spec = importlib.util.spec_from_file_location(name, PLUGIN_ROOT / relative)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        return module

    models = load("models/entity_schedule.py")
    claim = load("utils/schedule_claim.py")
    Base.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(sa.text(f"INSERT INTO {SCHEMA}.applications (id) VALUES (1)"))
    return types.SimpleNamespace(engine=engine, sa=sa, orm=orm, models=models, claim=claim)


def _row(**overrides):
    values = {
        "entity_type": "pipeline", "application_id": 1, "name": "nightly", "cron": "*/5 * * * *",
        "timezone": "UTC", "created_by": 7, "principal": {"kind": "mandate"},
        "next_run": datetime.now(UTC) - timedelta(minutes=10),
    }
    return {**values, **overrides}


def test_7911_the_probe_and_the_dispatcher_agree_on_every_kind_of_row(world):
    now = datetime.now(UTC)
    past, far = now - timedelta(minutes=10), now + timedelta(days=365)
    rows = {
        "due": {"next_run": past},
        "not_due": {"next_run": far},
        "disabled": {"next_run": past, "enabled": False},
        "other_type": {"next_run": past, "entity_type": "agent"},
        "past_stop_date": {"next_run": far, "expires_at": now - timedelta(minutes=1)},
        "future_stop_date": {"next_run": far, "expires_at": far},
        "no_next_run": {"next_run": None},
        "webhook": {"trigger_kind": "webhook", "cron": None, "timezone": None, "next_run": None},
    }
    due_seen = set()
    for name, overrides in rows.items():
        with world.engine.begin() as conn:
            conn.execute(world.sa.text(f"DELETE FROM {SCHEMA}.entity_schedules"))
        with world.orm.Session(world.engine) as session:
            session.add(world.models.EntitySchedule(**_row(name=name, **overrides)))
            session.commit()
        for kinds in (["pipeline"], ["agent", "pipeline"], ["toolkit_index"], ["agent"]):
            probe = world.sa.select(world.sa.select(world.models.EntitySchedule.id)
                                    .where(world.claim.due_condition(kinds)).exists())
            with world.orm.Session(world.engine) as session:
                probed = session.scalar(probe)
                dispatched = bool(world.claim.select_due_schedules(session, kinds, 10))
            assert probed == dispatched, f"{name} with types {kinds}: probe={probed} dispatcher={dispatched}"
            if dispatched:
                due_seen.add(name)
    # The table must exercise both answers, or the equality above proves nothing
    assert {"due", "past_stop_date"} <= due_seen and not ({"not_due", "disabled", "webhook", "no_next_run"} & due_seen)
