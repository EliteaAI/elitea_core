"""#7989: a schedule run gets its platform run id at admission, and run_progress answers `queued` for it early.

- `mint_platform_run_id` writes a UUID on the run row, and fails open (None) on a schema without the column;
- `run_progress_get` with an id TaskNode does not know yet answers `queued` for the run's actor or an admin,
  404 for anyone else or for an id no active schedule run holds.
"""
import pathlib
import sys
import types
import uuid

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, select
from sqlalchemy.orm import Session

from unit._tool_spend_loader import load


def _claim_module(monkeypatch, table):
    """schedule_claim with the models stubbed to a plain table that has the new column (or not)."""
    models = types.ModuleType("plugins.elitea_core.models.entity_schedule")
    models.EntityScheduleRun = types.SimpleNamespace(__table__=table)
    models.EntitySchedule = types.SimpleNamespace()
    monkeypatch.setitem(sys.modules, "plugins.elitea_core.models", types.ModuleType("plugins.elitea_core.models"))
    monkeypatch.setitem(sys.modules, "plugins.elitea_core.models.entity_schedule", models)
    monkeypatch.setitem(sys.modules, "plugins.elitea_core.utils.schedule_claim", None)
    return load("utils/schedule_claim.py", fresh=True)


def _runs_table(with_column: bool):
    metadata = MetaData()
    columns = [Column("id", Integer, primary_key=True), Column("status", String(32))]
    if with_column:
        columns.append(Column("platform_run_id", String(64)))
    return metadata, Table("entity_schedule_runs", metadata, *columns)


def test_mint_writes_a_uuid_on_the_run_row(monkeypatch):
    metadata, table = _runs_table(with_column=True)
    claim = _claim_module(monkeypatch, table)
    engine = create_engine("sqlite://")
    metadata.create_all(engine)
    with Session(engine) as session:
        session.execute(table.insert().values(id=7, status="running"))
        minted = claim.mint_platform_run_id(session, 7)
        assert str(uuid.UUID(minted)) == minted
        assert session.scalar(select(table.c.platform_run_id).where(table.c.id == 7)) == minted


def test_mint_fails_open_on_a_schema_without_the_column(monkeypatch):
    # The ORM table names the column, the database does not: the admin task did not run in this project
    _, orm_table = _runs_table(with_column=True)
    db_metadata, db_table = _runs_table(with_column=False)
    claim = _claim_module(monkeypatch, orm_table)
    engine = create_engine("sqlite://")
    db_metadata.create_all(engine)
    with Session(engine) as session:
        session.execute(db_table.insert().values(id=7, status="running"))
        assert claim.mint_platform_run_id(session, 7) is None
        # The savepoint rolled back the update only: the run row is still there
        assert session.scalar(select(db_table.c.status).where(db_table.c.id == 7)) == "running"


def test_mint_of_no_run_is_none(monkeypatch):
    _, table = _runs_table(with_column=True)
    assert _claim_module(monkeypatch, table).mint_platform_run_id(None, None) is None


@pytest.fixture
def progress(monkeypatch):
    """methods.run_progress with an empty TaskNode and Redis, and the queued lookup stubbed."""
    rp = load("utils/run_progress.py", fresh=True)
    monkeypatch.setattr(sys.modules["plugins.elitea_core.utils"], "run_progress", rp, raising=False)
    module = load("methods/run_progress.py", fresh=True)
    owners = {}
    monkeypatch.setattr(module, "rp_schedule_run", lambda project_id, run_id: owners.get((project_id, run_id)))
    redis = types.SimpleNamespace(get=lambda *_: None, hgetall=lambda *_: {}, hkeys=lambda *_: [])
    method = module.Method()
    method.descriptor = types.SimpleNamespace(config={"run_progress": {"enabled": True}})
    method._run_progress_state = {"redis": redis, "leases": module.rp.Leases()}
    method.task_node = types.SimpleNamespace(lock=types.SimpleNamespace(__enter__=None))
    method._run_progress_task_states = lambda: []
    method._run_progress_task_result = lambda _task_id: None
    monkeypatch.setattr(module.rp, "read_snapshot", lambda _redis, _run_id: {})
    method._run_progress_from_row = types.MethodType(module.Method._run_progress_from_row, method)
    return method, owners


def test_an_admitted_run_before_its_task_answers_queued(progress):
    method, owners = progress
    owners[(3, "4e8bf494-57fe-4e97-9bfe-640448ef7a4d")] = (11, "queued")
    body, status = method.run_progress_get(3, "4e8bf494-57fe-4e97-9bfe-640448ef7a4d", 11, lambda _owner: False)
    assert status == 200 and body["phase"] == "queued" and body["run_id"] == "4e8bf494-57fe-4e97-9bfe-640448ef7a4d"


def test_a_queued_run_of_another_user_is_404_unless_admin(progress):
    method, owners = progress
    owners[(3, "4e8bf494-57fe-4e97-9bfe-640448ef7a4d")] = (11, "queued")
    assert method.run_progress_get(3, "4e8bf494-57fe-4e97-9bfe-640448ef7a4d", 12, lambda _owner: False)[1] == 404
    assert method.run_progress_get(3, "4e8bf494-57fe-4e97-9bfe-640448ef7a4d", 12, lambda _owner: True)[1] == 200


def test_an_id_no_schedule_run_holds_is_404(progress):
    method, _ = progress
    assert method.run_progress_get(3, "00000000-0000-4000-8000-000000000000", 11, lambda _owner: True) == ({"error": "not_found"}, 404)


@pytest.mark.parametrize("run_id", ["3007", "abc", ""])
def test_a_run_id_that_is_not_a_uuid_is_refused_by_the_path_model(run_id):
    # A schedule run number is the common mistake: it must not look like a missing run
    from pydantic import ValidationError
    model = load("models/pd/run_progress.py", fresh=True)
    with pytest.raises(ValidationError):
        model.RunProgressPath(run_id=run_id)


def test_a_uuid_run_id_is_accepted_by_the_path_model():
    model = load("models/pd/run_progress.py", fresh=True)
    assert str(model.RunProgressPath(run_id="4e8bf494-57fe-4e97-9bfe-640448ef7a4d").run_id) == \
        "4e8bf494-57fe-4e97-9bfe-640448ef7a4d"


def test_a_run_that_ended_before_its_task_answers_its_row_phase(progress):
    # A start failure leaves no task: the caller must see `failed`, not a 404 that looks like a wrong id
    method, owners = progress
    owners[(3, "4e8bf494-57fe-4e97-9bfe-640448ef7a4d")] = (11, "failed")
    body, status = method.run_progress_get(3, "4e8bf494-57fe-4e97-9bfe-640448ef7a4d", 11, lambda _owner: False)
    assert status == 200 and body["phase"] == "failed"


def test_a_failed_row_lookup_is_retryable_503_not_404(progress, monkeypatch):
    method, _ = progress
    module = sys.modules[type(method).__module__]
    monkeypatch.setattr(module, "rp_schedule_run", lambda *_: (_ for _ in ()).throw(RuntimeError("db down")))
    assert method.run_progress_get(3, "4e8bf494-57fe-4e97-9bfe-640448ef7a4d", 11, lambda _o: True)[1] == 503


@pytest.mark.parametrize("status, phase", [("running", "queued"), ("waiting_for_approval", "waiting_input"),
                                           ("success", "finished"), ("failed", "failed"), ("blocked", "failed"),
                                           ("skipped", "failed")])
def test_row_status_maps_to_a_progress_phase(status, phase):
    source = (pathlib.Path(__file__).resolve().parents[2] / "utils" / "schedule_claim.py").read_text()
    namespace = {}
    exec(source[source.index("ROW_PHASES"):source.index("def run_of_platform_id")], namespace)  # pure part only
    assert namespace["row_phase"](status) == phase


def test_index_schedules_get_no_platform_run_id(monkeypatch):
    # An index task never runs under the id, so handing one out would promise a poll that never resolves
    metadata, table = _runs_table(with_column=True)
    claim = _claim_module(monkeypatch, table)
    assert claim.PLATFORM_RUN_ENTITIES == ("agent", "pipeline")


class _Orig(Exception):
    def __init__(self, pgcode):
        super().__init__(pgcode)
        self.pgcode = pgcode


class _BrokenSession:
    """A session whose query raises a real DBAPIError with the given SQLSTATE."""

    def __init__(self, pgcode):
        self.pgcode = pgcode

    def begin_nested(self):
        return types.SimpleNamespace(__enter__=lambda *_: None, __exit__=lambda *_: False)

    def _fail(self, *_a, **_k):
        from sqlalchemy.exc import OperationalError
        raise OperationalError("select", {}, _Orig(self.pgcode))

    scalar = scalars = execute = _fail


class _Nested:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def helpers(monkeypatch):
    _, table = _runs_table(with_column=True)
    models = types.ModuleType("plugins.elitea_core.models.entity_schedule")
    models.EntityScheduleRun = table
    table.__table__ = table  # the module reads `EntityScheduleRun.__table__`
    table.c.platform_run_id  # noqa: B018 -- the column the helpers name
    models.EntitySchedule = types.SimpleNamespace()
    monkeypatch.setitem(sys.modules, "plugins.elitea_core.models", types.ModuleType("plugins.elitea_core.models"))
    monkeypatch.setitem(sys.modules, "plugins.elitea_core.models.entity_schedule", models)
    monkeypatch.setitem(sys.modules, "plugins.elitea_core.utils.schedule_claim", None)
    return load("utils/schedule_claim.py", fresh=True)


@pytest.mark.parametrize("name, args", [("platform_run_id_of", (7,)), ("run_of_platform_id", ("x",)),
                                        ("platform_run_ids", ([7],))])
def test_a_missing_column_reads_as_no_id_but_other_database_errors_propagate(helpers, name, args):
    from sqlalchemy.exc import DBAPIError
    session = _BrokenSession("42703")
    session.begin_nested = lambda: _Nested()
    assert getattr(helpers, name)(session, *args) in (None, {})
    session = _BrokenSession("08006")  # connection failure: must not read as "no id"
    session.begin_nested = lambda: _Nested()
    with pytest.raises(DBAPIError):
        getattr(helpers, name)(session, *args)
