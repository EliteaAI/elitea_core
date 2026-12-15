"""The platform run id (UUID) of a schedule run (#7989): minted at admission, stored on the run row, read back."""
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError

from ..models.entity_schedule import RUN_PLATFORM_ID, EntityScheduleRun
from .schedule_claim import UNDEFINED_COLUMN, _sql_state


# `pid` is an integer from the project list, never user text
PLATFORM_RUN_ID_STATEMENTS = (
    "ALTER TABLE p_{pid}.entity_schedule_runs ADD COLUMN IF NOT EXISTS platform_run_id VARCHAR(64) NULL",
    "CREATE UNIQUE INDEX IF NOT EXISTS uq_entity_schedule_runs_platform_run_id ON p_{pid}.entity_schedule_runs "
    "(platform_run_id) WHERE platform_run_id IS NOT NULL",
)
_TABLE = EntityScheduleRun.__table__


def _no_column(error: DBAPIError, fallback):
    """`fallback` when the migration has not run (undefined column); any other database error propagates."""
    if _sql_state(error) != UNDEFINED_COLUMN:
        raise error
    return fallback


def platform_run_id_of(session, run_id: int) -> str | None:
    """The stored platform run id of a run; None when it has none or the column is missing."""
    try:
        with session.begin_nested():
            return session.scalar(select(RUN_PLATFORM_ID).where(_TABLE.c.id == run_id))
    except DBAPIError as error:
        return _no_column(error, None)


# Run row status -> run_progress phase, for a run TaskNode does not know (not started yet, or ended)
ROW_PHASES = {'running': 'queued', 'waiting_for_approval': 'waiting_input', 'success': 'finished'}


def row_phase(status: str) -> str:
    return ROW_PHASES.get(status, 'failed')  # failed, blocked and skipped runs ended without an answer


def run_of_platform_id(session, platform_run_id: str):
    """The schedule run that holds this platform run id; None when none does or the column is missing."""
    try:
        with session.begin_nested():
            return session.scalars(select(EntityScheduleRun).where(RUN_PLATFORM_ID == str(platform_run_id))).first()
    except DBAPIError as error:
        return _no_column(error, None)


def platform_run_ids(session, run_ids) -> dict[int, str | None]:
    """Platform run ids of a page of runs, one query; empty on a schema without the column."""
    ids = [run_id for run_id in run_ids if run_id is not None]
    if not ids:
        return {}
    try:
        with session.begin_nested():
            return dict(session.execute(select(_TABLE.c.id, RUN_PLATFORM_ID).where(_TABLE.c.id.in_(ids))).all())
    except DBAPIError as error:
        return _no_column(error, {})
