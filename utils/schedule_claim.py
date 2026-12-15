"""Due query, claim and cron run insert of the schedule tick, and the event list of a run (EL-7011)."""
import logging
from datetime import UTC, datetime
from uuid import uuid4

from sqlalchemy import and_, func, or_, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError

from ..models.entity_schedule import EntitySchedule, EntityScheduleRun

# Must stay stable across deploys: the legacy step of the tick and the migration (US-24) take the same keys
LEGACY_LOCK_BASE = 7011 << 32
# Stored events per run. A run writes about ten; a long approval loop keeps its first 199 and its newest one
EVENT_LIMIT = 200
TEXT_LIMIT = 300
FINISH_LEVELS = {'success': 'success', 'failed': 'error'}  # blocked and skipped are warnings
# One lock per project: the project cap sums over all its webhooks, so a row lock would let two rows pass together
WEBHOOK_RUNS_LOCK = "SELECT pg_advisory_xact_lock(hashtext('webhook-runs'), :project_id)"
RUN_TRIGGERS = ('webhook', 'test')
UNDEFINED_COLUMN = '42703'
_RUNS = EntityScheduleRun.__table__
# Only predict runs carry a platform run id; an index task never runs under one (#7989)
PLATFORM_RUN_ENTITIES = ('agent', 'pipeline')  # a sample run holds a worker as a delivery does


def run_event(kind: str, text: str, level: str = 'info', **data) -> dict:
    """One event of the run log: time, kind, a short text, the level the log colours it by, and small data."""
    return {
        'at': datetime.now(UTC).isoformat(), 'kind': kind, 'text': str(text)[:TEXT_LIMIT], 'level': level,
        **{key: value for key, value in data.items() if value is not None},
    }


def finished_event(status: str, reason: str | None = None, level: str | None = None) -> dict:
    """The last event of a run: its final status and the reason; `level` overrides the level of the status."""
    text = f'Run finished: {status}' + (f' ({reason})' if reason else '')
    return run_event('finished', text, level or FINISH_LEVELS.get(status, 'warning'), status=status)


def merge_events(stored: list | None, tool_events: list[dict]) -> list[dict]:
    """The stored events and the tool calls in time order, at most `EVENT_LIMIT`; the first stay and the newest ends it."""
    # UTC ISO times sort as text; the stable sort keeps the stored order of equal times; no time last
    merged = sorted([*(stored or []), *tool_events], key=lambda event: (event["at"] is None, event["at"] or ""))
    return merged if len(merged) <= EVENT_LIMIT else [*merged[:EVENT_LIMIT - 1], merged[-1]]


def append_run_events(session, run_id: int, *events: dict, **columns) -> None:
    """Add events to a run, and set `columns`, in the caller's transaction; the row is locked first.

    Over `EVENT_LIMIT` the first events stay and the newest takes the last place, so the end is never lost.
    """
    run = session.scalar(
        select(EntityScheduleRun).where(EntityScheduleRun.id == run_id)
        .with_for_update().execution_options(populate_existing=True)
    )
    if run is None:
        return
    merged = [*(run.events or []), *events]
    run.events = merged if len(merged) <= EVENT_LIMIT else [*merged[:EVENT_LIMIT - 1], merged[-1]]
    for name, value in columns.items():
        setattr(run, name, value)


def mint_platform_run_id(session, run_id: int | None) -> str | None:
    """Write a new platform run id on the run (#7989); None on a schema without the column, the run still starts."""
    if run_id is None:
        return None
    table = _RUNS
    platform_run_id = str(uuid4())
    try:
        with session.begin_nested():  # a missing column rolls back this update only
            session.execute(update(table).where(table.c.id == run_id).values(platform_run_id=platform_run_id))
    except DBAPIError as error:
        if _sql_state(error) != UNDEFINED_COLUMN:
            raise
        logging.getLogger(__name__).warning(
            'Schedule run %s: no platform_run_id column; run add_schedule_run_platform_run_id', run_id)
        return None
    return platform_run_id


def _sql_state(error: DBAPIError) -> str | None:
    orig = getattr(error, 'orig', None)  # psycopg2 has `pgcode`, psycopg3 `sqlstate`
    return getattr(orig, 'pgcode', None) or getattr(orig, 'sqlstate', None) or (
        UNDEFINED_COLUMN if 'no such column' in str(orig) or 'has no column' in str(orig) else None)


def due_condition(entity_types):
    """The one filter of a due row, shared by the dispatcher and the tick's per-project probe so they cannot drift."""
    return and_(
        EntitySchedule.enabled.is_(True),
        EntitySchedule.trigger_kind == 'cron',
        EntitySchedule.entity_type.in_(entity_types),
        or_(EntitySchedule.next_run <= func.now(), EntitySchedule.expires_at <= func.now()),
    )


def select_due_schedules(session, entity_types, limit: int) -> list[EntitySchedule]:
    """Enabled schedules of `entity_types` due by now or past their stop date, oldest `next_run` first, at most `limit`.

    A schedule past its stop date is picked even when its next run is far away, so the tick disables it on time.
    """
    return list(session.scalars(
        select(EntitySchedule)
        .where(due_condition(entity_types))
        .order_by(EntitySchedule.next_run, EntitySchedule.id)
        .limit(limit)
    ))


def claim_schedule(session, schedule_id: int, seen_next_run: datetime, new_next_run: datetime) -> bool:
    """Move `next_run` from the value this replica saw; true only when this call changed the row."""
    result = session.execute(
        update(EntitySchedule)
        .where(EntitySchedule.id == schedule_id, EntitySchedule.next_run == seen_next_run)
        .values(next_run=new_next_run, last_run=func.now())
    )
    return result.rowcount == 1


def lock_project_runs(session, project_id: int) -> None:
    """Order the webhook run counts of one project until the commit; SQLite tests have no advisory locks."""
    if session.get_bind().dialect.name == 'postgresql':
        session.execute(text(WEBHOOK_RUNS_LOCK), {'project_id': project_id})


def running_webhook_runs(session, row_ids=None) -> dict[int, int]:
    """Running runs by webhook row (deliveries and samples); `waiting_for_approval` holds no worker and is not counted."""
    query = (select(EntityScheduleRun.schedule_id, func.count())
             .join(EntitySchedule, EntitySchedule.id == EntityScheduleRun.schedule_id)
             .where(EntitySchedule.trigger_kind == 'webhook', EntityScheduleRun.status == 'running',
                    EntityScheduleRun.trigger.in_(RUN_TRIGGERS))
             .group_by(EntityScheduleRun.schedule_id))
    if row_ids is not None:
        query = query.where(EntityScheduleRun.schedule_id.in_(row_ids))
    return dict(session.execute(query).all())


def insert_run(session, schedule_id: int | None, trigger: str, requested_by: int | None = None) -> int | None:
    """Insert a running run and copy `running` to its schedule; None when the active-run unique index already holds one.

    The copy is in the same transaction, so the list never shows the previous status for a running run (R1.5).
    Run now also moves `last_run` there; a test run never does, and the cron claim set it already (R4.1).
    """
    run = EntityScheduleRun(schedule_id=schedule_id, trigger=trigger, status='running', requested_by=requested_by)
    try:
        # A savepoint, so the conflict rolls back the insert only and the claim stays
        with session.begin_nested():
            session.add(run)
    except IntegrityError:
        return None
    if _gets_platform_run_id(session, schedule_id):  # before the 202, so the caller can poll (#7989)
        mint_platform_run_id(session, run.id)
    if schedule_id is not None:
        values = {'last_run_status': 'running'}
        if trigger == 'manual':
            values['last_run'] = func.now()
        session.execute(update(EntitySchedule).where(EntitySchedule.id == schedule_id).values(**values))
    return run.id


def _gets_platform_run_id(session, schedule_id: int | None) -> bool:
    """A Test Run (no schedule) is an agent or pipeline run; an index schedule's task never runs under the id."""
    if schedule_id is None:
        return True
    entity_type = session.scalar(select(EntitySchedule.entity_type).where(EntitySchedule.id == schedule_id))
    return entity_type is None or entity_type in PLATFORM_RUN_ENTITIES


def insert_cron_run(session, schedule_id: int) -> int | None:
    """Insert a running cron run; None when the active-run unique index already holds one."""
    return insert_run(session, schedule_id, 'cron')


def fail_run(session, run_id: int, reason: str) -> int | None:
    """Close a running run as failed and copy the status to its schedule; the schedule id, None when not running.

    A running run that never ends would make the active-run index block the schedule. A Test Run has no schedule:
    its finished event is still written and no schedule row is touched.
    """
    closed = session.execute(
        update(EntityScheduleRun)
        .where(EntityScheduleRun.id == run_id, EntityScheduleRun.status == 'running')
        .values(status='failed', reason=reason, finished_at=func.now())
        .returning(EntityScheduleRun.id, EntityScheduleRun.schedule_id)
    ).first()
    if closed is None:
        return None
    schedule_id = closed.schedule_id
    if schedule_id is not None:
        session.execute(update(EntitySchedule).where(EntitySchedule.id == schedule_id).values(last_run_status='failed'))
    append_run_events(session, run_id, finished_event('failed', reason))
    return schedule_id


def legacy_lock_key(project_id: int) -> int:
    """The advisory lock key of one project, shared by the legacy step and the migration."""
    return LEGACY_LOCK_BASE + project_id


def _no_column(error: DBAPIError, fallback):
    """`fallback` when the migration has not run (undefined column); any other database error propagates."""
    if _sql_state(error) != UNDEFINED_COLUMN:
        raise error
    return fallback


def platform_run_id_of(session, run_id: int) -> str | None:
    """The stored platform run id of a run; None when it has none or the column is missing."""
    try:
        with session.begin_nested():
            return session.scalar(select(_RUNS.c.platform_run_id).where(_RUNS.c.id == run_id))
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
            return session.scalars(select(EntityScheduleRun).where(
                _RUNS.c.platform_run_id == str(platform_run_id))).first()
    except DBAPIError as error:
        return _no_column(error, None)


def platform_run_ids(session, run_ids) -> dict[int, str | None]:
    """Platform run ids of a page of runs, one query; empty on a schema without the column."""
    ids = [run_id for run_id in run_ids if run_id is not None]
    if not ids:
        return {}
    try:
        with session.begin_nested():
            return dict(session.execute(
                select(_RUNS.c.id, _RUNS.c.platform_run_id).where(_RUNS.c.id.in_(ids))).all())
    except DBAPIError as error:
        return _no_column(error, {})
