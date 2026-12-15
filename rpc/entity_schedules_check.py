"""The generic schedule tick: claim every due schedule once and start its run (EL-7011)."""
import threading
import time
import types
from datetime import datetime
from zoneinfo import ZoneInfoNotFoundError

from pylon.core.tools import log, web
from sqlalchemy import func, select, update
from tools import db, rpc_tools, this

from ..utils.maintenance_gate import is_maintenance_active
from ..utils.schedule_claim import (
    claim_schedule,
    fail_run,
    insert_cron_run,
    select_due_schedules,
)
from ..utils.schedule_dispatch import RUN_STARTERS, START_FAILED, start_schedule_run
from ..utils.schedule_timing import compute_next_run
from ..utils.utils import end_ambient_transaction, make_yield_to_hub

DEFAULT_DISPATCH_CAP = 100
DEFAULT_STALE_RUN_MINUTES = 120
SKIPPED_REASON = "the previous run is still running"
INVALID_CRON_REASON = "invalid_cron"
INVALID_CRON_NOTICE = "its cron or time zone is not valid"
# One tick at a time in this process; other replicas stay apart through the claim compare-and-set
_tick_lock = threading.Lock()
# lean: in-process counter; each replica rotates on its own, which is enough to stop one project starving
_tick_counter = 0


def _database_now(project_id: int) -> datetime:
    """The database clock, the one source the claims and the sweeps share, so replicas agree."""
    with db.get_session(project_id) as session:
        return session.execute(select(func.now())).scalar()


def _sweep_stale_runs(project_ids: list[int], stale_minutes: int, yield_to_hub,
                      entity_types: list[str] | None = None) -> list[int]:
    """Fail the running runs that went quiet, per project, before the claims; return the projects with due rows.

    The waiting runs whose approval time ran out fail in the same loop, so a freed slot starts its cron run now.
    A project the probe finds idle costs one query; the sweeps and the dispatch skip it.
    """
    # Imported at call time, as in _dispatch_project
    from ..utils.schedule_runs import expire_waiting_runs, fail_stale_runs, probe_project_work
    due_projects = []
    for project_id in project_ids:
        yield_to_hub()
        end_ambient_transaction()
        try:
            now, has_sweep, has_due = probe_project_work(project_id, stale_minutes, entity_types or [])
        except Exception as exc:  # noqa: BLE001 -- a failed probe falls back to the full per-project path
            log.warning("entity_schedules_check: project probe failed: project_id=%s exc=%r", project_id, exc)
            try:
                now, has_sweep, has_due = _database_now(project_id), True, True
            except Exception as exc2:  # noqa: BLE001 -- one bad project must not stop the sweep
                log.exception("entity_schedules_check: database clock not read: project_id=%s exc=%r",
                              project_id, exc2)
                continue
        if has_due:
            due_projects.append(project_id)
        if not has_sweep:
            continue
        try:
            expire_waiting_runs(project_id, now)
        except Exception as exc:  # noqa: BLE001 -- a failed expiry must not skip the stale sweep
            log.exception("entity_schedules_check: expiry sweep failed: project_id=%s exc=%r", project_id, exc)
        try:
            fail_stale_runs(project_id, now, stale_minutes)
        except Exception as exc:  # noqa: BLE001 -- one bad project must not stop the sweep
            log.exception("entity_schedules_check: stale sweep failed: project_id=%s exc=%r", project_id, exc)
        try:
            _sweep_previous_secrets(project_id, now)
        except Exception as exc:  # noqa: BLE001 -- an expired previous secret is cleared on a later tick
            log.exception("entity_schedules_check: secret sweep failed: project_id=%s exc=%r", project_id, exc)
    return due_projects


def _sweep_previous_secrets(project_id: int, now: datetime) -> None:
    """Remove the previous webhook secrets whose 24 h overlap ended."""
    from ..utils.webhook_secrets import sweep_expired_previous  # late, as the other sweeps
    with db.get_session(project_id) as session:
        sweep_expired_previous(session, project_id, now)


def _stale_minutes(settings: dict) -> int:
    """The configured stale limit; config.yml skips the admin schema, so 0, null or negative is bounded here."""
    return max(1, int(settings.get("stale_run_minutes") or DEFAULT_STALE_RUN_MINUTES))


def _disable_schedule(session, project_id: int, schedule_id: int, owner_id: int, name: str, reason: str) -> None:
    """Switch one due row off with `reason` and tell its owner; no claim and no run follow."""
    # Imported when a row is disabled: only this path needs the model graph
    from ..models.entity_schedule import EntitySchedule
    from ..models.enums.all import NotificationEventTypes
    from ..utils.schedule_notifications import notify_schedule_event
    disabled = session.execute(
        update(EntitySchedule)
        .where(EntitySchedule.id == schedule_id, EntitySchedule.enabled.is_(True))
        .values(enabled=False, disabled_reason=reason, next_run=None)
    ).rowcount == 1  # zero rows means another replica disabled it and sent the notice
    session.commit()
    if not disabled:
        return
    schedule = types.SimpleNamespace(id=schedule_id, name=name)
    if reason == "expired":
        notify_schedule_event(project_id, owner_id, NotificationEventTypes.schedule_expired, schedule)
    else:
        notify_schedule_event(project_id, owner_id, NotificationEventTypes.schedule_disabled, schedule,
                              extra={"reason": INVALID_CRON_NOTICE})


def _dispatch_project(project_id: int, entity_types: list[str], room: int) -> int:
    """Claim and start due rows of one project, at most `room`; return how many runs started.

    The cap counts started runs; a row whose claim is lost or whose active run blocks it uses no room.
    """
    # Imported at call time: the tick loads without the run writers' model graph
    from ..utils.schedule_runs import record_skipped_run
    started = 0
    with db.get_session(project_id) as session:
        # One database clock per pass: the due query, the claim and the sweeps all use it, so replicas agree
        now = session.execute(select(func.now())).scalar()
        # Plain values, read once: a commit expires ORM rows, and a reloaded next_run that another
        # replica already moved would let this claim match and start the schedule twice
        due = [
            (row.id, row.entity_type, row.cron, row.timezone, row.next_run, row.expires_at, row.name, row.created_by)
            for row in select_due_schedules(session, entity_types, room)
        ]
        for schedule_id, entity_type, cron, timezone, seen_next_run, expires_at, name, owner_id in due:
            try:
                if expires_at is not None and expires_at <= now:  # past its stop date
                    _disable_schedule(session, project_id, schedule_id, owner_id, name, "expired")
                    continue
                try:
                    next_run = compute_next_run(cron, timezone, now)
                except (ValueError, KeyError, ZoneInfoNotFoundError):  # a bad row is switched off, never retried
                    _disable_schedule(session, project_id, schedule_id, owner_id, name, INVALID_CRON_REASON)
                    continue
                if not claim_schedule(session, schedule_id, seen_next_run, next_run):
                    session.rollback()
                    continue  # another replica took this due time
                run_id = insert_cron_run(session, schedule_id, entity_type)
                session.commit()  # the claim stays even when an active run blocks this one
                if run_id is None:  # the overlap is recorded, not dropped
                    try:
                        record_skipped_run(session, schedule_id, SKIPPED_REASON)
                        session.commit()
                    except Exception as exc:  # noqa: BLE001 -- the claim stays; the other due rows go on
                        session.rollback()
                        log.exception("entity_schedules_check: skipped run not recorded: project_id=%s "
                                      "schedule_id=%s exc=%r", project_id, schedule_id, exc)
                    continue
                if start_schedule_run(entity_type, project_id, schedule_id, run_id):
                    started += 1
                else:  # a running run that never starts would block the schedule for good
                    fail_run(session, run_id, START_FAILED)
                    session.commit()
            except Exception as exc:  # noqa: BLE001 -- one bad row must not stop the tick
                session.rollback()
                log.exception(
                    "entity_schedules_check: skipped schedule: project_id=%s schedule_id=%s exc=%r",
                    project_id, schedule_id, exc,
                )
    return started


def _run_tick(self) -> None:
    """One tick of the schedule steps; `self` is the plugin Module, which pylon binds to each RPC method."""
    # Stopping work is never what maintenance mode holds back, so the sweep runs before that check
    # Imported at call time: the tick loads without the governance model graph
    from ..utils.governance import governance_lifecycle_active
    if governance_lifecycle_active(self):
        try:
            from ..utils.admission import enforce_run_deadlines
            enforce_run_deadlines(self)
        except Exception as exc:  # noqa: BLE001 -- a failed sweep must not stop the tick
            log.exception("entity_schedules_check: run deadline sweep failed: exc=%r", exc)
    if is_maintenance_active():
        log.info("entity_schedules_check: maintenance mode active, skipping tick")
        return
    settings = this.module.descriptor.config.get("scheduler", {}).get("schedules", {})
    cap = settings.get("dispatch_cap", DEFAULT_DISPATCH_CAP)
    # Only types with a starter are claimed; rows of a type wait while its flag is off
    flags = {"agent": "agent_scheduling_enabled", "toolkit_index": "toolkit_index_scheduling_enabled"}
    entity_types = [kind for kind in RUN_STARTERS if kind not in flags or settings.get(flags[kind], True)]
    tick_started, dispatched = time.monotonic(), 0
    yield_to_hub = make_yield_to_hub(self.context.web_runtime)
    try:
        project_ids = [
            project["id"] for project in rpc_tools.RpcMixin().rpc.timeout(3).project_list(
                filter_={"create_success": True}
            )
        ]
    except Exception as exc:  # noqa: BLE001 -- a failed project list ends this tick quietly
        log.exception("entity_schedules_check: failed to enumerate projects: exc=%r", exc)
        return
    # Start at another project each tick, so the dispatch cap never starves the same ones
    global _tick_counter  # pylint: disable=W0603
    if project_ids:
        offset = _tick_counter % len(project_ids)
        project_ids = project_ids[offset:] + project_ids[:offset]
    _tick_counter += 1
    # Before the claims, so a schedule blocked by a dead run starts again this minute
    due_projects = _sweep_stale_runs(project_ids, _stale_minutes(settings), yield_to_hub, entity_types)
    for project_id in due_projects:
        if not entity_types or dispatched >= cap:
            break
        yield_to_hub()
        end_ambient_transaction()  # a long tick must not hold the scheduler thread's transaction open
        try:
            dispatched += _dispatch_project(project_id, entity_types, cap - dispatched)
        except Exception as exc:  # noqa: BLE001 -- one bad project must not stop the tick
            log.exception("entity_schedules_check: skipped project: project_id=%s exc=%r", project_id, exc)
    log.info("entity_schedules_check: started=%s duration=%.3fs", dispatched, time.monotonic() - tick_started)


def _guarded_tick(module) -> None:
    """One tick unless the previous one still runs; `module` is the plugin Module pylon binds as `self`."""
    if not _tick_lock.acquire(blocking=False):
        log.warning("entity_schedules_check: previous tick still running, skipping this one")
        return
    try:
        _run_tick(module)
    finally:
        _tick_lock.release()


class RPC:
    """RPC of the schedule tick."""

    @web.rpc("entity_schedules_check")
    def entity_schedules_check(self, **kwargs):  # pylint: disable=W0613
        """Called by the scheduling plugin every minute; a tick that finds the previous one running ends at once.

        Governed platforms also stop the runs this process tracks that must not go on (``enforce_run_deadlines``).
        Known gap: the map of tracked runs is in memory, so after a Main restart a running mandate run is no longer
        stopped by Main (#6947).
        """
        _guarded_tick(self)

    # The old name stays: scheduler rows stored before the generic tick still call it. A second method,
    # so each name has its own registration whatever web.rpc stores on a function. Pylon binds `self` to the
    # plugin Module, not to this class, so the method calls the module function and never a sibling method
    @web.rpc("pipelines_check_scheduling", "check_pipeline_scheduling")
    def pipelines_check_scheduling(self, **kwargs):  # pylint: disable=W0613
        """The tick under its old name."""
        _guarded_tick(self)
