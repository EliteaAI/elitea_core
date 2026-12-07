"""Run status and schedule disable writers of the schedule runs (EL-7011)."""
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from pylon.core.tools import log
from sqlalchemy import and_, case, func, or_, select, update
from tools import db

from ..models.entity_schedule import ACTIVE_STATUSES, REFUSAL_STREAK, RUN_FORM, EntitySchedule, EntityScheduleRun
from .error_text import FAILED_REASON, GENERIC_FAILED_REASON, hide_locations, is_technical, last_exception_line, readable_reason, without_markup
from .schedule_claim import (
    RUN_TRIGGERS, TEXT_LIMIT, append_run_events, fail_run, finished_event, lock_project_runs, run_event,
)
from .schedule_timing import DEFAULT_WEBHOOK_MAX_WAITING, WEBHOOK_LIMIT_CEILING, at_least_one

STALE_REASON = 'the run did not finish in time'
EXPIRED_REASON = 'approval expired'
EXPIRE_BATCH = 100
NAME_LIMIT = 100  # a step or toolkit name in a run reason, shown to the owner
MORE_RESERVE = len(' (+999 more)')
PAUSE_LIST_LIMIT = 50  # tools named in one pause line; the rest are counted. lean: raise it when a real run shows more
APPROVE_ALL_TEXT = 'Approved; this run asks no more approvals'
APPROVE_ALL_KEY = 'approve_all'  # the flag in the `form` column of the run row; the decision event is for display only
PAUSE_REASON = 'the run needs a human answer'
CHILD_PAUSE_REASON = 'a step inside a parallel branch needs an answer, and a scheduled run cannot give it'
# The notice of each final status a notice follows; skipped and blocked runs send none (R4.3)
NOTICE_EVENTS = {'failed': 'schedule_run_failed', 'success': 'schedule_run_succeeded'}
DEFAULT_APPROVAL_WAIT_HOURS = 24
MAX_APPROVAL_WAIT_HOURS = 720
REJECT_REASON = 'rejected'
TOO_MANY_WAITING = 'too many runs waiting for approval'
SIGN_IN_REASON = "the toolkit '{}' needs a sign-in and this schedule does not ask the owner"
WEBHOOK_SIGN_IN_REASON = "the toolkit '{}' needs a sign-in and a webhook cannot wait for one; use a saved login"
# The owner's answer on a sign-in pause: `authorize` goes on, `skip` ends the run
SIGN_IN_ACTIONS = {'authorize': 'approve', 'skip': 'reject'}
# The HITL actions of a decision: `reject` ends a waiting run, the others let it go on (R2.1, R2.2)
DECISION_ACTIONS = ('approve', 'edit', 'answer', 'block_with_comment', 'reject')
# A schedule pauses itself at this many governance refusals in a row (#7254); an admitted start or a resume ends a streak
REFUSAL_PAUSE_AFTER = 3
# Platform-side outage codes: they neither count nor end a streak (#7254 review M1). A missing sign-in or app is a
# lasting condition a person fixes, so it counts
OUTAGE_REFUSALS = frozenset({
    'DEPENDENCY_UNAVAILABLE', 'AUDIT_UNAVAILABLE', 'WORKER_CAPABILITY_UNAVAILABLE', 'INTERNAL_TOKEN_UNAVAILABLE',
    'STORE_UNAVAILABLE',
})
GOVERNANCE_REFUSED = 'governance_refused'
PAUSED_AFTER_REFUSALS = '{count} runs in a row were refused ({reason}). Fix the cause and resume it.'
# A webhook that cannot start shares the same streak (#7454)
PRERUN_REFUSED = 'prerun_refused'
# The streak is shared with governance refusals, so the text names both causes
PAUSED_AFTER_PRERUN = '{count} runs in a row could not start or were refused (last: {reason}). Fix it and resume.'


# One refusal text for the REST route and the chat: the decider is the schedule owner at the start of the run
DECISION_REFUSED = 'Only the owner of this schedule can approve or reject this run'


class ScheduleDecisionForbidden(Exception):
    """The caller of an approve or reject is not the decider of the run (`run_decider_id`); an admin included."""


class ScheduleDecisionInvalid(Exception):
    """An action of an approve or reject is empty or unknown."""


class ScheduleRunNotWaiting(Exception):
    """The run of an approve or reject is not waiting for approval (R2.4)."""


class ScheduleApproveAllForbidden(Exception):
    """"Approve all" was asked by someone but the person the run acts for."""


class ScheduleApproveAllWebhook(Exception):
    """"Approve all" was asked on a run of a webhook: nobody is at hand to own the choice for a delivery."""


class ScheduleApproveAllOff(Exception):
    """"Approve all" was asked while the project does not allow "Run without asking"."""


def approval_wait_hours() -> int:
    """The configured wait of a paused run; a missing, 0, negative or over-720 value is bounded here, as config.yml skips the admin schema."""
    from tools import this  # late: the writers load without the plugin handle
    section = this.module.descriptor.config.get('scheduler', {}).get('schedules', {})
    return at_least_one(section, 'approval_wait_hours', DEFAULT_APPROVAL_WAIT_HOURS, MAX_APPROVAL_WAIT_HOURS)


def webhook_waiting_limit() -> int:
    """The waiting bound of one webhook (#7400), read like `approval_wait_hours`."""
    from tools import this  # late: the writers load without the plugin handle
    section = this.module.descriptor.config.get('scheduler', {}).get('schedules', {})
    return at_least_one(section, 'webhook_max_waiting_runs', DEFAULT_WEBHOOK_MAX_WAITING, WEBHOOK_LIMIT_CEILING)


def has_waiting_runs(project_id: int) -> bool:
    """True when the project has a run that waits for approval; its checkpoint must outlive the cleanup."""
    with db.get_session(project_id) as session:
        return session.scalar(
            select(EntityScheduleRun.id).where(EntityScheduleRun.status == 'waiting_for_approval').limit(1)
        ) is not None


def delete_run_checkpoints(project_id: int, conversation_id: int | None) -> None:
    """Drop the checkpoints of the conversation of a run that ended while it waited; a failure is logged.

    A rejected or expired run is never resumed, so its paused state would stay until the age cleanup.
    """
    if not conversation_id:
        return
    try:
        # Imported here: the writers above load without the chat models and the vector store helper
        from tools import this

        from ..models.conversation import Conversation
        from ..models.message_group import ConversationMessageGroup
        from .vectorstore import get_pgvector_connection_string
        with db.get_session(project_id) as session:
            thread_ids = {str(uuid) for (uuid,) in session.query(Conversation.uuid).filter(
                Conversation.id == conversation_id)}
            thread_ids.update(
                meta['thread_id'] for (meta,) in session.query(ConversationMessageGroup.meta).filter(
                    ConversationMessageGroup.conversation_id == conversation_id,
                    ConversationMessageGroup.meta.isnot(None))
                if isinstance(meta, dict) and meta.get('thread_id')
            )
        this.module.event_node.emit('indexer_delete_checkpoint', {
            'thread_ids': list(thread_ids), 'pgvector_connstr': get_pgvector_connection_string(project_id, default_on_hidden_failure=True),
        })
    except Exception:  # noqa: BLE001 -- the run already ended; the age cleanup removes the checkpoints later
        log.exception('Schedule run: cannot delete the checkpoints of conversation %s', conversation_id)


def record_run_events(project_id: int, run_id: int, *events: dict, **columns) -> None:
    """Add events, and set `columns`, on one run in its own transaction; a failure is logged, the run goes on."""
    try:
        with db.get_session(project_id) as session:
            append_run_events(session, run_id, *events, **columns)
            session.commit()
    except Exception:  # noqa: BLE001 -- the log is a view of the run; it must never stop the run
        log.exception('Schedule run %s: cannot write the run log', run_id)


def fail_schedule_run(project_id: int, run_id: int, reason: str) -> None:
    """Close a running run as failed with `reason` and copy the status to its schedule; one transaction."""
    with db.get_session(project_id) as session:
        fail_run(session, run_id, reason)
        session.commit()


def disable_schedule(project_id: int, schedule_id: int, reason: str) -> None:
    """Switch one schedule off with `disabled_reason`; other schedules stay as they are."""
    with db.get_session(project_id) as session:
        session.execute(
            update(EntitySchedule)
            .where(EntitySchedule.id == schedule_id)
            .values(enabled=False, disabled_reason=reason, next_run=None)
        )
        session.commit()


def disable_by_credential(project_id: int, owner_id: int, credential_uuid: str, reason: str,
                          credential: str | None = None, private: bool = False, also_id: int | None = None) -> list:
    """Switch off the owner's enabled triggers whose `credential_refs` hold the credential; one notice for all."""
    from ..models.enums.all import NotificationEventTypes as Types  # late, as in count_refusal
    from .schedule_notifications import notify_schedule_event
    with db.get_session(project_id) as session:
        rows = session.execute(
            update(EntitySchedule)
            # `also_id`: the trigger whose run found it, even with refs not written yet (saved before #7401)
            .where(EntitySchedule.created_by == owner_id, EntitySchedule.enabled.is_(True),
                   or_(EntitySchedule.credential_refs.contains([str(credential_uuid)]),
                       EntitySchedule.id == also_id))
            .values(enabled=False, disabled_reason=reason, next_run=None)
            .returning(EntitySchedule.id, EntitySchedule.name, EntitySchedule.trigger_kind)
        ).all()
        session.commit()
    if rows:
        first = SimpleNamespace(id=rows[0].id, name=rows[0].name, trigger_kind=rows[0].trigger_kind)
        notify_schedule_event(project_id, owner_id, Types.schedule_credential_expired, first, extra={
            'credential': credential, 'private': private, 'more': len(rows) - 1,
            'schedule_ids': [row.id for row in rows]})
    return rows


def count_refusal(project_id: int, schedule, run_id: int, reason: str, code: str | None = None,
                  disabled_reason: str = GOVERNANCE_REFUSED, text: str = PAUSED_AFTER_REFUSALS) -> None:
    """One more governance refusal of a run of `schedule` (#7254), Run now and Test run included. The
    `REFUSAL_PAUSE_AFTER`-th in a row pauses a schedule that is on (`governance_refused`) in the same transaction
    and tells the owner once. An outage `code` (`OUTAGE_REFUSALS`) is not counted and leaves the streak as it is.
    A failure is logged: the refused run stays refused."""
    if code in OUTAGE_REFUSALS:
        return
    # Imported here, as in run_prerun_check: the notice helper pulls the event manager into every importer
    from ..models.enums.all import NotificationEventTypes as Types
    from .schedule_notifications import notify_schedule_event
    paused = False
    try:
        # one statement (#7294 P-08): every SET reads the row as it was, so the pause takes a schedule that is on at
        # the REFUSAL_PAUSE_AFTER-th refusal; a schedule already off (by hand, expired) keeps its reason
        streak = func.coalesce(REFUSAL_STREAK, 0) + 1
        pause = and_(streak == REFUSAL_PAUSE_AFTER, EntitySchedule.enabled.is_(True))
        with db.get_session(project_id) as session:
            row = session.execute(
                update(EntitySchedule).where(EntitySchedule.id == schedule.id)
                .values({REFUSAL_STREAK: streak,
                         EntitySchedule.enabled: case((pause, False), else_=EntitySchedule.enabled),
                         EntitySchedule.disabled_reason: case((pause, disabled_reason),
                                                              else_=EntitySchedule.disabled_reason),
                         EntitySchedule.next_run: case((pause, None), else_=EntitySchedule.next_run)})
                .returning(REFUSAL_STREAK, EntitySchedule.enabled, EntitySchedule.disabled_reason)
            ).one_or_none()
            session.commit()
        # the streak reaches REFUSAL_PAUSE_AFTER once until it ends (an admitted start or a resume sets it to 0), so at
        # exactly that count an off schedule with this reason was paused by this statement
        paused = row is not None and row[0] == REFUSAL_PAUSE_AFTER and row[1] is False \
            and row[2] == disabled_reason
    except Exception:  # noqa: BLE001 -- the run is already refused and ended; only the streak is lost
        log.exception('Schedule %s: cannot count the governance refusal of run %s', schedule.id, run_id)
        return
    if paused:
        notice = text.format(count=REFUSAL_PAUSE_AFTER, reason=reason.rstrip('.'))  # one full stop
        run = SimpleNamespace(id=run_id, reason=notice, conversation_id=None)
        notify_schedule_event(project_id, schedule.created_by, Types.schedule_disabled, schedule, run)


def end_refusal_streak(project_id: int, schedule_id: int) -> None:
    """An admitted governed start ends a refusal streak (#7254); writes only a streak there is. A failure is logged."""
    try:
        with db.get_session(project_id) as session:
            session.execute(update(EntitySchedule)
                            .where(EntitySchedule.id == schedule_id, REFUSAL_STREAK > 0)
                            .values({REFUSAL_STREAK: 0}))
            session.commit()
    except Exception:  # noqa: BLE001 -- the run goes on; the next refusal counts from the old streak
        log.exception('Schedule %s: cannot end the refusal streak', schedule_id)


REASON_MAX_LENGTH = 300


def run_failure_reason(error) -> str:
    """The stored reason of a failed run: one short plain sentence. An engineer's text (exception class, stack, path) becomes the generic sentence."""
    if not error or not str(error).strip():
        return FAILED_REASON
    if is_technical(error):
        log.warning('A schedule run failed with a technical error: %r', last_exception_line(error))
        return GENERIC_FAILED_REASON
    reason = f'{FAILED_REASON}: {hide_locations(without_markup(readable_reason(last_exception_line(error))))}'
    if len(reason) > REASON_MAX_LENGTH:
        reason = reason[:REASON_MAX_LENGTH - 3] + '...'
    return reason


def run_owner_id(session, run, owners=None) -> int | None:
    """The owner of a run: the caller of a Test Run, else the owner of its schedule; None when the schedule is gone.

    `owners` (from `schedule_owner_ids`) holds the live owners already read for a whole list of runs: with it the
    function runs no query.
    """
    if run.schedule_id is None:
        return run.requested_by
    if owners is not None:
        return owners.get(run.schedule_id)
    return session.scalar(select(EntitySchedule.created_by).where(EntitySchedule.id == run.schedule_id))


def started_owner_id(run) -> int | None:
    """The `owner_id` of the start line of the run log; None when the line or the id is missing or not an integer."""
    started = next((event for event in run.events or []
                    if isinstance(event, dict) and event.get('kind') == 'started'), None)
    owner_id = (started or {}).get('owner_id')
    return owner_id if isinstance(owner_id, int) and not isinstance(owner_id, bool) else None


def _owner_at_start(session, run, owners=None) -> int | None:
    """The schedule owner when the run started: `owner_id` of the start line of the run log, else the live owner.

    A run with no such line (made before it was written, or when the log write failed) falls back to the live owner.
    """
    owner_id = started_owner_id(run)
    return owner_id if owner_id is not None else run_owner_id(session, run, owners)


def run_actor_id(session, run) -> int | None:
    """The user a run acts as: the person who pressed Run now or Test run, else the owner it had at its start.

    An admin who runs another user's schedule now acts as the admin, never as the owner. After a Change owner a
    waiting cron or webhook run keeps acting as the owner it started under; new runs act as the new owner.
    The actor is who the run uses credentials of; `run_decider_id` is who answers its pause.
    """
    if run.trigger in ('manual', 'test') and run.requested_by is not None:
        return run.requested_by
    return _owner_at_start(session, run)


def run_decider_id(session, run, owners=None) -> int | None:
    """The user who approves, rejects or signs in for a run: the schedule owner at the start of the run.

    A Change owner moves later runs to the new owner; a run that waits stays with the owner it started under, the
    start line of the run log keeps that id. A run with no such line (made before it was written, or when the log
    write failed) falls back to the live owner. A Test Run has no schedule: its starter decides it.
    An admin's Run now acts as the admin (`run_actor_id`) and is still decided by the owner.
    `owners` is the result of `schedule_owner_ids` for a list of runs; with it the call runs no query.
    """
    if run.schedule_id is None:
        return run.requested_by
    return _owner_at_start(session, run, owners)


def schedules_needing_owner(runs) -> set[int]:
    """The schedule ids of the runs that have no usable start line: only these need a live owner (no query)."""
    return {run.schedule_id for run in runs if run.schedule_id is not None and started_owner_id(run) is None}


def schedule_owner_ids(session, schedule_ids) -> dict[int, int | None]:
    """The live owners of the schedules, keyed by schedule id, in one query; a schedule that is gone has no key.

    Pass the result to `run_decider_id` as `owners`, with the ids of `schedules_needing_owner`.
    """
    return dict(session.execute(
        select(EntitySchedule.id, EntitySchedule.created_by).where(EntitySchedule.id.in_(schedule_ids))
    ).all())


def schedule_run_actor_id(project_id: int, run_id: int) -> int | None:
    """The user a run acts as (`run_actor_id`), read in its own session; None when the run is gone."""
    with db.get_session(project_id) as session:
        run = session.get(EntityScheduleRun, run_id)
        return run_actor_id(session, run) if run is not None else None


def is_webhook_run(session, run) -> bool:
    """True for a run of a webhook row, a sample run included; the trigger kind is the one `_sign_in_policy` reads."""
    if run.schedule_id is None:
        return False
    return session.scalar(select(EntitySchedule.trigger_kind).where(EntitySchedule.id == run.schedule_id)) == 'webhook'


def check_approve_all(project_id: int, is_actor: bool, is_webhook: bool = False) -> None:
    """Refuse "approve all" unless the caller is the actor of a run that is not a webhook run and the project allows
    "Run without asking".

    Raises `ScheduleApproveAllForbidden`, then `ScheduleApproveAllWebhook`, then `ScheduleApproveAllOff`. The setting is
    read at each call: an admin may switch it off while the run waits. It takes no session, because the settings store
    opens its own connection.
    """
    # Late: the settings store stays off every other run writer
    from .schedule_settings import is_run_without_asking_allowed
    if not is_actor:
        raise ScheduleApproveAllForbidden()
    if is_webhook:
        raise ScheduleApproveAllWebhook()
    if not is_run_without_asking_allowed(project_id):
        raise ScheduleApproveAllOff()


def can_approve_all(session, project_id: int, run, caller_id: int) -> bool:
    """True when the caller may choose "approve all" now: the run waits, the caller decides it and
    `check_approve_all` passes. The decider and the actor are two users for an admin's Run now, so nobody has the choice."""
    if run.status != 'waiting_for_approval' or run_decider_id(session, run) != caller_id:
        return False
    try:
        check_approve_all(project_id, run_actor_id(session, run) == caller_id, is_webhook_run(session, run))
    except (ScheduleApproveAllForbidden, ScheduleApproveAllWebhook, ScheduleApproveAllOff):
        return False
    return True


def _own_conversation(conversation_id: int | None, author_id: int | None) -> list:
    """Conditions that tie a chat hook to its own run: the run is linked to this conversation, or has none yet
    and the chat author owns the schedule. The run id comes from conversation meta, which a client can write.

    The linked conversation is the proof, so a change of the schedule owner does not cut off a running run.
    No author (a server-side caller such as the stale sweep) adds no condition.
    """
    if author_id is None:
        return []
    unlinked = and_(
        EntityScheduleRun.conversation_id.is_(None),
        or_(
            EntityScheduleRun.schedule_id.in_(select(EntitySchedule.id).where(EntitySchedule.created_by == author_id)),
            and_(EntityScheduleRun.schedule_id.is_(None), EntityScheduleRun.requested_by == author_id),
        ),
    )
    if conversation_id is None:
        return [unlinked]
    return [or_(EntityScheduleRun.conversation_id == conversation_id, unlinked)]


def finish_schedule_run(project_id: int, run_id: int, status: str, reason: str | None = None,
                        conversation_id: int | None = None, expected_status: str = 'running',
                        notice: bool = True, author_id: int | None = None) -> bool:
    """End a run in `expected_status` as `success` or `failed`, copy it to its schedule and tell the owner.

    A chat hook passes `author_id`: the run then ends only for the conversation of its own owner.
    False, with nothing changed or sent, when the run is not in `expected_status` any more.
    """
    condition = and_(EntityScheduleRun.id == run_id, *_own_conversation(conversation_id, author_id))
    with db.get_session(project_id) as session:
        ended = _end_runs(session, condition, status, reason, conversation_id, expected_status)
        session.commit()
        if notice:
            _announce(project_id, session, ended)
    return bool(ended)


def pause_schedule_run(project_id: int, run_id: int, interrupt: dict, conversation_id: int | None = None,
                       author_id: int | None = None) -> None:
    """A sensitive-tool or sign-in pause makes a running run wait for the owner; any other pause fails it.

    A schedule that does not ask the owner, and any webhook, fails on a sign-in at once. `conversation_id` and
    `author_id` of the paused chat tie the pause to its own run (see `_own_conversation`).
    """
    # The worker sends the same pause under both keys; the plural list is the whole pause, so read it alone
    interrupts = interrupt.get('hitl_interrupts') or [interrupt.get('hitl_interrupt') or {}]
    sensitive = [item for item in interrupts if item.get('guardrail_type') == 'sensitive_tool']
    sign_in = None if sensitive else next((item for item in (interrupt, *interrupts) if _is_sign_in(item)), None)
    if sign_in is not None:
        rule, kind = _sign_in_policy(project_id, run_id)
        state, saved_reason = _recheck_saved_login(project_id, run_id, sign_in)
        # A revoked saved login fails the run under any rule: no sign-in on this run can renew the saved one
        if state == 'expired' or (state and (rule == 'run_without_asking' or kind == 'webhook')):
            finish_schedule_run(project_id, run_id, 'failed', saved_reason, conversation_id, author_id=author_id)
            return
        if rule == 'run_without_asking' or kind == 'webhook':
            name = str(sign_in.get('toolkit_name') or '?')[:NAME_LIMIT]
            reason = WEBHOOK_SIGN_IN_REASON if kind == 'webhook' else SIGN_IN_REASON
            finish_schedule_run(project_id, run_id, 'failed', reason.format(name), conversation_id,
                                author_id=author_id)
            return
    waiting = sensitive or sign_in
    if waiting is None:
        finish_schedule_run(project_id, run_id, 'failed', _human_step_reason(interrupt, interrupts),
                            conversation_id, author_id=author_id)
        return
    event = _paused_event(sensitive) if sensitive else _sign_in_event(sign_in)
    _park_run(project_id, run_id, event, _own_conversation(conversation_id, author_id))


def _park_run(project_id: int, run_id: int, event: dict, conditions: list) -> bool:
    """Make a running run wait for the owner, log `event` and send the one notice; False when it was not running."""
    with db.get_session(project_id) as session:
        return _park_in_session(project_id, session, run_id, event, conditions)


def _park_in_session(project_id: int, session, run_id: int, event: dict, conditions: list) -> bool:
    """The work of `_park_run` on a session the caller opened."""
    # Late import, as in _announce
    from .schedule_notifications import notify_schedule_event
    if _over_waiting_cap(project_id, session, run_id):
        session.rollback()
        finish_schedule_run(project_id, run_id, 'failed', TOO_MANY_WAITING)  # the failed notice tells the owner
        return False
    hours = approval_wait_hours()
    paused = session.execute(
        update(EntityScheduleRun)
        .where(EntityScheduleRun.id == run_id, EntityScheduleRun.status == 'running', *conditions)
        # resumed_at is cleared, so a stale fan-out decision of an earlier pause never matches this one
        .values(status='waiting_for_approval', resumed_at=None,
                approval_expires_at=datetime.now(UTC) + timedelta(hours=hours))
    ).rowcount
    if paused:
        _copy_status(session, run_id, 'waiting_for_approval')  # the list shows the wait
        # The window goes into the log: the expired notice names it even after the setting changes
        append_run_events(session, run_id, {**event, 'wait_hours': hours})
    session.commit()
    if not paused:  # a run that is not running stays as it is, with no notice
        return False
    try:
        run = session.get(EntityScheduleRun, run_id)
        if run.schedule_id is None:  # a Test Run has no schedule page to link a notice to
            return True
        schedule = session.get(EntitySchedule, run.schedule_id)
        # The notice goes to who must answer: an admin's Run now acts as the admin, and the owner still decides it
        recipient = run_decider_id(session, run) or schedule.created_by
        notify_schedule_event(project_id, recipient, 'schedule_approval_needed', schedule, run)
    except Exception:  # noqa: BLE001 -- the pause is committed; a lost notice must not undo it
        log.exception('Schedule run %s: cannot send the approval notice', run_id)
    return True


def _over_waiting_cap(project_id: int, session, run_id: int) -> bool:
    """True when a webhook run would pass the waiting bound of its row (#7400); the project lock holds until the commit.

    A run that was approved once (`resumed_at` is set; a pause clears it and an approve sets it) is already admitted:
    its later pauses are not counted again, and only the expiry re-arms.
    """
    run = session.get(EntityScheduleRun, run_id)
    if run is None or run.schedule_id is None or run.trigger not in RUN_TRIGGERS or run.resumed_at is not None:
        return False
    schedule = session.get(EntitySchedule, run.schedule_id)
    if schedule is None or schedule.trigger_kind != 'webhook':  # cron schedules are never bounded here
        return False
    lock_project_runs(session, project_id)
    waiting = session.scalar(select(func.count()).select_from(EntityScheduleRun).where(
        EntityScheduleRun.schedule_id == run.schedule_id, EntityScheduleRun.status == 'waiting_for_approval'))
    return waiting >= webhook_waiting_limit()


def park_for_credentials(project_id: int, run_id: int, reason: str, toolkit: str | None = None,
                         credential: str | None = None) -> bool:
    """Make a run that cannot start for a missing credential wait for the owner, once.

    Only under "Pause and ask me", and only before the owner approved this run: after an approval the credential
    is still missing, and the run fails with the reason. The run has no conversation; the owner decides it
    through the run decision route. True when the run now waits. The event names the toolkit and the credential
    title when known, so a client can show what to add; never a secret.
    """
    with db.get_session(project_id) as session:
        run = session.get(EntityScheduleRun, run_id)
        if run is None or run.resumed_at is not None:
            return False
        if _approval_rule(project_id, run_id, session) != 'pause_and_ask':
            return False
        return _park_in_session(project_id, session, run_id, run_event(
            'paused', f'Paused for approval: {reason}. Add the credentials, then approve', 'warning',
            need='credential', toolkit=toolkit and str(toolkit)[:NAME_LIMIT],
            credential=credential and str(credential)[:NAME_LIMIT]), [])


def _recheck_saved_login(project_id: int, run_id: int, sign_in: dict) -> tuple[str | None, str]:
    """The saved-login recheck of the toolkit that asked to sign in; (None, '') when it has none or on an error."""
    from .schedule_prerun import recheck_rejected_login  # late: the pre-run module imports this one
    try:
        with db.get_session(project_id) as session:
            run = session.get(EntityScheduleRun, run_id)
            schedule = session.get(EntitySchedule, run.schedule_id) if run and run.schedule_id else None
            if schedule is None or schedule.entity_type == 'toolkit_index':
                return None, ''
            version_id = run.version_id or schedule.version_id
            owner = SimpleNamespace(id=schedule.id, application_id=schedule.application_id,
                                    created_by=schedule.created_by)
        return recheck_rejected_login(project_id, owner, version_id, sign_in)
    except Exception:  # noqa: BLE001 -- the run then fails or waits as before
        log.exception('Schedule run %s: the saved login was not rechecked', run_id)
        return None, ''


def _is_sign_in(item: dict) -> bool:
    """True for the flat request of a toolkit that needs the owner to sign in."""
    return item.get('guardrail_type') == 'mcp_auth' or item.get('type') == 'mcp_authorization_required'


def _approval_rule(project_id: int, run_id: int, session=None) -> str | None:
    """The approval rule of the schedule the run belongs to; reads in `session` when the caller has one."""
    # A Test Run has no schedule: its rule is the one in the stored form
    query = (select(func.coalesce(EntitySchedule.approval_rule, RUN_FORM['approval_rule'].astext))
             .select_from(EntityScheduleRun)
             .outerjoin(EntitySchedule, EntityScheduleRun.schedule_id == EntitySchedule.id)
             .where(EntityScheduleRun.id == run_id))
    if session is not None:
        return session.scalar(query)
    with db.get_session(project_id) as own:
        return own.scalar(query)


def _sign_in_policy(project_id: int, run_id: int) -> tuple[str | None, str | None]:
    """The approval rule and trigger kind of the run's schedule, in one read; a Test Run has no kind."""
    query = (select(func.coalesce(EntitySchedule.approval_rule, RUN_FORM['approval_rule'].astext),
                    EntitySchedule.trigger_kind)
             .select_from(EntityScheduleRun)
             .outerjoin(EntitySchedule, EntityScheduleRun.schedule_id == EntitySchedule.id)
             .where(EntityScheduleRun.id == run_id))
    with db.get_session(project_id) as session:
        row = session.execute(query).one_or_none()
    return (row[0], row[1]) if row is not None else (None, None)


def _copy_status(session, run_id: int, status: str) -> None:
    """Copy a run status that is not an end to its schedule, so the Schedules list follows the run (R1.6)."""
    schedule_id = select(EntityScheduleRun.schedule_id).where(EntityScheduleRun.id == run_id).scalar_subquery()
    session.execute(update(EntitySchedule).where(EntitySchedule.id == schedule_id).values(last_run_status=status))


def _tool_names(items: list[dict], toolkit_key: str, tool_key: str) -> list[dict]:
    """The distinct `{toolkit, tool}` of `items`, names only: a tool argument never gets here."""
    names = dict.fromkeys((str(item.get(toolkit_key) or '?')[:NAME_LIMIT], str(item.get(tool_key) or '?')[:NAME_LIMIT])
                          for item in items)
    return [{'toolkit': toolkit, 'tool': tool} for toolkit, tool in names]


def _pause_text(prefix: str, tools: list[dict]) -> str:
    """`prefix` and `toolkit · tool` for each tool; the tools over `PAUSE_LIST_LIMIT`, or over the room the event text has, are counted."""
    labels = []
    for item in tools[:PAUSE_LIST_LIMIT]:
        shown = ', '.join([*labels, f"{item['toolkit']} · {item['tool']}"])
        if len(prefix) + len(shown) + MORE_RESERVE > TEXT_LIMIT:
            break
        labels.append(f"{item['toolkit']} · {item['tool']}")
    rest = len(tools) - len(labels)
    return prefix + ', '.join(labels) + (f' (+{rest} more)' if rest else '')


def _paused_event(items: list[dict]) -> dict:
    """The pause line of the run log: every tool of the pause by toolkit and tool name, never the arguments."""
    tools = _tool_names(items, 'toolkit_name', 'tool_name')
    return run_event('paused', _pause_text('Paused for approval: ', tools), 'warning',
                     toolkit=tools[0]['toolkit'], tool=tools[0]['tool'], tools=tools[:PAUSE_LIST_LIMIT])


def _sign_in_event(item: dict) -> dict:
    """The pause line for a sign-in: the toolkit only, never a URL or a token."""
    toolkit = str(item.get('toolkit_name') or '?')[:NAME_LIMIT]
    return run_event('paused', f'Paused for approval: a sign-in is needed for {toolkit}', 'warning', need='sign_in',
                     toolkit=toolkit)


def _human_step_reason(interrupt: dict, interrupts: list[dict]) -> str:
    """`PAUSE_REASON` plus the toolkit or step the pause names; the toolkit first, as an MCP sign-in node says little (R2.4)."""
    for key, label in (('toolkit_name', 'toolkit'), ('node_name', 'step')):
        name = next((item[key] for item in (interrupt, *interrupts) if item.get(key)), None)
        if name:
            return f"{PAUSE_REASON} ({label} '{str(name)[:NAME_LIMIT]}')"
    return PAUSE_REASON


def check_schedule_decision(project_id: int, run_id: int, caller_id: int, actions: list,
                            fan_out: bool = False, sign_in: bool = False, conversation_id: int | None = None,
                            approve_all: bool = False) -> str | None:
    """Check the decision on a waiting run without changing it; `reject` or `approve`.

    Any `reject` in `actions` rejects. `ScheduleDecisionForbidden` for anyone but the decider of the run
    (`run_decider_id`), an admin included; the run still uses the credentials of the user it acts as
    (`run_actor_id`), which the caller of the resume picks. A chat passes its
    `conversation_id`, and the run must be linked to that chat, else `ScheduleRunNotWaiting`, because the run id in
    the conversation meta is written by the client. Then `ScheduleDecisionInvalid` for an empty or unknown action;
    then `ScheduleRunNotWaiting` when the run is not waiting. None when a fan-out child decides a run
    that an earlier decision of the same pause resumed: nothing to change. With `sign_in`, the actions are
    the sign-in answers (`authorize`, `skip`) and map to approve and reject.
    `approve_all` with an approve is checked last (`check_approve_all`): `ScheduleApproveAllForbidden`,
    `ScheduleApproveAllWebhook` or `ScheduleApproveAllOff`, and the run keeps waiting. A reject ignores it.
    """
    if sign_in:  # an unknown answer stays in the list, so the check below refuses it
        actions = [SIGN_IN_ACTIONS.get(action, action) for action in actions]
    with db.get_session(project_id) as session:
        run = session.get(EntityScheduleRun, run_id)
        if run is None or (conversation_id is not None and run.conversation_id != conversation_id):
            raise ScheduleRunNotWaiting(run_id)
        if run_decider_id(session, run) != caller_id:
            raise ScheduleDecisionForbidden(run_id)
        status, resumed_at = run.status, run.resumed_at
        is_actor = run_actor_id(session, run) == caller_id
        is_webhook = approve_all and is_webhook_run(session, run)
    if not actions or not all(action in DECISION_ACTIONS for action in actions):
        raise ScheduleDecisionInvalid(actions)
    if fan_out and status == 'running' and resumed_at is not None:
        return None
    if status != 'waiting_for_approval':
        raise ScheduleRunNotWaiting(run_id)
    if 'reject' in actions:
        return 'reject'
    if approve_all:
        check_approve_all(project_id, is_actor, is_webhook)
    return 'approve'


def apply_schedule_decision(project_id: int, run_id: int, decision: str, approve_all: bool = False) -> None:
    """Write a checked decision: `approve` sets the run running, `reject` fails it (R2.1, R2.2).

    `ScheduleRunNotWaiting` when another decision or the expiry changed the run since the check (R2.4).
    The run log gets the decision; only the decider passes the check, so that user is who decided.
    `approve_all` with an approve sets the flag `approves_all` reads, and is written into the decision event for the
    log: the run asks no more tool approvals.
    """
    conversation_id = None
    with db.get_session(project_id) as session:
        # The lock holds the run in waiting_for_approval until the commit, so the writes below always apply
        run = session.scalar(
            select(EntityScheduleRun)
            .where(EntityScheduleRun.id == run_id, EntityScheduleRun.status == 'waiting_for_approval')
            .with_for_update()
        )
        if run is None:
            raise ScheduleRunNotWaiting(run_id)
        approved = decision == 'approve'
        decider_id = run_decider_id(session, run)
        if approved and approve_all:
            event = run_event('decision', APPROVE_ALL_TEXT, 'info', action=decision, by=decider_id, approve_all=True)
        else:
            # A Test run has no schedule, so its starter decides it, not an owner
            who = 'the test run starter' if run.schedule_id is None else 'the schedule owner'
            event = run_event('decision', f"{'Approved' if approved else 'Rejected'} by {who}",
                              'info' if approved else 'warning', action=decision, by=decider_id)
        append_run_events(session, run_id, event)
        if approved and approve_all:
            _set_approve_all(session, run_id)
        if approved:
            session.execute(
                update(EntityScheduleRun).where(EntityScheduleRun.id == run_id)
                .values(status='running', resumed_at=func.now(), approval_expires_at=None)
            )
            _copy_status(session, run_id, 'running')  # the list shows the run again (R1.6)
        else:  # no notice: the decider made this end
            _end_runs(session, EntityScheduleRun.id == run_id, 'failed', REJECT_REASON, run.conversation_id,
                      expected_status='waiting_for_approval')
            conversation_id = run.conversation_id
        session.commit()
    delete_run_checkpoints(project_id, conversation_id)


def _set_approve_all(session, run_id: int) -> None:
    """Set the approve-all flag in the `form` of the run, next to what the form already holds; the caller holds the row lock."""
    table = EntityScheduleRun.__table__
    form = session.scalar(select(RUN_FORM).where(table.c.id == run_id)) or {}
    session.execute(update(table).where(table.c.id == run_id).values({RUN_FORM: {**form, APPROVE_ALL_KEY: True}}))


def approves_all(session, run_id: int) -> bool:
    """True when the owner approved all sensitive tools for the rest of this run, and the run is not over.

    The choice is a flag in the `form` column of the run row, set by `apply_schedule_decision`; the run log is capped at
    `EVENT_LIMIT` events and holds the choice for display only. It ends with the run: a Continue on the chat after the
    run ended gets the normal approval again. It takes the caller's session, because the continue flow holds one open.
    `form` is the column of the Test Run admin task; `_approval_rule` and the conversation list read it already.
    """
    row = session.execute(select(EntityScheduleRun.status, RUN_FORM).where(EntityScheduleRun.id == run_id)).first()
    if row is None or row[0] not in ACTIVE_STATUSES:
        return False
    return (row[1] or {}).get(APPROVE_ALL_KEY) is True


def is_running_in_conversation(session, run_id: int, conversation_id: int) -> bool:
    """True while the run is running and linked to this conversation, as an approved resume finds it."""
    status = session.scalar(select(EntityScheduleRun.status).where(
        EntityScheduleRun.id == run_id, EntityScheduleRun.conversation_id == conversation_id))
    return status == 'running'


def record_skipped_run(session, schedule_id: int, reason: str) -> int:
    """Insert a finished `skipped` cron run without a conversation; the run id.

    The status goes to the schedule only when no run is active. An active run still owns `last_run_status`, so the
    list and its Running filter keep showing it until it ends.
    """
    run = EntityScheduleRun(
        schedule_id=schedule_id, trigger='cron', status='skipped', reason=reason, finished_at=func.now(),
        events=[finished_event('skipped', reason)])
    session.add(run)
    session.flush()
    active_run = select(EntityScheduleRun.id).where(
        EntityScheduleRun.schedule_id == schedule_id,
        EntityScheduleRun.status.in_(ACTIVE_STATUSES),
    ).exists()
    session.execute(
        update(EntitySchedule).where(EntitySchedule.id == schedule_id, ~active_run).values(last_run_status='skipped')
    )
    return run.id


def block_schedule_run(project_id: int, run_id: int, reason: str, level: str | None = None) -> None:
    """End a running run as `blocked` with `reason` and copy the status; no notice.

    `level` overrides the level of the `finished` event: a blocking risk finding is an `error`.
    """
    with db.get_session(project_id) as session:
        _end_runs(session, EntityScheduleRun.id == run_id, 'blocked', reason, level=level)
        session.commit()


def probe_project_work(project_id: int, stale_minutes: int, entity_types: list[str]) -> tuple:
    """One query per project: the database clock, whether a sweep has work, whether a cron row is due."""
    now = func.now()
    quiet_since = func.coalesce(EntityScheduleRun.resumed_at, EntityScheduleRun.started_at)
    sweep = or_(
        select(EntityScheduleRun.id).where(
            EntityScheduleRun.status == 'running', quiet_since < now - timedelta(minutes=stale_minutes)).exists(),
        select(EntityScheduleRun.id).where(
            EntityScheduleRun.status == 'waiting_for_approval', EntityScheduleRun.approval_expires_at < now).exists(),
        select(EntitySchedule.id).where(
            EntitySchedule.previous_secret_until.is_not(None), EntitySchedule.previous_secret_until < now).exists(),
    )
    due = select(EntitySchedule.id).where(
        EntitySchedule.enabled.is_(True), EntitySchedule.trigger_kind == 'cron',
        EntitySchedule.entity_type.in_(entity_types or ['']),
        or_(EntitySchedule.next_run <= now, EntitySchedule.expires_at <= now),
    ).exists()
    with db.get_session(project_id) as session:
        return session.execute(select(now, sweep, due)).one()


def fail_stale_runs(project_id: int, now: datetime, stale_minutes: int) -> int:
    """Fail every running run quiet for more than `stale_minutes`, tell the owners; the number failed.

    A run that never ends would block its schedule through the active-run index. A resumed run counts
    from `resumed_at`. The rows are the running runs only, one per schedule at most.
    """
    quiet_since = func.coalesce(EntityScheduleRun.resumed_at, EntityScheduleRun.started_at)
    with db.get_session(project_id) as session:
        ended = _end_runs(session, quiet_since < now - timedelta(minutes=stale_minutes), 'failed', STALE_REASON)
        session.commit()
        _announce(project_id, session, ended)
    return len(ended)


def expire_waiting_runs(project_id: int, now: datetime) -> int:
    """Fail the runs whose approval wait ended before `now`, tell the owners; the number failed.

    At most `EXPIRE_BATCH` runs per call; the rest go in the next tick. The update keeps the
    `waiting_for_approval` condition, so an owner decision that wins the race is never overwritten (R1.1).
    """
    expired = (select(EntityScheduleRun.id)
               .where(EntityScheduleRun.status == 'waiting_for_approval', EntityScheduleRun.approval_expires_at < now)
               .order_by(EntityScheduleRun.approval_expires_at, EntityScheduleRun.id)
               .limit(EXPIRE_BATCH))
    with db.get_session(project_id) as session:
        ended = _end_runs(session, EntityScheduleRun.id.in_(expired), 'failed', EXPIRED_REASON,
                          expected_status='waiting_for_approval')
        session.commit()
        # Only the expiry notice: a plain failure notice would be a second one (R1.3)
        _announce(project_id, session, ended, {'failed': 'schedule_approval_expired'})
        conversation_ids = [session.get(EntityScheduleRun, run_id).conversation_id for run_id in ended]
    for conversation_id in conversation_ids:
        delete_run_checkpoints(project_id, conversation_id)
    return len(ended)


def _end_runs(session, condition, status: str, reason: str | None, conversation_id: int | None = None,
              expected_status: str = 'running', level: str | None = None) -> list[int]:
    """End the runs in `expected_status` that match `condition`, copy the status to their schedules and log the end.

    Returns the ids of the ended runs.
    """
    values = {'status': status, 'reason': reason, 'finished_at': func.now()}
    schedule_values = {'last_run_status': status}
    if conversation_id:
        values['conversation_id'] = conversation_id
        schedule_values['last_conversation_id'] = conversation_id
    ended = session.execute(
        update(EntityScheduleRun)
        .where(EntityScheduleRun.status == expected_status, condition)
        .values(**values)
        .returning(EntityScheduleRun.id, EntityScheduleRun.schedule_id)
    ).all()
    if ended:
        session.execute(
            update(EntitySchedule).where(EntitySchedule.id.in_({schedule_id for _, schedule_id in ended if schedule_id is not None}))
            .values(**schedule_values)
        )
    # lean: one locked read per ended run; a sweep ends at most one batch (EXPIRE_BATCH); batch the read if it grows
    for run_id, _ in ended:
        append_run_events(session, run_id, finished_event(status, reason, level))
    return [run_id for run_id, _ in ended]


def _announce(project_id: int, session, run_ids: list[int], events: dict = NOTICE_EVENTS) -> None:
    """Send the notice of each ended run to its owner; an agent run also tells the owner's open chats."""
    # Late import: the notice stack is needed only here, so the writers above load without it
    from .schedule_notifications import (
        emit_schedule_run_finished,
        notify_schedule_event,
    )
    for run_id in run_ids:
        run = session.get(EntityScheduleRun, run_id)
        event = events.get(run.status)
        if event is None:  # the status moved on after the commit; that writer owns the notice
            continue
        if run.schedule_id is None:  # a Test Run: no schedule page answers for it, so no notice links to it
            continue
        schedule = session.get(EntitySchedule, run.schedule_id)
        # One failed notice must not leave the other runs of a batch without theirs
        try:
            recipient = run_actor_id(session, run) or schedule.created_by  # the chat of an admin's run is the admin's
            notify_schedule_event(project_id, recipient, event, schedule, run)
            if schedule.entity_type == 'agent':
                emit_schedule_run_finished(
                    recipient, schedule.id, run.id, run.status, schedule.application_id, run.conversation_id)
        except Exception:  # noqa: BLE001 - the run already ended; only its notice is lost
            log.exception('Schedule run %s: cannot send the %s notice', run_id, event)
