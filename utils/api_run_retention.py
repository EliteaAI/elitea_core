"""Retention of agent and pipeline runs started over REST or MCP (EliteaAI/elitea_issues#7812).

With ``record_api_runs`` on, every REST or MCP run of an agent or pipeline is stored as a private chat (#7610).
A busy integration would grow the chat tables without bound, so a nightly sweep deletes those runs once they are
older than ``record_api_runs_retention_days``. It is off (0, keep forever) until an admin sets a number of days:
turning it on deletes runs people already have. It does not depend on ``record_api_runs``: runs recorded while
recording was on are still cleaned up after it is turned off.

What is never deleted:
- any other chat: a person's chat, a skill run, a scheduled or webhook run;
- a run that is still going (a live response row, see ``running_conversations.is_live_run``);
- a run with a share link that still works;
- a run a history evaluation still has to read (its eval run is created or running).

Each run goes through ``delete_conversations_rpc``, which also removes its attachment bucket, its script scratch and
the folders left empty, and the sweep then drops the LangGraph checkpoints of the deleted threads.
"""
from datetime import datetime, timedelta

from sqlalchemy import and_, exists, or_, select

from ..models.conversation import Conversation
from ..models.message_group import ConversationMessageGroup
from .running_conversations import is_live_run

RETENTION_KEY = 'record_api_runs_retention_days'
DEFAULT_RETENTION_DAYS = 0
MAX_RETENTION_DAYS = 3650

SWEPT_EXECUTION_TYPES = ('api', 'mcp')
# Skill API and MCP runs share the execution types; they are not part of this policy
SWEPT_SOURCES = ('agent', 'pipeline')

BATCH_SIZE = 200
# One nightly sweep stops after this long; what is left is picked up the next night
SWEEP_TIME_BUDGET_SECONDS = 20 * 60
LOCK_KEY = 'elitea_core:api_run_retention:lock'

# The sweep's lookup: api and mcp rows by age. Built CONCURRENTLY by the admin task index_api_run_retention
RETENTION_INDEX_NAME = 'ix_chat_conversations_api_run_age'
RETENTION_INDEX_CREATE = (
    "CREATE INDEX CONCURRENTLY IF NOT EXISTS {index} ON p_{pid}.chat_conversations (created_at) "
    "WHERE meta->>'execution_type' IN ('api', 'mcp')"
)

# Every eval run status that has not finished reading its cases; anything else (finished, errored, cancelled) copied them
_FINISHED_EVAL_STATUSES = ('finished', 'errored', 'cancelled')
_HISTORY_TRIGGER = 'history'


def _utc_now():
    # created_at is naive UTC, as in running_conversations
    return datetime.utcnow()


def retention_days(config: dict) -> int:
    """The configured retention in days; 0 (keep forever) for a missing, broken or negative value."""
    try:
        value = int((config or {}).get(RETENTION_KEY, DEFAULT_RETENTION_DAYS))
    except (TypeError, ValueError):
        return 0
    return min(value, MAX_RETENTION_DAYS) if value > 0 else 0


def _shared(now):
    from ..models.all import ConversationShareToken  # pylint: disable=C0415 -- models.all loads the plugin models
    return exists().where(
        ConversationShareToken.conversation_id == Conversation.id,
        ConversationShareToken.is_revoked == False,  # noqa: E712  pylint: disable=C0121
        or_(ConversationShareToken.expires_at.is_(None), ConversationShareToken.expires_at > now),
    )


def _live():
    return exists().where(ConversationMessageGroup.conversation_id == Conversation.id, is_live_run())


def expired_runs_query(older_than: timedelta, now=None, protected_ids=()):
    """Ids of the swept runs created before ``now - older_than``, oldest first; not live, not shared."""
    now = now or _utc_now()
    query = select(Conversation.id).where(
        Conversation.meta['execution_type'].astext.in_(SWEPT_EXECUTION_TYPES),
        Conversation.source.in_(SWEPT_SOURCES),
        Conversation.created_at < now - older_than,
        ~_live(),
        ~_shared(now),
    )
    if protected_ids:
        query = query.where(Conversation.id.notin_(list(protected_ids)))
    return query.order_by(Conversation.created_at, Conversation.id)


def history_eval_conversation_ids(session) -> set[int]:
    """Conversations an unfinished history evaluation still reads its trace from; it copies them when it runs."""
    from ..models.evaluation import EvalRun  # pylint: disable=C0415 -- the evaluation models load late
    snapshots = session.execute(select(EvalRun.snapshot).where(
        EvalRun.trigger_type == _HISTORY_TRIGGER, EvalRun.status.notin_(_FINISHED_EVAL_STATUSES),
    )).scalars()
    ids = set()
    for snapshot in snapshots:
        for case in (snapshot or {}).get('cases') or []:
            source = case.get('source') if isinstance(case, dict) else None
            conversation_id = source.get('conversation_id') if isinstance(source, dict) else None
            try:
                ids.add(int(conversation_id))  # an int, or a str of one from an older snapshot
            except (TypeError, ValueError):
                continue
    return ids


def expired_run_ids(session, older_than: timedelta, limit: int, now=None) -> list[int]:
    query = expired_runs_query(older_than, now=now, protected_ids=history_eval_conversation_ids(session))
    return list(session.execute(query.limit(limit)).scalars())


def count_expired_runs(session, older_than: timedelta, now=None) -> int:
    from sqlalchemy import func  # pylint: disable=C0415
    query = expired_runs_query(older_than, now=now, protected_ids=history_eval_conversation_ids(session))
    return session.execute(select(func.count()).select_from(query.order_by(None).subquery())).scalar_one()


def thread_ids_of(session, conversation_ids) -> list[str]:
    """The LangGraph threads of the conversations: their uuid and each agent group's thread_id."""
    ids = list(conversation_ids)
    if not ids:
        return []
    threads = {str(uuid) for uuid in session.execute(
        select(Conversation.uuid).where(Conversation.id.in_(ids))).scalars()}
    for meta in session.execute(select(ConversationMessageGroup.meta).where(
            and_(ConversationMessageGroup.conversation_id.in_(ids), ConversationMessageGroup.meta.isnot(None)))
    ).scalars():
        if isinstance(meta, dict) and meta.get('thread_id'):
            threads.add(meta['thread_id'])
    return sorted(threads)


def sweep_project(project_id, older_than: timedelta, *, get_session, delete_conversations, drop_checkpoints,
                  deadline, dry_run=False, batch_size=BATCH_SIZE, clock=None) -> dict:
    """Delete (or, on a dry run, count) one project's expired runs in batches until none are left or time is up.

    ``delete_conversations(project_id, ids, time_budget)`` is ``delete_conversations_rpc``; ``drop_checkpoints``
    gets the thread ids of each deleted batch. Returns ``{deleted, failed, remaining}``; ``remaining`` is True when
    the deadline stopped the project with runs still to delete.
    """
    import time  # pylint: disable=C0415
    clock = clock or time.monotonic
    now = _utc_now()
    if dry_run:
        with get_session(project_id) as session:
            return {'deleted': 0, 'would_delete': count_expired_runs(session, older_than, now=now),
                    'failed': 0, 'remaining': False}

    deleted = failed = 0
    skipped: set[int] = set()  # ids that failed this sweep; not retried in a loop
    while True:
        left = deadline - clock()
        if left <= 0:
            return {'deleted': deleted, 'failed': failed, 'remaining': True}
        with get_session(project_id) as session:
            ids = [i for i in expired_run_ids(session, older_than, batch_size + len(skipped), now=now)
                   if i not in skipped][:batch_size]
            # Read before the delete removes the rows; only the deleted runs' threads are dropped below
            threads = {i: thread_ids_of(session, [i]) for i in ids}
        if not ids:
            return {'deleted': deleted, 'failed': failed, 'remaining': False}
        result = delete_conversations(project_id, ids, left) or {}
        deleted += result.get('deleted', 0)
        failed += result.get('failed', 0)
        with get_session(project_id) as session:
            still_there = set(session.execute(
                select(Conversation.id).where(Conversation.id.in_(ids))).scalars())
        skipped |= still_there
        # A run the delete kept stays in Run History, so its LangGraph state must stay too
        gone = [thread for i in ids if i not in still_there for thread in threads[i]]
        if gone:
            drop_checkpoints(project_id, gone)
        if result.get('remaining'):
            return {'deleted': deleted, 'failed': failed, 'remaining': True}


def sweep(project_ids, days: int, *, get_session, delete_conversations, drop_checkpoints, dry_run=False,
          time_budget=SWEEP_TIME_BUDGET_SECONDS, batch_size=BATCH_SIZE, clock=None, on_error=None,
          ensure_index=None) -> dict:
    """Run :func:`sweep_project` over the projects within one time budget; one failing project doesn't stop the rest."""
    import time  # pylint: disable=C0415
    clock = clock or time.monotonic
    summary = {'retention_days': days, 'dry_run': dry_run, 'deleted': 0, 'would_delete': 0, 'failed': 0,
               'projects': {}, 'failed_projects': [], 'stopped_early': False}
    if days <= 0:
        summary['skipped'] = 'retention is off'
        return summary
    older_than = timedelta(days=days)
    deadline = clock() + time_budget
    for project_id in project_ids:
        if clock() >= deadline:
            summary['stopped_early'] = True
            break
        try:
            if ensure_index is not None and not dry_run:
                ensure_index(project_id)  # before the first delete, so no batch scans the whole table
            result = sweep_project(
                project_id, older_than, get_session=get_session, delete_conversations=delete_conversations,
                drop_checkpoints=drop_checkpoints, deadline=deadline, dry_run=dry_run, batch_size=batch_size,
                clock=clock)
        except Exception:  # pylint: disable=W0703 -- one project's schema must not stop the others
            if on_error:
                on_error(project_id)
            summary['failed_projects'].append({'project_id': project_id})
            continue
        for key in ('deleted', 'would_delete', 'failed'):
            summary[key] += result.get(key, 0)
        if result.get('deleted') or result.get('would_delete') or result.get('failed'):
            summary['projects'][project_id] = {k: v for k, v in result.items() if k != 'remaining'}
        if result.get('remaining'):
            summary['stopped_early'] = True
            break
    return summary


# Deletes the lock only while it still holds this sweep's token, so a sweep that ran past the TTL can't free the next one's
_RELEASE_SCRIPT = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"


def acquire_lock(redis, ttl_seconds: int) -> str | None:
    """One sweep at a time across workers: the nightly one and the admin task share it.

    Returns this sweep's token, or None when another sweep holds the lock. Without Redis there is no lock to share,
    so the sweep runs (a token is still returned); two such sweeps pick overlapping rows and the second one's
    deletes find nothing.
    """
    import uuid  # pylint: disable=C0415
    token = uuid.uuid4().hex
    if redis is None:
        return token
    try:
        return token if redis.set(LOCK_KEY, token, nx=True, ex=ttl_seconds) else None
    except Exception:  # pylint: disable=W0703 -- a Redis hiccup must not stop retention
        return token


def release_lock(redis, token: str) -> None:
    if redis is None or not token:
        return
    try:
        redis.eval(_RELEASE_SCRIPT, 1, LOCK_KEY, token)
    except Exception:  # pylint: disable=W0703 -- the lock expires by itself
        pass


def older_than_days_param(param) -> int | None:
    """``older_than_days`` from an admin task param; None when absent, raises ValueError when not a positive int."""
    for segment in (param or '').split(';'):
        key, _, value = segment.strip().partition('=')
        if key.strip().lower() == 'older_than_days':
            days = int(value.strip())
            if days <= 0:
                raise ValueError('older_than_days must be a positive integer')
            return days
    return None
