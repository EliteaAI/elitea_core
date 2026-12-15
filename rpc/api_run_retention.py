from threading import Thread

from pylon.core.tools import web, log
from tools import db, this

from ..utils.api_run_retention import (
    SWEEP_TIME_BUDGET_SECONDS, acquire_lock, release_lock, retention_days, sweep,
)
from ..utils.project_utils import get_all_project_ids


def drop_checkpoints(project_id: int, thread_ids: list) -> None:
    """Ask the indexer to delete the LangGraph checkpoints of the deleted runs; a failure is logged."""
    if not thread_ids:
        return
    try:
        from ..utils.vectorstore import get_pgvector_connection_string  # pylint: disable=C0415
        this.module.event_node.emit('indexer_delete_checkpoint', {
            'thread_ids': list(thread_ids),
            'pgvector_connstr': get_pgvector_connection_string(project_id, default_on_hidden_failure=True),
        })
    except Exception:  # pylint: disable=W0703 -- the rows are gone; the indexer's age cleanup removes the rest
        log.exception('api run retention: checkpoints of project %s not dropped', project_id)


def ensure_retention_index(project_id: int) -> None:
    """Build the sweep's partial index in the project if it is missing; CONCURRENTLY, so writes are not locked."""
    from ..utils.api_run_retention import RETENTION_INDEX_CREATE, RETENTION_INDEX_NAME  # pylint: disable=C0415
    from ..utils.message_group_index import ConcurrentIndex, run_concurrent_index  # pylint: disable=C0415
    index = ConcurrentIndex(RETENTION_INDEX_NAME, RETENTION_INDEX_CREATE, 'api run retention index')
    result = run_concurrent_index(index, [project_id], dry_run=False)
    if result['failed']:
        raise RuntimeError(f'api run retention index not built in project {project_id}')


def run_sweep(module, project_ids, days: int, *, dry_run: bool = False,
              time_budget: int = SWEEP_TIME_BUDGET_SECONDS) -> dict:
    """One sweep under the cross-worker lock; returns its summary, or ``{'skipped': ...}`` when another one runs."""
    redis = None
    try:
        redis = module.get_redis_client()
    except Exception:  # pylint: disable=W0703 -- without Redis the sweep runs unlocked
        log.warning('api run retention: no Redis client, sweeping without the lock')
    token = None
    if not dry_run:
        token = acquire_lock(redis, time_budget + 300)
        if token is None:
            return {'skipped': 'another sweep is running'}
    try:
        return sweep(
            project_ids, days, get_session=db.get_session,
            delete_conversations=lambda pid, ids, left: module.delete_conversations_rpc(
                project_id=pid, conversation_ids=ids, time_budget=left),
            drop_checkpoints=drop_checkpoints, dry_run=dry_run, time_budget=time_budget,
            ensure_index=ensure_retention_index,
            on_error=lambda pid: log.exception('api run retention: project %s failed', pid),
        )
    finally:
        if token:
            release_lock(redis, token)


class RPC:
    @web.rpc("elitea_core_sweep_api_runs", "sweep_api_runs_on_schedule")
    def sweep_api_runs_rpc(self, **kwargs) -> dict:
        """Nightly schedule: delete REST and MCP runs older than the retention (#7812).

        The scheduler waits a few seconds for an answer, so the sweep runs on a background thread and this returns
        at once. The retention is read on every run, so an Admin change applies from the next night.
        """
        days = retention_days(self.descriptor.config)
        if days <= 0:
            return {'started': False, 'reason': 'retention is off'}

        def _run():
            try:
                result = run_sweep(self, get_all_project_ids(), days)
                log.info('api run retention: %s', result)
            except Exception:  # pylint: disable=W0703
                log.exception('api run retention: sweep failed')

        Thread(target=_run, name='api-run-retention', daemon=True).start()
        return {'started': True, 'retention_days': days}
