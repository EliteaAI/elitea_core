"""The reads Analyze with AI needs: an agent's recent monitoring items and their runs, its default
version, and its default eval dataset. Every decision on that data is in :mod:`monitoring_analysis`."""

from typing import List, Optional

from tools import db  # pylint: disable=E0401

from ..models.all import Application
from ..models.eval_auto import EvalAutoItem, EvalAutoItemState
from ..models.evaluation import EvalCaseExecution
from . import eval_monitoring_rules as rules
from .eval_auto_service import item_dict
from .eval_history_redaction import viewer_hidden_case_ids, without_hidden_cases
from .enhancement_utils import EvalRunNotFinishedError, EvalRunTooLargeError, fetch_evaluated_version, \
    fetch_run_for_enhancement
from .evaluation_human_score_utils import EvalRunNotFoundError

DEFAULT_EVAL_DATASET_KEY = 'default_eval_dataset_id'
# Not Evaluated reasons and the score trend read further back than the runs analysed
AGGREGATE_ITEMS = 10


def is_monitored(project_id: int, application_id: int) -> bool:
    from ..models.eval_auto import EvalMonitoredAgent  # pylint: disable=C0415
    with db.with_project_schema_session(None) as session:
        return session.query(EvalMonitoredAgent.id).filter(
            EvalMonitoredAgent.project_id == project_id,
            EvalMonitoredAgent.application_id == application_id).first() is not None


def recent_items(project_id: int, application_id: int, limit: int = AGGREGATE_ITEMS) -> List[dict]:
    """The agent's finished items, newest first (monitoring or environment: both scored the agent)."""
    with db.with_project_schema_session(None) as session:
        rows = session.query(EvalAutoItem).filter(
            EvalAutoItem.project_id == project_id, EvalAutoItem.application_id == application_id,
            EvalAutoItem.state == EvalAutoItemState.done,
        ).order_by(EvalAutoItem.finished_at.desc(), EvalAutoItem.id.desc()).limit(limit).all()
        return [item_dict(row) for row in rows]


def load_runs(project_id: int, items: List[dict], runs: int, viewer_id: Optional[int]) -> tuple:
    """The finished runs behind the newest ``runs`` scored items, with what was hidden from the viewer.

    Returns ``(runs, hidden_count)``. A run deleted or still unfinished is skipped, not an error.
    """
    loaded, hidden_total = [], 0
    run_ids = [item['eval_run_id'] for item in items
               if item.get('eval_run_id') and item.get('status') in rules.STATUSES][:runs]
    for run_id in run_ids:
        try:
            run = fetch_run_for_enhancement(project_id, run_id)
        except (EvalRunNotFoundError, EvalRunNotFinishedError, EvalRunTooLargeError):
            continue
        hidden = viewer_hidden_case_ids(project_id, run['snapshot'], viewer_id)
        hidden_total += len(hidden)
        loaded.append(without_hidden_cases(run, hidden))
    return loaded, hidden_total


def load_executions(project_id: int, run_ids: List[int]) -> List[dict]:
    if not run_ids:
        return []
    with db.get_session(project_id) as session:
        return [{'status': row.status, 'trajectory_state': row.trajectory_state, 'metrics': row.metrics or {}}
                for row in session.query(EvalCaseExecution).filter(EvalCaseExecution.run_id.in_(run_ids))]


def default_version(project_id: int, application_id: int) -> Optional[dict]:
    """The agent's default version with its instructions: what monitoring evaluates and what a fix
    targets (the fork goes from it)."""
    with db.get_session(project_id) as session:
        application = session.query(Application).filter(Application.id == application_id).first()
        version = application.get_default_version() if application else None
        if version is None:
            return None
        default_dataset_id = (application.meta or {}).get(DEFAULT_EVAL_DATASET_KEY)
    agent = fetch_evaluated_version(project_id, application_id, version.id)
    if agent is not None:
        agent['default_dataset_id'] = default_dataset_id
    return agent
