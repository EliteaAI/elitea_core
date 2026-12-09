"""Project agent monitoring: the project admin's selection and the Monitoring view.

The selection lives in the shared ``eval_monitored_agent`` table; the scheduled evaluation
(:mod:`eval_auto_service`) queues the picked agents with their own settings. The view joins the
selection with each agent's latest item. Every decision is in :mod:`eval_monitoring_rules`.
"""

from typing import List, Optional

from sqlalchemy import func, text
from sqlalchemy.exc import IntegrityError

from pylon.core.tools import log  # pylint: disable=E0611,E0401

from tools import db  # pylint: disable=E0401

from ..models.all import Application, ApplicationVersion
from ..models.enums.all import AgentTypes
from ..models.eval_auto import EvalAutoItem, EvalAutoItemState, EvalMonitoredAgent
from . import eval_auto_rules
from . import eval_monitoring_rules as rules
from .eval_auto_service import get_config, item_dict, monitored_dict, tagged_versions
from .eval_history_consent import has_history_consent


_SELECTION_LOCK = text("SELECT pg_advisory_xact_lock(hashtext('eval-monitoring-selection'), :project_id)")


class MonitoringError(Exception):
    """A request the selection cannot take; ``status`` is the HTTP status to answer with."""

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def _version_dict(version: Optional[dict]) -> dict:
    return {
        'version_id': version['id'] if version else None,
        'version_name': version['name'] if version else None,
        'owner_id': version['author_id'] if version else None,
        'is_pipeline': bool(version and version['agent_type'] == AgentTypes.pipeline.value),
    }


def _agents(project_id: int, application_ids: List[int], picks: Optional[List[dict]] = None) -> dict:
    """``application_id -> {name, version_id, version_name, owner_id, is_pipeline}``: the version the
    next evaluation runs (the default one, or for an agent monitored by tag the newest tagged one).

    Three queries whatever the number of agents: applications, their default-or-base versions, and
    the tagged versions of the agents monitored by tag.
    """
    if not application_ids:
        return {}
    ids = sorted(set(application_ids))
    with db.get_session(project_id) as session:
        applications = session.query(Application.id, Application.name, Application.meta).filter(
            Application.id.in_(ids)).all()
        default_ids = {(row.meta or {}).get('default_version_id') for row in applications} - {None}
        by_application = {}
        for version in session.query(
                ApplicationVersion.id, ApplicationVersion.application_id, ApplicationVersion.name,
                ApplicationVersion.author_id, ApplicationVersion.agent_type,
        ).filter(ApplicationVersion.application_id.in_(ids),
                 (ApplicationVersion.id.in_(sorted(default_ids))) | (ApplicationVersion.name == 'base')):
            by_application.setdefault(version.application_id, []).append(version._asdict())
        tag_picks = {p['application_id']: p['version_tag'] for p in picks or []
                     if p.get('version_policy') == rules.POLICY_TAG}
        tagged = tagged_versions(session, list(tag_picks))
    agents = {}
    for application in applications:
        version = eval_auto_rules.pick_default_version(
            (application.meta or {}).get('default_version_id'), by_application.get(application.id, []))
        if application.id in tag_picks:
            newest, _ids = rules.pick_tagged_versions(tagged.get(application.id, []), tag_picks[application.id])
            # A pipeline is never monitored, so the default version still tells whether this is one.
            agents[application.id] = {'name': application.name, **_version_dict(newest),
                                      'is_pipeline': _version_dict(version)['is_pipeline']}
        else:
            agents[application.id] = {'name': application.name, **_version_dict(version)}
    return agents


def _warnings(project_id: int, settings: dict) -> List[str]:
    mode = settings.get('mode') or get_config()['mode']
    if mode != rules.MODE_LIVE and not has_history_consent(project_id):
        return ['history_consent_off']
    return []


def _validated(payload) -> dict:
    if not isinstance(payload, dict):
        raise MonitoringError('each agent must be a JSON object')
    settings = payload.get('settings') or {}
    invalid = rules.invalid_agent_settings(settings)
    if invalid:
        raise MonitoringError(f'invalid value for: {", ".join(invalid)}')
    policy = payload.get('version_policy') or rules.POLICY_DEFAULT
    tag = payload.get('version_tag')
    error = rules.selection_error(policy, tag)
    if error:
        raise MonitoringError(error)
    return {'settings': rules.clean_agent_settings(settings), 'version_policy': policy,
            'version_tag': tag.strip() if policy == rules.POLICY_TAG else None}


def _project_tags(project_id: int, application_ids: List[int]) -> dict:
    """``application_id -> [tag names]`` over all of each agent's versions, for the tag select."""
    with db.get_session(project_id) as session:
        versions = tagged_versions(session, application_ids)
    return {app_id: sorted({tag for v in rows for tag in v['tags']}, key=str.lower)
            for app_id, rows in versions.items()}


def agent_tags(project_id: int, application_id: int) -> List[str]:
    return _project_tags(project_id, [application_id]).get(application_id, [])


def list_selection(project_id: int) -> dict:
    with db.with_project_schema_session(None) as session:
        rows = session.query(EvalMonitoredAgent).filter(
            EvalMonitoredAgent.project_id == project_id).order_by(EvalMonitoredAgent.id.asc()).all()
        picks = [monitored_dict(row) for row in rows]
    agents = _agents(project_id, [p['application_id'] for p in picks], picks)
    picks = [{**p, 'agent_name': agents[p['application_id']]['name'],
              'version_id': agents[p['application_id']]['version_id'],
              'version_name': agents[p['application_id']]['version_name']}
             for p in picks if p['application_id'] in agents]
    return {'total': len(picks), 'limit': get_config()['max_monitored_agents_per_project'], 'items': picks}


def add_agents(project_id: int, entries: List[dict], user_id: Optional[int] = None) -> dict:
    """Add agents to monitoring; an agent already monitored is updated instead. All or nothing."""
    if not entries:
        raise MonitoringError('no agent given')
    cleaned = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise MonitoringError('each agent must be a JSON object')
        app_id = entry.get('application_id')
        if isinstance(app_id, bool) or not isinstance(app_id, int):
            raise MonitoringError('application_id must be an integer')
        cleaned[app_id] = _validated(entry)
    agents = _agents(project_id, list(cleaned))
    missing = sorted(set(cleaned) - set(agents))
    if missing:
        raise MonitoringError(f'no such agent in the project: {", ".join(map(str, missing))}', 404)
    pipelines = sorted(app_id for app_id in cleaned if agents[app_id]['is_pipeline'])
    if pipelines:
        raise MonitoringError(f'pipelines cannot be monitored: {", ".join(map(str, pipelines))}')

    limit = get_config()['max_monitored_agents_per_project']
    with db.with_project_schema_session(None) as session:
        # Serialises adds per project: row locks alone miss two adds racing on an empty selection,
        # which would both pass the limit.
        if session.get_bind().dialect.name == 'postgresql':
            session.execute(_SELECTION_LOCK, {'project_id': project_id})
        existing = {row.application_id: row for row in session.query(EvalMonitoredAgent).filter(
            EvalMonitoredAgent.project_id == project_id).with_for_update()}
        # Picks of agents deleted since are hidden everywhere else, so they must not hold a place
        # under the limit either: drop them here, where the limit is checked.
        gone = set(existing) - set(_agents(project_id, list(existing))) - set(cleaned)
        for app_id in gone:
            session.delete(existing.pop(app_id))
        new_ids = [app_id for app_id in cleaned if app_id not in existing]
        if rules.over_limit(len(existing), len(new_ids), limit):
            raise MonitoringError(f'a project can monitor at most {limit} agents', 409)
        for app_id, values in cleaned.items():
            row = existing.get(app_id)
            if row is None:
                session.add(EvalMonitoredAgent(project_id=project_id, application_id=app_id,
                                               created_by=user_id, **values))
            else:
                row.settings, row.version_policy, row.version_tag = (
                    values['settings'], values['version_policy'], values['version_tag'])
        try:
            session.commit()
        except IntegrityError as exc:
            session.rollback()
            raise MonitoringError('the selection changed meanwhile; try again', 409) from exc
    warnings = sorted({w for values in cleaned.values() for w in _warnings(project_id, values['settings'])})
    return {**list_selection(project_id), 'added': len(new_ids), 'warnings': warnings}


def update_agent(project_id: int, application_id: int, payload: dict) -> dict:
    values = _validated(payload)
    with db.with_project_schema_session(None) as session:
        row = session.query(EvalMonitoredAgent).filter(
            EvalMonitoredAgent.project_id == project_id,
            EvalMonitoredAgent.application_id == application_id).with_for_update().first()
        if row is None:
            raise MonitoringError('the agent is not monitored', 404)
        row.settings, row.version_policy, row.version_tag = (
            values['settings'], values['version_policy'], values['version_tag'])
        session.commit()
        result = monitored_dict(row)
    return {**result, 'warnings': _warnings(project_id, values['settings'])}


def forget_agent(project_id: int, application_id: int) -> None:
    """Drop the pick of an agent that was deleted (its results and runs are kept)."""
    with db.with_project_schema_session(None) as session:
        session.query(EvalMonitoredAgent).filter(
            EvalMonitoredAgent.project_id == project_id,
            EvalMonitoredAgent.application_id == application_id).delete()
        session.commit()


def forget_project(project_id: int) -> None:
    """Drop every pick of a deleted project."""
    with db.with_project_schema_session(None) as session:
        session.query(EvalMonitoredAgent).filter(EvalMonitoredAgent.project_id == project_id).delete()
        session.commit()


def remove_agent(project_id: int, application_id: int) -> bool:
    """Take an agent out of monitoring. Its past items and runs stay."""
    with db.with_project_schema_session(None) as session:
        deleted = session.query(EvalMonitoredAgent).filter(
            EvalMonitoredAgent.project_id == project_id,
            EvalMonitoredAgent.application_id == application_id).delete()
        session.commit()
    return bool(deleted)


def _latest_and_trends(session, project_id: int, application_ids: List[int]) -> tuple:
    """Each agent's newest finished item and its last ``TREND_POINTS`` items, in one query."""
    if not application_ids:
        return {}, {}
    ranked = session.query(
        EvalAutoItem.id,
        func.row_number().over(partition_by=EvalAutoItem.application_id,
                               order_by=(EvalAutoItem.finished_at.desc(), EvalAutoItem.id.desc())).label('rank'),
    ).filter(
        EvalAutoItem.project_id == project_id, EvalAutoItem.application_id.in_(application_ids),
        EvalAutoItem.state == EvalAutoItemState.done,
    ).subquery()
    rows = session.query(EvalAutoItem, ranked.c.rank).join(ranked, ranked.c.id == EvalAutoItem.id).filter(
        ranked.c.rank <= rules.TREND_POINTS * 2).order_by(EvalAutoItem.application_id, ranked.c.rank).all()
    latest, history = {}, {}
    for item, rank in rows:
        if rank == 1:
            latest[item.application_id] = item_dict(item)
        history.setdefault(item.application_id, []).append(
            {'headline_score': item.headline_score, 'status': item.status, 'mode': item.mode})
    return latest, {app_id: rules.trend(points) for app_id, points in history.items()}


def _active(session, project_id: int, application_ids: List[int]) -> dict:
    if not application_ids:
        return {}
    return {row.application_id: {'state': row.state, 'id': row.id} for row in session.query(
        EvalAutoItem.application_id, EvalAutoItem.state, EvalAutoItem.id).filter(
        EvalAutoItem.project_id == project_id, EvalAutoItem.application_id.in_(application_ids),
        EvalAutoItem.state.in_((EvalAutoItemState.pending, EvalAutoItemState.running)))}


def _owner_names(user_ids: List[Optional[int]]) -> dict:
    """``user_id -> display name`` in one auth call; empty when auth is unreachable (ids are shown)."""
    ids = sorted({uid for uid in user_ids if uid})
    if not ids:
        return {}
    from .authors import get_authors_data  # pylint: disable=C0415 -- late: auth is not loaded in tests
    try:
        users = get_authors_data(ids)
    except Exception:  # pylint: disable=broad-except
        log.exception('monitoring view: owner names could not be read')
        return {}
    return {user['id']: user.get('name') or user.get('email') for user in users if user.get('id')}


def monitoring_view(project_id: int, search: Optional[str] = None, status: Optional[str] = None,
                    reason: Optional[str] = None, mode: Optional[str] = None,
                    limit: int = 100, offset: int = 0) -> dict:
    """The Monitoring view: one row per monitored agent, the tiles over all of them, and whether
    this project has agents queued or running (the page polls while it does)."""
    with db.with_project_schema_session(None) as session:
        picks = [monitored_dict(row) for row in session.query(EvalMonitoredAgent).filter(
            EvalMonitoredAgent.project_id == project_id)]
        app_ids = [p['application_id'] for p in picks]
        latest, trends = _latest_and_trends(session, project_id, app_ids)
        active = _active(session, project_id, app_ids)
    agents = _agents(project_id, app_ids, picks)
    rows = rules.build_rows(picks, agents, latest, active, trends)
    names = _owner_names([row['owner_id'] for row in rows])
    for row in rows:
        row['owner_name'] = names.get(row['owner_id'])
    picked = rules.filter_rows(rows, search=search, status=status, reason=reason, mode=mode)
    start = max(offset, 0)
    config = get_config()
    return {
        'tiles': rules.tiles(rows),
        'total': len(picked),
        'items': picked[start:start + min(max(limit, 1), 500)],
        'active': bool(active),
        'limit': config['max_monitored_agents_per_project'],
        'history_consent': has_history_consent(project_id),
        'monitoring_enabled': config['monitoring_enabled'],
    }
