"""What the editor and the Discoverability page read of the description check (#6746). Every read is limited to the
kinds the viewer may list and the folders the viewer can open."""
from pylon.core.tools import log
from sqlalchemy import func, select
from tools import db, this

from .discovery_check_fill import list_checkable_entities, is_paused, read_judge_settings
from .discovery_checks import (
    CheckState, CheckedType, is_check_active, normalise_text, read_project_checks, resolve_entity_state,
)
from .folder_access import APPLICATION_ENTITY_TYPES, TOOLKIT_ENTITY_TYPES, get_restricted_folder_ids
from .project_capabilities import author_names, read_version_authors
from .subagent_prefetch import has_project_permission
from ..models.all import Application
from ..models.elitea_tools import EliteATool

FOLDER_TYPES = {CheckedType.APPLICATION: APPLICATION_ENTITY_TYPES, CheckedType.TOOLKIT: TOOLKIT_ENTITY_TYPES, CheckedType.SKILL: 'skill'}
DETAILS_PERMISSIONS = {
    CheckedType.APPLICATION: 'models.applications.application.details', CheckedType.TOOLKIT: 'models.applications.tool.details',
    CheckedType.SKILL: 'models.applications.skills.details',
}
STATE_ORDER = {CheckState.NEEDS_REWORK: 0, CheckState.PENDING: 1, CheckState.NOT_CHECKED: 2, CheckState.OK: 3}


def read_restricted_folders(project_id: int, user_id, entity_types) -> dict:
    return {entity_type: get_restricted_folder_ids(project_id, FOLDER_TYPES[entity_type], user_id)
            for entity_type in entity_types}


def build_duplicate_key(entity: dict) -> tuple:
    return entity['kind'], normalise_text(entity['routing_text'])


def find_duplicates(target: dict, entities: list) -> list:
    """Other entities of the same kind that a model cannot tell from this one by their text."""
    if target['entity_type'] == CheckedType.SKILL:
        return []
    key = build_duplicate_key(target)
    return [entity for entity in entities
            if entity['entity_id'] != target['entity_id'] and build_duplicate_key(entity) == key]


def describe_duplicates(project_id: int, entity_type: str, duplicates: list) -> list:
    """``[{id, name, author, changed_at}]`` of the first few duplicates: they share a name, so that is what tells them
    apart."""
    shown = duplicates[:5]
    if not shown:
        return []
    ids = [entity['entity_id'] for entity in shown]
    with db.with_project_schema_session(project_id) as session:
        if entity_type == CheckedType.APPLICATION:
            authors = read_version_authors(session, [entity['version_id'] for entity in shown])
            changed = dict(session.execute(select(Application.id, Application.created_at).where(Application.id.in_(ids))).all())
            found = [(entity['entity_id'], authors.get(entity['version_id']), changed.get(entity['entity_id']))
                     for entity in shown]
        else:
            found = session.execute(select(
                EliteATool.id, EliteATool.author_id, func.coalesce(EliteATool.updated_at, EliteATool.created_at),
            ).where(EliteATool.id.in_(ids))).all()
    authors = author_names({author_id for _, author_id, _ in found if author_id})
    names = {entity['entity_id']: entity['name'] for entity in shown}
    return [{'id': entity_id, 'name': names.get(entity_id), 'author': authors.get(author_id),
             'changed_at': changed_at.isoformat() if changed_at else None}
            for entity_id, author_id, changed_at in found]


def read_entity_check(project_id: int, entity_type: str, entity_id: int, user_id) -> dict:
    """The check's state of one entity for its editor; an entity discovery never offers has none. Reading it starts
    nothing: creating or saving the entity does."""
    if not is_check_active(project_id):
        return {'state': None}
    entities = list_checkable_entities(
        project_id, read_restricted_folders(project_id, user_id, [entity_type]), kinds=(entity_type,),
        like_entity_id=entity_id,
    )
    target = next((entity for entity in entities if entity['entity_id'] == entity_id), None)
    if target is None:
        return {'state': None}
    checks = read_project_checks(project_id)
    row = checks['rows'].get((entity_type, entity_id))
    state = resolve_entity_state(target, checks)
    duplicates = find_duplicates(target, entities)
    return {
        'state': None if state == CheckState.NOT_CHECKED else state, 'kind': target['kind'],
        'stalled': state == CheckState.PENDING and is_stalled(project_id),
        'checked_at': row.checked_at.isoformat() if row is not None else None,
        'duplicates': describe_duplicates(project_id, entity_type, duplicates), 'duplicates_total': len(duplicates),
    }


def is_stalled(project_id: int) -> bool:
    """The project's check could not run and waits for its next try; a pause that cannot be read is no stall."""
    try:
        return is_paused(this.module, project_id)
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] The pause of project %s could not be read (%s)', project_id, type(exc).__name__)
        return False


def is_model_stage_on(project_id: int) -> bool:
    try:
        return read_judge_settings(project_id) is not None
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] The judge model of project %s could not be read (%s)', project_id, type(exc).__name__)
        return False


def sort_rows(rows: list, sort_by: str, descending: bool) -> list:
    if sort_by == 'check':
        return sorted(rows, key=lambda row: (STATE_ORDER[row['check']], row['name'].lower()), reverse=descending)
    return sorted(rows, key=lambda row: (str(row.get(sort_by) or '').lower(), row['name'].lower()), reverse=descending)


def split_filter(value) -> set:
    """A filter of the page is one word or several joined by commas («toolkit,mcp,skill»)."""
    return {word.strip() for word in (value or '').split(',') if word.strip()}


def build_discoverability_page(project_id: int, user_id, kind=None, check=None, search=None,  # pylint: disable=R0913,R0914
                         sort_by='check', sort_order='asc', limit=20, offset=0) -> dict:
    """The Discoverability page: every entity discovery could offer that the viewer may list and can open, with its
    check result. The result depends on the rules and the stored rows together, so the page is filtered, sorted and
    cut in memory."""
    meta = {'discovery_enabled': is_check_active(project_id), 'filled': False, 'model_stage': False, 'stalled': False}
    if not meta['discovery_enabled']:
        return {'rows': [], 'total': 0, 'counts': {}, 'meta': meta}
    entity_types = [entity_type for entity_type, permission in {
        CheckedType.APPLICATION: 'models.applications.applications.list', CheckedType.TOOLKIT: 'models.applications.tools.list',
        CheckedType.SKILL: 'models.applications.skills.list',
    }.items() if has_project_permission(project_id, user_id, permission)]
    entities = list_checkable_entities(project_id, read_restricted_folders(project_id, user_id, entity_types), kinds=entity_types) \
        if entity_types else []
    checks = read_project_checks(project_id)
    meta.update(filled=checks['filled'], model_stage=is_model_stage_on(project_id))
    rows = []
    for entity in entities:
        row = checks['rows'].get((entity['entity_type'], entity['entity_id']))
        state = resolve_entity_state(entity, checks)
        # A text that fails a rule may still have the pass of an older text stored: that time is not the failure's
        judged = row is not None and state != CheckState.NOT_CHECKED and not (state == CheckState.NEEDS_REWORK and row.discoverable)
        rows.append({
            'entity_type': entity['entity_type'], 'entity_id': entity['entity_id'], 'kind': entity['kind'],
            'name': entity['name'], 'check': state, 'checked_at': row.checked_at.isoformat() if judged else None,
            'discovery_off': entity.get('discovery_off'), 'frozen': entity.get('frozen'),
            'version_id': entity.get('version_id'),
        })
    counts = {state: sum(row['check'] == state for row in rows) for state in STATE_ORDER}
    meta['stalled'] = counts[CheckState.PENDING] > 0 and is_stalled(project_id)
    wanted = (search or '').strip().lower()
    kinds, checks_wanted = split_filter(kind), split_filter(check)
    shown = [row for row in rows
             if (not kinds or row['kind'] in kinds) and (not checks_wanted or row['check'] in checks_wanted)
             and (not wanted or wanted in row['name'].lower())]
    shown = sort_rows(shown, sort_by if sort_by in ('check', 'name', 'kind', 'checked_at') else 'check', sort_order == 'desc')
    return {'rows': shown[offset:offset + limit], 'total': len(shown), 'counts': counts, 'meta': meta}

