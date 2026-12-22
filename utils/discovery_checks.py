"""The deterministic rules and the stored results of the description check (#6746): what a chat turn, the editor and
the Discoverability page need to decide whether automatic discovery uses an entity.

A project is gated only once it was filled (every entity checked once). Then an entity is discoverable only while
its current text has passed: one with no result waits, and so does one whose name or description changed since its
result. A result of an older prompt stays in force until its re-check. The deterministic rules always read the
current text. A result table that cannot be read gates nothing.
"""
import contextvars
import re
from contextlib import contextmanager
from enum import StrEnum

from pylon.core.tools import log
from tools import db

from .capability_discovery_switch import is_capability_discovery_enabled
from .capability_vectors import capability_text, skill_text, text_hash
from .trace_step_writer import KIND_TOOL_CALL
from .utils import get_public_project_id_or_none
from ..models.message_group import ConversationMessageGroup
from ..models.entity_discovery_check import EntityDiscoveryCheck, EntityDiscoveryFill
from ..models.message_trace_step import MessageTraceStep


class EntityKind(StrEnum):
    AGENT = 'agent'
    PIPELINE = 'pipeline'
    TOOLKIT = 'toolkit'
    MCP = 'mcp'
    SKILL = 'skill'


class CheckedType(StrEnum):
    APPLICATION = 'application'
    TOOLKIT = 'toolkit'
    SKILL = 'skill'


class CheckState(StrEnum):
    OK = 'ok'
    PENDING = 'pending'
    NEEDS_REWORK = 'needs_rework'
    NOT_CHECKED = 'not_checked'


FILL_ROW_ID = 1

_TURN_CHECKS = contextvars.ContextVar('turn_discovery_checks', default=None)


@contextmanager
def read_checks_once_per_turn():
    """While a turn's payload is built the results of a project are read once, for its registry and its skills, and
    the turn notes whether anything it saw is waiting for a check."""
    turn = {'projects': {}, 'stale': set()}
    token = _TURN_CHECKS.set(turn)
    try:
        yield turn
    finally:
        _TURN_CHECKS.reset(token)


def normalise_text(text) -> str:
    """Lower case, hyphens and underscores as spaces, punctuation gone, spaces collapsed."""
    spaced = re.sub(r'[-_]+', ' ', str(text or '').lower())
    return re.sub(r'\s+', ' ', re.sub(r'[^\w\s]', ' ', spaced)).strip()


def fails_rules(kind: str, name, description) -> bool:
    """An agent or pipeline with no description, a description that only repeats the name, or a placeholder."""
    described = normalise_text(description)
    if not described:
        # A toolkit with no description routes on its type and tool names; "-" or "." say nothing for any kind
        return kind in (EntityKind.AGENT, EntityKind.PIPELINE) or bool(str(description or '').strip())
    return described == normalise_text(name) or described.startswith('lorem ipsum') or described in {
        'test', 'testing', 'todo', 'tbd', 'n a', 'na', 'none', 'asdf', 'qwerty', 'description', 'placeholder',
    }


def resolve_entity_type(kind: str) -> str:
    """Agents and pipelines share the ids of one table."""
    if kind == CheckedType.TOOLKIT or kind == CheckedType.SKILL:
        return kind
    return CheckedType.APPLICATION


def is_checked_project(project_id: int) -> bool:
    """Every member can edit in the public project, so nobody there could be told to rework a description."""
    return project_id != get_public_project_id_or_none()


def is_check_active(project_id: int) -> bool:
    """The check follows discovery's own switches and has none of its own."""
    return is_checked_project(project_id) and is_capability_discovery_enabled(project_id)


def read_project_checks(project_id: int) -> dict:
    """``{'rows': {(entity type, id): row}, 'filled': bool}``; a store error propagates."""
    with db.with_project_schema_session(project_id) as session:
        rows = session.query(
            EntityDiscoveryCheck.entity_type, EntityDiscoveryCheck.entity_id, EntityDiscoveryCheck.routing_hash,
            EntityDiscoveryCheck.judged_hash, EntityDiscoveryCheck.discoverable, EntityDiscoveryCheck.checked_at,
        ).all()
        filled_at = session.query(EntityDiscoveryFill.filled_at).filter(EntityDiscoveryFill.id == FILL_ROW_ID).scalar()
    return {'rows': {(row.entity_type, row.entity_id): row for row in rows}, 'filled': filled_at is not None}


def read_turn_checks(project_id: int) -> dict:
    turn = _TURN_CHECKS.get()
    if turn is None:
        return read_project_checks(project_id)
    if project_id not in turn['projects']:
        turn['projects'][project_id] = read_project_checks(project_id)
    return turn['projects'][project_id]


def note_stale(project_id: int) -> None:
    turn = _TURN_CHECKS.get()
    if turn is not None:
        turn['stale'].add(project_id)


def resolve_check_state(kind: str, name, description, routing_hash: str, row, filled: bool) -> str:  # pylint: disable=R0913
    """What the check says of an entity now. A result counts only for the text it was given for: a pass kept
    through an edit would stay for good when the new text can never be judged. Before the project's first fill a
    text with no result is not checked yet; after it such a text fails by the rules or waits."""
    if not filled:
        if row is None or row.routing_hash != routing_hash:
            return CheckState.NOT_CHECKED
        return CheckState.OK if row.discoverable else CheckState.NEEDS_REWORK
    if fails_rules(kind, name, description):
        return CheckState.NEEDS_REWORK
    if row is None or row.routing_hash != routing_hash:
        return CheckState.PENDING
    return CheckState.OK if row.discoverable else CheckState.NEEDS_REWORK


def resolve_entity_state(entity: dict, checks: dict, filled=None) -> str:
    """The state of a checkable entity; ``filled`` overrides the project's own mark, for what a filled project
    would show."""
    row = checks['rows'].get((entity['entity_type'], entity['entity_id']))
    return resolve_check_state(
        entity['rule_kind'], entity['name'], entity['description'], entity['routing_hash'], row,
        checks['filled'] if filled is None else filled,
    )


def is_left_out(state: str, filled: bool) -> bool:
    return filled and state in (CheckState.PENDING, CheckState.NEEDS_REWORK)


def is_waiting(kind: str, name, description, routing_hash: str, row, filled: bool) -> bool:  # pylint: disable=R0913
    """Whether a fill has something to judge for the entity. A rule failure is never judged, so it never waits."""
    if filled and fails_rules(kind, name, description):
        return False
    return row is None or row.routing_hash != routing_hash


def resolve_entry_state(entry: dict, checks: dict) -> tuple:
    """``(state, waiting for a check)`` of a registry entry."""
    routing_hash = text_hash(capability_text(entry))
    row = checks['rows'].get((resolve_entity_type(entry['kind']), entry['id']))
    described = (entry['kind'], entry['name'], entry['description'], routing_hash, row, checks['filled'])
    return resolve_check_state(*described), is_waiting(*described)


def resolve_skill_state(skill: dict, checks: dict) -> tuple:
    """``(state, waiting for a check)`` of a project skill catalog entry."""
    routing_hash = text_hash(skill_text(skill.get('name'), skill.get('description')))
    row = checks['rows'].get((CheckedType.SKILL, skill.get('skill_id')))
    described = (EntityKind.SKILL, skill.get('name'), skill.get('description'), routing_hash, row, checks['filled'])
    return resolve_check_state(*described), is_waiting(*described)


def keep_discoverable_entries(project_id: int, entries: list, used_refs: set) -> list:
    """The registry entries the check lets a turn discover, with those the conversation already used. A failed read
    keeps every entry."""
    if not entries or not is_checked_project(project_id):
        return entries
    try:
        checks = read_turn_checks(project_id)
        if not checks['filled']:
            note_stale(project_id)
        kept = []
        for entry in entries:
            state, waiting = resolve_entry_state(entry, checks)
            if waiting:
                note_stale(project_id)
            if entry['ref'] in used_refs or not is_left_out(state, checks['filled']):
                kept.append(entry)
        return kept
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] The description check gates nothing in project %s this turn (%s)',
                    project_id, type(exc).__name__)
        return entries


def read_used_skill_names(project_id: int, conversation_id: int) -> set:
    """Lower-cased names of the skills the conversation's own model already loaded or read, by any skill tool."""
    step = MessageTraceStep
    with db.with_project_schema_session(project_id) as session:
        names = session.query(step.tool_inputs['skill'].astext).join(
            ConversationMessageGroup, step.message_group_id == ConversationMessageGroup.id,
        ).filter(
            ConversationMessageGroup.conversation_id == conversation_id, step.kind == KIND_TOOL_CALL,
            step.parent_agent_name.is_(None), step.tool_name.in_(('load_skill', 'read_skill_file', 'list_skill_files', 'run_skill_script')),
        ).distinct().all()
    return {(name or '').strip().lower() for (name,) in names if name}


def mark_left_out_skills(project_id: int, catalog: list, conversation) -> list:
    """The project skill catalog with the skills the check leaves out marked as started by the user only, which the
    SDK keeps reachable by ``~name``. Skills the conversation already used stay. A failed read marks nothing."""
    if not catalog or not is_checked_project(project_id):
        return catalog
    try:
        checks = read_turn_checks(project_id)
        states = [resolve_skill_state(skill, checks) for skill in catalog]
        if not checks['filled'] or any(waiting for _, waiting in states):
            note_stale(project_id)
        if not any(is_left_out(state, checks['filled']) for state, _ in states):
            return catalog
        used = read_used_skill_names(project_id, conversation.id)
        return [
            {**skill, 'disable_model_invocation': True}
            if is_left_out(state, checks['filled']) and (skill.get('name') or '').strip().lower() not in used else skill
            for skill, (state, _) in zip(catalog, states)
        ]
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Skills] The description check marks no skill of project %s this turn (%s)',
                    project_id, type(exc).__name__)
        return catalog
