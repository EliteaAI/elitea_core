"""Reads and writes of the per-entity discovery switch (#8019); the rules are in ``discovery_switch``."""
from pydantic import BaseModel, ConfigDict, StrictBool
from pylon.core.tools import log
from sqlalchemy import select

from .discovery_switch import DISCOVERY_OFF_KEY, is_discovery_off, is_switch_off, with_discovery_switch
from ..models.all import ApplicationVersion
from ..models.elitea_tools import EliteATool

APPLICATION_TOOLKIT_TYPE = 'application'
FROZEN_STATUSES = frozenset({'published', 'embedded'})


class DiscoverySwitch(BaseModel):
    """The body of a switch request: ``off`` true holds the entity back, false releases it."""

    model_config = ConfigDict(extra='forbid')

    off: StrictBool


class SwitchTargetMissing(Exception):
    """The toolkit or version the switch names does not exist."""


class SwitchFrozen(Exception):
    """The version is published, so nothing of it changes, its switch included."""


def off_version_ids(session, version_ids) -> set:
    """The versions among these that are held back, read as one JSON path so no version's whole ``meta`` is loaded."""
    if not version_ids:
        return set()
    return {version_id for version_id, value in session.execute(
        select(ApplicationVersion.id, ApplicationVersion.meta[DISCOVERY_OFF_KEY])
        .where(ApplicationVersion.id.in_(version_ids))
    ).all() if is_switch_off(value)}


def listed_version_switches(session, version_ids) -> dict:
    """What a list shows for each of these versions: its switch, and whether the version is published and so frozen."""
    if not version_ids:
        return {}
    return {version_id: {DISCOVERY_OFF_KEY: is_switch_off(value), 'frozen': status in FROZEN_STATUSES}
            for version_id, value, status in session.execute(
                select(ApplicationVersion.id, ApplicationVersion.meta[DISCOVERY_OFF_KEY], ApplicationVersion.status)
                .where(ApplicationVersion.id.in_(version_ids))
            ).all()}


def read_version_switch(session, application_id: int, version_id):
    """Whether a version of this application is held back; None when the id names no such version."""
    try:
        version_id = int(version_id)
    except (TypeError, ValueError):
        return None
    found = session.query(ApplicationVersion.meta).filter(
        ApplicationVersion.id == version_id, ApplicationVersion.application_id == application_id,
    ).first()
    return None if found is None else is_discovery_off(found.meta)


def toolkit_switch_state(session, toolkit_id: int) -> dict:
    """What the switch of a toolkit shows its editor."""
    found = session.query(EliteATool.meta).filter(
        EliteATool.id == toolkit_id, EliteATool.type != APPLICATION_TOOLKIT_TYPE,
    ).first()
    if found is None:
        raise SwitchTargetMissing(f'No toolkit with id {toolkit_id}')
    return {DISCOVERY_OFF_KEY: is_discovery_off(found.meta), 'frozen': False}


def version_switch_state(session, application_id: int, version_id: int) -> dict:
    """What the switch of a version shows its editor: its state, and whether the version is published and so frozen."""
    found = session.query(ApplicationVersion.meta, ApplicationVersion.status).filter(
        ApplicationVersion.id == version_id, ApplicationVersion.application_id == application_id,
    ).first()
    if found is None:
        raise SwitchTargetMissing(f'No version {version_id} of application {application_id}')
    return {DISCOVERY_OFF_KEY: is_discovery_off(found.meta), 'frozen': found.status in FROZEN_STATUSES}


def switch_toolkit(session, toolkit_id: int, off: bool) -> bool:
    """Set a toolkit's switch under a row lock, leaving the rest of its ``meta`` alone; returns what it was."""
    toolkit = session.query(EliteATool).filter(
        EliteATool.id == toolkit_id, EliteATool.type != APPLICATION_TOOLKIT_TYPE,
    ).with_for_update().first()
    if toolkit is None:
        raise SwitchTargetMissing(f'No toolkit with id {toolkit_id}')
    was_off = is_discovery_off(toolkit.meta)
    toolkit.meta = with_discovery_switch(toolkit.meta, off)
    return was_off


def switch_version(session, application_id: int, version_id: int, off: bool) -> bool:
    """Set a version's switch under a row lock, leaving the rest of its ``meta`` alone; returns what it was."""
    version = session.query(ApplicationVersion).filter(
        ApplicationVersion.id == version_id, ApplicationVersion.application_id == application_id,
    ).with_for_update().first()
    if version is None:
        raise SwitchTargetMissing(f'No version {version_id} of application {application_id}')
    if version.status in FROZEN_STATUSES:
        raise SwitchFrozen(f'Version {version_id} is {version.status} and can not be changed')
    was_off = is_discovery_off(version.meta)
    version.meta = with_discovery_switch(version.meta, off)
    return was_off


def record_switch(project_id: int, user_id, entity: str, entity_id: int, was_off: bool, off: bool) -> None:
    """The only trace of who held an entity back or released it."""
    log.info('[Discovery switch] user %s set %s %s of project %s to %s (was %s)',
             user_id, entity, entity_id, project_id, 'off' if off else 'on', 'off' if was_off else 'on')
