"""Whether capability discovery is on (#6748): the platform setting, then the project's own choice.

It replaced the separate "project skills in chat" switch (#7126) and keeps what was chosen for it: the platform
setting is stored where that switch was, and a project that never chose, and had turned the old switch off, stays off.
"""
import contextvars
from contextlib import contextmanager

from pylon.core.tools import log
from tools import rpc_tools, this

SETTINGS_TYPE = 'capability_discovery'

_TURN_SWITCHES = contextvars.ContextVar('turn_capability_discovery_switches', default=None)


def is_ranked_by_embeddings() -> bool:
    """The platform's choice of ranking for discovery: embeddings, or keywords for anything else."""
    return (this.descriptor.config.get(SETTINGS_TYPE) or {}).get('ranking') == 'embeddings'


def read_platform_capability_discovery_settings() -> dict:
    # Stored at the path of the switch it replaced, so a platform that had project skills on has discovery on
    replaced_switch = (this.descriptor.config.get('skills') or {}).get('project_skills_in_chat') or {}
    return {'available': replaced_switch.get('available') is True}


def settings_record(project_id: int, record_type: str):
    return rpc_tools.RpcMixin().rpc.timeout(3).configurations_get_first_filtered_project(
        project_id=project_id, filter_fields={'type': record_type},
    )


def choice_of(record):
    return ((record or {}).get('data') or {}).get('enabled')


def replaced_project_choice(project_id: int):
    """What the project stored for the project-skills switch this setting replaced."""
    return choice_of(settings_record(project_id, 'project_skills'))


def read_project_choice(project_id: int):
    """The project's choice (True, False, or None for the platform default); a store error propagates. A project
    that never saved one keeps the off it stored for the switch this setting replaced."""
    record = settings_record(project_id, SETTINGS_TYPE)
    if record:
        return choice_of(record)
    return False if replaced_project_choice(project_id) is False else None


def read_capability_discovery_enabled(project_id: int, unreadable=False):
    """On when the platform makes it available and the project did not turn it off; a failed read is off, or
    ``unreadable`` for a caller that must tell the two apart."""
    if not read_platform_capability_discovery_settings()['available']:
        return False
    try:
        project_choice = read_project_choice(project_id)
    except Exception as exc:  # pylint: disable=W0718
        log.warning('Could not read the capability discovery setting of project %s: %s', project_id, exc)
        return unreadable
    return project_choice is None or project_choice is True


@contextmanager
def one_switch_read_per_turn():
    """While a turn's payload is built the switch of a project is read once, for its skills and its registry alike."""
    token = _TURN_SWITCHES.set({})
    try:
        yield
    finally:
        _TURN_SWITCHES.reset(token)


def is_capability_discovery_enabled(project_id: int) -> bool:
    decided = _TURN_SWITCHES.get()
    if decided is None:
        return read_capability_discovery_enabled(project_id)
    if project_id not in decided:
        decided[project_id] = read_capability_discovery_enabled(project_id)
    return decided[project_id]
