"""#8044: when an MCP call may delete an agent, a skill or an agent version.

The refusal rules are pure (testable without a database). The ``count_*`` helpers read the references; they import
the models inside the function, so a module that loads a handler on its own needs no stubs for them.

Only the MCP path uses this: the UI and the HTTP API keep their own behaviour. What the platform already refuses for
everyone (a published or embedded version, the default or ``base`` version, a skill used by a published agent) is
refused first by the existing code, so these rules only add what a model must not do unseen.
"""
from typing import Optional


def application_refusal(used_as_toolkit_in: int, enabled_schedules: int, live_mandates: int) -> Optional[str]:
    """Why a model may not delete a whole agent or pipeline, or None."""
    if used_as_toolkit_in:
        return (f"The agent is used as a toolkit by {used_as_toolkit_in} other agent or pipeline version(s), "
                "so it was not deleted. Remove it from them first.")
    if enabled_schedules:
        return (f"The agent has {enabled_schedules} enabled schedule or trigger(s), so it was not deleted. "
                "Disable or delete them first.")
    if live_mandates:
        return f"The agent is covered by {live_mandates} live autonomous mandate(s), so it was not deleted. Revoke them first."
    return None


def skill_refusal(attached_versions: int) -> Optional[str]:
    """Why a model may not delete a whole skill, or None. A skill still attached to an agent version would be
    silently detached from it (the delete removes the links)."""
    if attached_versions:
        return (f"The skill is attached to {attached_versions} agent or pipeline version(s), so it was not deleted. "
                "Detach it from them first.")
    return None


def version_refusal(replacement_requested: bool, enabled_schedules: int, live_mandates: int) -> Optional[str]:
    """Why a model may not delete one agent version, or None. A replacement version would repoint the references of
    other agents, which a model does not do; the UI offers it with the list of what changes."""
    if replacement_requested:
        return ("A model may not delete a version with a replacement, because that repoints other agents. "
                "Do it in the UI, or detach the references first.")
    if enabled_schedules:
        return (f"The version has {enabled_schedules} enabled schedule or trigger(s), so it was not deleted. "
                "Disable or delete them first.")
    if live_mandates:
        return f"The version is covered by {live_mandates} live autonomous mandate(s), so it was not deleted. Revoke them first."
    return None


def _refusal_or_unverified(project_id, decide, what: str):
    """``decide(session)``, or a refusal when the references cannot be read: nothing is deleted on a failed check."""
    from pylon.core.tools import log  # pylint: disable=C0415
    from tools import db  # pylint: disable=C0415
    try:
        with db.get_session(project_id) as session:
            return decide(session)
    except Exception:  # pylint: disable=W0703
        log.exception("%s: delete eligibility could not be checked", what)
        return f"Could not verify that nothing depends on this {what}, so it was not deleted."


def application_delete_refusal(project_id: int, application_id: int):
    return _refusal_or_unverified(
        project_id, lambda s: application_refusal(*count_application_references(s, application_id)), 'agent')


def version_delete_refusal(project_id: int, version_id: int, replacement_requested: bool = False):
    return _refusal_or_unverified(
        project_id, lambda s: version_refusal(replacement_requested, *count_version_references(s, version_id)), 'version')


def skill_delete_refusal(project_id: int, skill_id: int):
    return _refusal_or_unverified(
        project_id, lambda s: skill_refusal(count_skill_attachments(s, skill_id)), 'skill')


def toolkit_delete_refusal(session, tool):
    """Why a model may not delete this toolkit (the rules are in ``toolkit_delete_guard``), or None."""
    from .toolkit_delete_guard import delete_refusal  # pylint: disable=C0415
    from ..models.agent_identity import AutonomousMandate, LIVE_MANDATE_STATES  # pylint: disable=C0415
    from ..models.all import ApplicationVersion  # pylint: disable=C0415
    from ..models.elitea_tools import EliteATool, EntityToolMapping  # pylint: disable=C0415
    from ..models.entity_schedule import EntitySchedule  # pylint: disable=C0415
    # The row is locked until delete_toolkit commits, so a link made in between waits instead of slipping past
    session.query(EliteATool).filter(EliteATool.id == tool.id).with_for_update().first()
    linked = session.query(EntityToolMapping).filter(EntityToolMapping.tool_id == tool.id).count()
    attached = session.query(ApplicationVersion).filter(
        ApplicationVersion.meta['attachment_toolkit_id'].astext == str(tool.id)).count()
    schedules = session.query(EntitySchedule).filter(EntitySchedule.toolkit_id == tool.id).count()
    mandates = session.query(AutonomousMandate).filter(
        AutonomousMandate.toolkit_id == tool.id, AutonomousMandate.state.in_(LIVE_MANDATE_STATES)).count()
    return delete_refusal(bool((tool.meta or {}).get('shared')), linked, attached, schedules, mandates)


def count_application_references(session, application_id: int):
    """(agent versions using it as a toolkit, enabled schedules, live mandates) of one agent or pipeline."""
    from sqlalchemy import Integer  # pylint: disable=C0415
    from ..models.agent_identity import AutonomousMandate, LIVE_MANDATE_STATES  # pylint: disable=C0415
    from ..models.elitea_tools import EliteATool, EntityToolMapping  # pylint: disable=C0415
    from ..models.entity_schedule import EntitySchedule  # pylint: disable=C0415
    used = session.query(EntityToolMapping).join(EliteATool, EliteATool.id == EntityToolMapping.tool_id).filter(
        EliteATool.type == 'application',
        EliteATool.settings['application_id'].astext.cast(Integer) == application_id,
        EntityToolMapping.entity_id != application_id,
    ).count()
    schedules = session.query(EntitySchedule).filter(
        EntitySchedule.application_id == application_id, EntitySchedule.enabled.is_(True)).count()
    mandates = session.query(AutonomousMandate).filter(
        AutonomousMandate.application_id == application_id, AutonomousMandate.state.in_(LIVE_MANDATE_STATES)).count()
    return used, schedules, mandates


def count_version_references(session, version_id: int):
    """(enabled schedules, live mandates) of one agent version."""
    from ..models.agent_identity import AutonomousMandate, LIVE_MANDATE_STATES  # pylint: disable=C0415
    from ..models.entity_schedule import EntitySchedule  # pylint: disable=C0415
    schedules = session.query(EntitySchedule).filter(
        EntitySchedule.version_id == version_id, EntitySchedule.enabled.is_(True)).count()
    mandates = session.query(AutonomousMandate).filter(
        AutonomousMandate.agent_version == version_id, AutonomousMandate.state.in_(LIVE_MANDATE_STATES)).count()
    return schedules, mandates


def count_skill_attachments(session, skill_id: int) -> int:
    """Agent or pipeline versions a skill is attached to."""
    from ..models.skill import EntitySkillMapping  # pylint: disable=C0415
    return session.query(EntitySkillMapping).filter(EntitySkillMapping.skill_id == skill_id).count()
