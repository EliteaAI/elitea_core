"""The options of the Run History filters: the values that have runs the caller can see (AC-9, AC-47a).

A filter lists every value that exists for the entity, not only values on the loaded rows. The options are limited to
the runs the caller may list (the same visibility as the run list), so a filter never reveals a name from a run the
caller cannot open. A deleted version or schedule that still has runs is listed with `deleted` set.
One read answers all the filters of a page.
"""
from pylon.core.tools import log
from sqlalchemy import String, cast, select

from ..models.conversation import Conversation
from ..models.entity_schedule import EntitySchedule, EntityScheduleRun
from ..models.message_group import ConversationMessageGroup
from ..models.message_trace_step import MessageTraceStep
from ..utils.schedule_run_detail import version_labels


def _entity_conversations(entity_id: int):
    """The conversations of this agent or pipeline: the ones whose single participant is the entity (the list's
    rule)."""
    return select(Conversation.id).where(
        Conversation.meta.has_key('single_participant'),
        cast(Conversation.meta['single_participant']['entity_meta']['id'].astext, String) == str(entity_id),
    )


def _runs_of_entity(entity_id: int, visible_conversation_ids):
    """The run records of this entity's visible conversations, with or without a schedule (a Test Run has none).

    The run's own conversation places it: a record without a schedule is found through its conversation, the same way
    as one with a schedule, so a version used only in Test Runs is listed (review: Test Runs were dropped).
    """
    return select(EntityScheduleRun).where(
        EntityScheduleRun.conversation_id.in_(visible_conversation_ids),
        EntityScheduleRun.conversation_id.in_(_entity_conversations(entity_id)),
    )


def _chat_version_ids(session, entity_id: int, visible_conversation_ids) -> set[int]:
    """The versions the visible chats of this entity were run with, read from the chat's own meta.

    A chat run from the entity page (Run panel) has no run record: the version is the one the page wrote into the
    chat's meta, and the run table shows that one (the version filter reads it too). Without this, a version used
    only in chat, or deleted after its chat, never reaches the facets. The value is client-written text, so only
    whole numbers are read.
    """
    version_text = Conversation.meta['single_participant']['entity_settings']['version_id'].astext
    return {
        int(value) for value in session.execute(
            select(version_text).where(
                Conversation.id.in_(visible_conversation_ids),
                Conversation.id.in_(_entity_conversations(entity_id)),
                version_text.op('~')(r'^[0-9]{1,9}$'),
            ).distinct()
        ).scalars().all()
    }


# A bounded wait on usage: a slow usage leaves the deleted versions unnamed instead of holding the filter options
USAGE_TIMEOUT_SECONDS = 3


def _deleted_version_names(rpc_manager, project_id: int, entity_id: int, version_ids) -> dict[int, str]:
    """The names of versions that no longer exist, from the usage plugin: its rows name an entity
    "<agent name> (<version name>)" and outlive the version.

    Best effort, like the complexity filter's usage call: a timeout, an error or a usage that is off gives no names,
    and the filter then lists the version by its id. Called only when a version with runs has no row.
    """
    if rpc_manager is None or not version_ids:
        return {}
    try:
        names = rpc_manager.timeout(USAGE_TIMEOUT_SECONDS).usage_deleted_version_names(
            project_id, entity_id, sorted(version_ids),
        )
    except Exception:  # pylint: disable=W0703
        log.warning('Run History: usage could not name the deleted versions', exc_info=True)
        return {}
    if not isinstance(names, dict):
        return {}
    return {int(key): value for key, value in names.items() if isinstance(value, str) and str(key).isdigit()}


def _version_facets(session, rpc_manager, project_id: int, entity_id: int, visible_conversation_ids) -> list[dict]:
    """The versions the caller's visible runs of this entity used, by name; a deleted version is marked deleted.

    Both kinds of run count: the ones with a run record (schedule, webhook, Test Run) and the chats without one.
    A deleted version is listed with `deleted` set and the name usage kept for it, or null when usage has none.
    """
    runs = _runs_of_entity(entity_id, visible_conversation_ids).subquery()
    version_ids = {
        row[0] for row in session.execute(
            select(runs.c.version_id).where(runs.c.version_id.isnot(None)).distinct()
        ).all()
    }
    version_ids |= _chat_version_ids(session, entity_id, visible_conversation_ids)
    labels = version_labels(session, version_ids)
    gone = _deleted_version_names(rpc_manager, project_id, entity_id, version_ids - labels.keys())
    return [
        {'id': version_id, 'name': labels.get(version_id, gone.get(version_id)), 'deleted': version_id not in labels}
        for version_id in sorted(version_ids)
    ]


def _schedule_facets(session, entity_id: int, visible_conversation_ids) -> list[dict]:
    """The schedules and webhooks the caller's visible runs of this entity came from, by name.

    Only schedules that still exist are listed. A deleted schedule that still has visible runs is not listed yet:
    the run row keeps only the schedule id, so its name cannot be shown (open gap, see the report).
    """
    rows = session.execute(
        select(EntitySchedule.id, EntitySchedule.name, EntitySchedule.trigger_kind)
        .join(EntityScheduleRun, EntityScheduleRun.schedule_id == EntitySchedule.id)
        .where(
            EntitySchedule.application_id == entity_id,
            EntityScheduleRun.conversation_id.in_(visible_conversation_ids),
        )
        .distinct()
        .order_by(EntitySchedule.name)
    ).all()
    return [{'id': sid, 'name': name, 'trigger_kind': kind, 'deleted': False} for sid, name, kind in rows]


def _tool_facets(session, entity_id: int, visible_conversation_ids) -> list[str]:
    """The tool names called in this entity's visible runs (AC-45): the options of an MCP's Event filter.

    Scoped to the entity like the versions and schedules: a tool called only by another agent or toolkit is not listed.
    """
    names = session.execute(
        select(MessageTraceStep.tool_name)
        .join(ConversationMessageGroup, MessageTraceStep.message_group_id == ConversationMessageGroup.id)
        .where(
            ConversationMessageGroup.conversation_id.in_(visible_conversation_ids),
            ConversationMessageGroup.conversation_id.in_(_entity_conversations(entity_id)),
            MessageTraceStep.kind == 'tool_call',
            MessageTraceStep.tool_name.isnot(None),
        )
        .distinct()
        .order_by(MessageTraceStep.tool_name)
    ).scalars().all()
    return list(names)


def run_facets(session, rpc_manager, project_id: int, entity_id: int, visible_conversation_ids) -> dict:
    """Every filter option of a page in one read, limited to the caller's visible conversations.

    `visible_conversation_ids` is a SELECT of the conversation ids the caller may list, used as a subquery so the
    page never holds those ids in memory. `rpc_manager` reaches the usage plugin, which names deleted versions.
    """
    return {
        'versions': _version_facets(session, rpc_manager, project_id, entity_id, visible_conversation_ids),
        'schedules': _schedule_facets(session, entity_id, visible_conversation_ids),
        'tools': _tool_facets(session, entity_id, visible_conversation_ids),
    }


__all__ = ['run_facets']
