"""The tool names a Run History `tool_name` filter may name for one MCP toolkit (EliteaAI/elitea_issues#7854, AC-47a).

A value that is not a tool of the MCP is a 400, never an empty page: an empty page cannot be told from a real tool
that has no runs. Conversation `meta` is user-writable (§6), so the allowed names come from the toolkit itself and
from the trace steps of the toolkit's own runs, never from the filter value or the run's meta.
"""
from sqlalchemy import String, cast, select

from ..models.conversation import Conversation
from ..models.elitea_tools import EliteATool
from ..models.enums.all import ParticipantTypes
from ..models.message_group import ConversationMessageGroup
from ..models.message_trace_step import MessageTraceStep


def _selected_tools(session, toolkit_id: int) -> set[str]:
    """The tools the toolkit offers today (its selected tools); empty when the toolkit is gone."""
    settings = session.execute(select(EliteATool.settings).where(EliteATool.id == toolkit_id)).scalar()
    selected = settings.get('selected_tools') if isinstance(settings, dict) else None
    return {name for name in selected if isinstance(name, str)} if isinstance(selected, list) else set()


def _called_tools(session, toolkit_id: int) -> set[str]:
    """The tools the toolkit's own runs called, so a tool deselected since still filters its old runs.

    Scoped by the participant type as well as the id: an agent can have the same number as the toolkit.
    """
    toolkit_runs = select(Conversation.id).where(
        Conversation.meta.has_key('single_participant'),
        Conversation.meta['single_participant']['entity_name'].astext == ParticipantTypes.toolkit.value,
        cast(Conversation.meta['single_participant']['entity_meta']['id'].astext, String) == str(toolkit_id),
    )
    names = session.execute(
        select(MessageTraceStep.tool_name)
        .join(ConversationMessageGroup, MessageTraceStep.message_group_id == ConversationMessageGroup.id)
        .where(
            ConversationMessageGroup.conversation_id.in_(toolkit_runs),
            MessageTraceStep.kind == 'tool_call',
            MessageTraceStep.tool_name.isnot(None),
        )
        .distinct()
    ).scalars().all()
    return set(names)


def unknown_tool_names(requested: list[str], allowed: set[str]) -> list[str]:
    """The requested names that are not allowed, in the order asked."""
    return [name for name in requested if name not in allowed]


def toolkit_tool_names(session, toolkit_id: int) -> set[str]:
    """Every name a tool_name filter on this MCP toolkit may carry, read in the session's own project."""
    return _selected_tools(session, toolkit_id) | _called_tools(session, toolkit_id)


__all__ = ['toolkit_tool_names', 'unknown_tool_names']
