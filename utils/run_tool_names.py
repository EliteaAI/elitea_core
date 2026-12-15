"""Which `tool_name` values a Run History filter on one MCP toolkit may carry (EliteaAI/elitea_issues#7854, AC-47a).

A value that is not a tool of the MCP is a 400, never an empty page: an empty page cannot be told from a real tool
that has no runs. Conversation `meta` is user-writable (§6), so the allowed names come from the toolkit itself and
from the trace steps of the toolkit's own runs, never from the filter value or the run's meta.

The check is cheap on the usual path: the toolkit's `selected_tools` is one primary key lookup, and the run history is
read only for the names it does not hold (a tool deselected since, or a typo), limited to those names.
"""
from sqlalchemy import select

from ..models.conversation import Conversation
from ..models.elitea_tools import EliteATool
from ..models.enums.all import ParticipantTypes
from ..models.message_group import ConversationMessageGroup
from ..models.message_trace_step import MessageTraceStep


def _selected_tools(session, toolkit_id: int) -> set[str] | None:
    """The tools the toolkit offers today, or None when they cannot be listed from the row.

    None means: the toolkit is not in this project (a shared or public one lives in another), or its `selected_tools`
    is missing or empty, which means "every tool". Then the names cannot be checked, and checking them against the
    called tools only would reject a real tool that has no runs yet.
    """
    settings = session.execute(select(EliteATool.settings).where(EliteATool.id == toolkit_id)).scalar()
    selected = settings.get('selected_tools') if isinstance(settings, dict) else None
    names = {name for name in selected if isinstance(name, str)} if isinstance(selected, list) else set()
    return names or None


def _called_tools(session, toolkit_id: int, names: list[str], visible_ids) -> set[str]:
    """Of these names, the ones the toolkit's own runs called, so a tool deselected since still filters its old runs.

    Limited to the runs the caller may list (`visible_ids`, the list's own visibility), so the answer never tells
    whether a tool was called in someone else's private run. Scoped by the participant type as well as the id: an
    agent can have the same number as the toolkit.
    """
    toolkit_runs = select(Conversation.id).where(
        Conversation.meta.has_key('single_participant'),
        Conversation.meta['single_participant']['entity_name'].astext == ParticipantTypes.toolkit.value,
        Conversation.meta['single_participant']['entity_meta']['id'].astext == str(toolkit_id),
    )
    found = session.execute(
        select(MessageTraceStep.tool_name)
        .join(ConversationMessageGroup, MessageTraceStep.message_group_id == ConversationMessageGroup.id)
        .where(
            ConversationMessageGroup.conversation_id.in_(toolkit_runs),
            ConversationMessageGroup.conversation_id.in_(visible_ids),
            MessageTraceStep.kind == 'tool_call',
            MessageTraceStep.tool_name.in_(names),
        )
        .distinct()
    ).scalars().all()
    return set(found)


def unknown_tool_names(session, toolkit_id: int, requested: list[str], visible_ids) -> list[str]:
    """The requested names that are not tools of this MCP toolkit, in the order asked; empty when all are known.

    `session` is the caller's own project: a toolkit that lives in another project is not read, so its names are not
    checked and its tool list is not revealed. `visible_ids` is a SELECT of the conversation ids the caller may list.
    """
    selected = _selected_tools(session, toolkit_id)
    if selected is None:
        return []
    missing = [name for name in requested if name not in selected]
    if not missing:
        return []
    called = _called_tools(session, toolkit_id, missing, visible_ids)
    return [name for name in missing if name not in called]


__all__ = ['unknown_tool_names']
