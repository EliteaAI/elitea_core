"""The status of a run row in Run History (EliteaAI/elitea_issues#7682, AC-24, AC-25).

A run with a schedule run record shows that record's status. A plain chat, API or MCP run has no record, so its status
is worked out from data already stored:

1. a schedule run record          -> its stored status
2. the chat has a live task        -> running
3. the last answer waits on a person: a pending HITL card or toolkit sign-in (#7814) -> waiting_for_approval
4. the last answer was refused by an input guardrail -> blocked
5. the last answer's group is flagged is_error -> failed
6. an immediate stop removed all message groups and marked the conversation -> failed
7. otherwise                       -> success

A pause is stored on the answer's meta (``hitl_interrupt`` / ``hitl_interrupts``, ``authorization_requests``) and
removed when it is answered or rejected, when the run is stopped or times out, and when the answer is regenerated, so a
stored pause is a run still waiting. A run without a schedule record has no approval deadline: a pause nobody answers
keeps the row waiting until one of those happens (a schedule run expires after ``approval_wait_hours``).

A stopped chat run with no final answer is failed; a stopped chat run with a produced answer remains successful.
The display (`run_outcomes`) and the filter (`outcome_condition`) apply the same rule, so a filter never lists a run
its row would show differently.
"""
from sqlalchemy import Integer, and_, cast, exists, func, or_, select
from sqlalchemy.orm import aliased

from ..models.conversation import Conversation
from ..models.entity_schedule import EntityScheduleRun
from ..models.message_group import ConversationMessageGroup
from ..models.message_trace_step import MessageTraceStep
from .running_conversations import is_live_run

RUNNING = 'running'
WAITING = 'waiting_for_approval'
FAILED = 'failed'
SUCCESS = 'success'
BLOCKED = 'blocked'


def _last_group_id_subquery():
    """The id of each conversation's last message group, found once and reused by every condition below."""
    group = aliased(ConversationMessageGroup)
    return (
        select(func.max(group.id))
        .where(group.conversation_id == Conversation.id)
        .correlate(Conversation)
        .scalar_subquery()
    )


def _last_answer_blocked_condition():
    """The last group was refused by an input guardrail: a policy block, reported as Blocked, not Failed (review)."""
    return exists().where(
        ConversationMessageGroup.id == _last_group_id_subquery(),
        ConversationMessageGroup.meta['input_guardrail'].isnot(None),
    ).correlate(Conversation)


def _has_pending_pause(meta) -> bool:
    """The answer meta holds a pause nobody answered yet: a HITL card or a toolkit sign-in."""
    meta = meta if isinstance(meta, dict) else {}
    plural = meta.get('hitl_interrupts')
    return (isinstance(meta.get('hitl_interrupt'), dict)
            or (isinstance(plural, list) and len(plural) > 0)
            or bool(meta.get('authorization_requests')))


def _last_answer_waiting_condition():
    """The SQL of `_has_pending_pause` on the conversation's last message group."""
    meta = ConversationMessageGroup.meta
    non_empty = lambda key: and_(  # noqa: E731
        func.jsonb_typeof(meta[key]) == 'array', func.jsonb_array_length(meta[key]) > 0)
    return exists().where(
        ConversationMessageGroup.id == _last_group_id_subquery(),
        or_(func.jsonb_typeof(meta['hitl_interrupt']) == 'object',
            non_empty('hitl_interrupts'), non_empty('authorization_requests')),
    ).correlate(Conversation)


def _last_answer_failed_condition():
    """The conversation's last message group ended with an unrecovered run error.

    An errored trace step is retained as run log detail, but is not itself a run failure. It can belong to a tool
    call that a later agent or pipeline node recovered from. A group the input guardrail refused is not a failure
    here (see `_last_answer_blocked_condition`). An immediate stop can remove every message group, so its status is
    kept on the conversation and only applies while the conversation has no groups.
    """
    flagged_group_error = exists().where(
        ConversationMessageGroup.id == _last_group_id_subquery(),
        ConversationMessageGroup.meta['is_error'].as_boolean().is_(True),
    ).correlate(Conversation)
    stopped_without_groups = and_(
        Conversation.meta['run_history_status'].astext.is_not_distinct_from(FAILED),
        ~exists().where(
            ConversationMessageGroup.conversation_id == Conversation.id,
        ).correlate(Conversation),
    )
    return and_(or_(flagged_group_error, stopped_without_groups), ~_last_answer_blocked_condition())


def _has_live_run_condition():
    """The conversation has a live run: the same rule as the list spinner (running_conversations.is_live_run)."""
    return exists().where(
        ConversationMessageGroup.conversation_id == Conversation.id,
        is_live_run(),
    ).correlate(Conversation)


def _linked_record_condition(*extra):
    """A conversation whose meta names a schedule run record that points back to it (the display's rule).

    The display (`_schedule_runs`) reads the run only through `meta.schedule_run_id` and only when the run's own
    conversation_id is this conversation. The filter uses the same two links, so a row and its filter agree. The
    subquery drops NULL conversation ids, which would otherwise make a NOT IN test NULL for every row.
    """
    run_id = cast(Conversation.meta['schedule_run_id'].astext, Integer)
    return Conversation.id.in_(
        select(EntityScheduleRun.conversation_id).where(
            EntityScheduleRun.id == run_id,
            EntityScheduleRun.conversation_id.isnot(None),
            *extra,
        )
    )


def _record_status_condition(outcome: str):
    """The conversation has its own schedule run record with this status."""
    return _linked_record_condition(EntityScheduleRun.status == outcome)


def _without_record_condition():
    """The conversation has no linked schedule run record, so it is a plain chat, API or MCP run."""
    return ~_linked_record_condition()


def outcome_condition(outcome: str):
    """A SQL condition on a conversation row: its derived outcome is `outcome` (the rule in the module docstring).

    Mirrors `run_outcomes`. A row with a record is matched by the record's status; a row without one by the chat
    rules. Each branch is parenthesised so AND and OR never mix.
    """
    record_match = _record_status_condition(outcome)
    plain = _without_record_condition()
    not_live = ~_has_live_run_condition()
    settled = and_(plain, not_live, ~_last_answer_waiting_condition())  # ended: not live, not waiting
    if outcome == RUNNING:
        return or_(record_match, and_(plain, _has_live_run_condition()))
    if outcome == WAITING:
        return or_(record_match, and_(plain, not_live, _last_answer_waiting_condition()))
    if outcome == BLOCKED:
        return or_(record_match, and_(settled, _last_answer_blocked_condition()))
    if outcome == FAILED:
        return or_(record_match, and_(settled, _last_answer_failed_condition()))
    if outcome == SUCCESS:
        return or_(
            record_match,
            and_(settled, ~_last_answer_failed_condition(), ~_last_answer_blocked_condition()),
        )
    # Any other stored schedule status (skipped) is matched by its record alone
    return record_match


def run_outcomes(session, conversation_ids, statuses_by_conversation) -> dict[int, str]:
    """The outcome of each conversation, for the display; one batched read bounded by the page.

    `statuses_by_conversation` maps a conversation id to its schedule run status, for rows that have a record.
    The rule is the filter's (`outcome_condition`): the last message group decides failed or blocked, and it is read
    once here, with its guardrail marker and run-error flag, not one query per condition.
    """
    ids = [i for i in conversation_ids if i is not None]
    if not ids:
        return {}
    running = set(
        row[0] for row in session.query(ConversationMessageGroup.conversation_id).filter(
            ConversationMessageGroup.conversation_id.in_(ids), is_live_run(),
        ).distinct().all()
    )
    last_group = (
        select(
            ConversationMessageGroup.conversation_id.label('conversation_id'),
            func.max(ConversationMessageGroup.id).label('id'),
        )
        .where(ConversationMessageGroup.conversation_id.in_(ids))
        .group_by(ConversationMessageGroup.conversation_id)
        .subquery()
    )
    last = session.query(
        Conversation.id,
        ConversationMessageGroup.meta,
        Conversation.meta['run_history_status'].astext,
    ).outerjoin(
        last_group, last_group.c.conversation_id == Conversation.id,
    ).outerjoin(
        ConversationMessageGroup, ConversationMessageGroup.id == last_group.c.id,
    ).filter(
        Conversation.id.in_(ids),
    ).all()
    last_by_conv = {row[0]: row for row in last}
    outcomes = {}
    for conv_id in ids:
        if conv_id in statuses_by_conversation:
            outcomes[conv_id] = statuses_by_conversation[conv_id]
        elif conv_id in running:
            outcomes[conv_id] = RUNNING
        else:
            outcomes[conv_id] = _outcome_of_last_group(last_by_conv.get(conv_id))
    return outcomes


def _outcome_of_last_group(row) -> str:
    """The chat rule for the last group: a pause is Waiting, a guardrail block Blocked, a failure Failed, else Success."""
    if row is None:
        return SUCCESS
    _conv_id, group_meta = row[:2]
    conversation_status = row[2] if len(row) > 2 else None
    if group_meta is None and conversation_status == FAILED:
        return FAILED
    meta = group_meta or {}
    if _has_pending_pause(meta):
        return WAITING
    if meta.get('input_guardrail') is not None:
        return BLOCKED
    if meta.get('is_error') is True:
        return FAILED
    return SUCCESS


def tool_names_by_conversation(session, conversation_ids) -> dict[int, list[str]]:
    """The tool names called in each conversation, in call order, without repeats (AC-44, AC-47a).

    One query bounded by the page's conversation ids. Only tool-call steps count; a conversation with none gets no
    entry.
    """
    ids = [i for i in conversation_ids if i is not None]
    if not ids:
        return {}
    # One row per (conversation, tool), keeping the first call's time: the repeats are removed in SQL, not in Python,
    # so a long run with thousands of steps sends only its distinct tools
    first_call = func.min(MessageTraceStep.started_at).label('first_call')
    rows = session.query(
        ConversationMessageGroup.conversation_id,
        MessageTraceStep.tool_name,
        first_call,
    ).join(
        MessageTraceStep, MessageTraceStep.message_group_id == ConversationMessageGroup.id,
    ).filter(
        ConversationMessageGroup.conversation_id.in_(ids),
        MessageTraceStep.kind == 'tool_call',
        MessageTraceStep.tool_name.isnot(None),
        MessageTraceStep.tool_name != '',
    ).group_by(
        ConversationMessageGroup.conversation_id,
        MessageTraceStep.tool_name,
    ).order_by(
        ConversationMessageGroup.conversation_id,
        first_call,
        MessageTraceStep.tool_name,
    ).all()
    names: dict[int, list[str]] = {}
    for conv_id, tool_name, _first in rows:
        names.setdefault(conv_id, []).append(tool_name)
    return names


def tool_name_condition(tool_names: list[str]):
    """A conversation whose tool calls include one of these names (OR across the names)."""
    step = aliased(MessageTraceStep)
    group = aliased(ConversationMessageGroup)
    return exists().where(
        group.conversation_id == Conversation.id,
        step.message_group_id == group.id,
        step.kind == 'tool_call',
        step.tool_name.in_(tool_names),
    ).correlate(Conversation)


__all__ = ['outcome_condition', 'run_outcomes', 'tool_names_by_conversation', 'tool_name_condition',
           'RUNNING', 'FAILED', 'SUCCESS', 'WAITING']
