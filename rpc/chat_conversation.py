import datetime
import time
import uuid
from typing import get_args

from pylon.core.tools import web, log
from tools import db, config as c, auth, serialize, rpc_tools, MinioClient

from sqlalchemy import desc, asc, Integer, String, and_, or_, cast, false, func, select
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.orm import selectinload

from ..models.conversation import Conversation
from ..models.folder import ConversationFolder
from ..models.entity_schedule import ACTIVE_STATUSES, RUN_FORM, EntitySchedule, EntityScheduleRun
from ..models.enums.all import ParticipantTypes, SELF_MODELLED_PARTICIPANTS
from ..models.participants import Participant, ParticipantMapping
from ..models.pd.conversation import ConversationListExtended, ConversationDetails, ScheduleRunRef, drop_run_keys
from ..models.pd.participant import ParticipantCreate, ParticipantEntityUser
from ..models.pd.message import MessageGroupDetail
from ..models.pd.schedule_list import ExecutionType
from ..models.message_group import ConversationMessageGroup
from ..models.message_items.text import TextMessageItem
from ..utils.running_conversations import running_conversation_ids
from ..utils.run_tool_names import unknown_tool_names
from ..utils.run_outcome import (
    outcome_condition,
    run_outcomes,
    tool_name_condition,
    tool_names_by_conversation,
)
from ..utils.schedule_runs import run_decider_id, schedule_owner_ids, schedules_needing_owner
from ..utils.schedule_test_runs import UNDEFINED_COLUMN, error_code
from ..utils.conversation_utils import (
    get_conversation_details,
    calculate_conversation_durations_batch,
    resolve_persona_instructions,
    reresolve_persona_instructions
)
from ..utils.participant_utils import add_participant_to_conversation
from ..utils.skill_run_history import chat_skill_runs, openable_skill_chat_ids, skill_run_started_at
from ..utils.chat_feature_flags import get_context_manager_feature_flag
from ..utils.context_analytics import merge_meta_expression, set_context_strategy
from ..utils.chat_usage import strip_server_owned_meta
from ..utils.internal_tools import get_default_attachment_bucket
from ..utils.skill_scratch import index_conversation_scratch, remove_conversation_scratch, remove_indexed_scratch
from ..utils.context_window import new_chat_window_mode
from ..utils.exceptions import InputGuardrailBlockedError, PoolSaturationError
from ..utils.model_defaults import creation_llm_settings, chat_request_default

# Hard cap on page size: defence-in-depth against unbounded IN(...) lists in
# the per-page aggregation queries below. UI default is 10; support_assistant
# and CLI tools may pass larger values, but anything above this is rejected
# silently rather than fanning into a heavy GROUP BY.
LIST_CONVERSATIONS_MAX_LIMIT = 100


def _as_values(value) -> list:
    """A filter value as a list: a single value is one item, a list is kept (OR within the filter)."""
    return list(value) if isinstance(value, (list, tuple, set)) else [value]


def _any_of(column, value):
    """The column equals one of the values: a single value keeps today's `=` (AC-48)."""
    values = _as_values(value)
    if len(values) == 1:
        return column == values[0]
    return column.in_(values)


def _execution_type_condition(execution_type: str):
    """The rows whose list execution_type is this value: the same rule as ConversationListExtended reads it.

    A stored known type is kept, `schedule_test` included (it reads as schedule_manual); a row without one
    is scheduled when meta.scheduled_run is JSON true, and a plain chat otherwise. Only the types without a
    run record (ExecutionType) are accepted: the others are run options.
    """
    # Late import: that module loads the DB models
    from ..utils.pipeline_execution import TriggerType
    if execution_type not in get_args(ExecutionType):
        raise ValueError(f'Unknown execution type: {execution_type!r}')
    stored = Conversation.meta['execution_type'].astext
    if execution_type != TriggerType.CHAT:
        return stored == execution_type
    scheduled_run = Conversation.meta['scheduled_run']
    return or_(
        stored == TriggerType.CHAT,
        and_(
            or_(stored.is_(None), stored.notin_((*TriggerType.VALUES, 'schedule_test'))),
            # Null-safe "not JSON true": a missing key, a string "true" or any other value is not a scheduled run
            or_(func.jsonb_typeof(scheduled_run).is_distinct_from('boolean'),
                scheduled_run.astext.is_distinct_from('true')),
        ),
    )


def _visible_conversation_ids(session, user_id: int, is_admin: bool):
    """Public chats and those the caller is in; a project admin also sees everyone's runs (#6927), but not other
    people's private chats (#7757)."""
    own = session.query(Participant.id).filter(
        Participant.entity_name == ParticipantTypes.user.value,
        Participant.entity_meta['id'].astext.cast(Integer) == user_id,
    ).subquery()
    visible = [Conversation.is_private == False, Participant.id.in_(own)]  # noqa: E712
    if is_admin:
        people = session.query(Participant.id).filter(
            Participant.entity_name == ParticipantTypes.user.value,
        ).subquery()
        visible.append(and_(Conversation.meta.has_key('single_participant'), Participant.id.in_(people)))
    return session.query(Conversation.id).distinct().join(
        ParticipantMapping, Conversation.id == ParticipantMapping.conversation_id,
    ).join(
        Participant, Participant.id == ParticipantMapping.participant_id,
    ).filter(or_(*visible)).subquery()


def _schedule_runs(session, conversations) -> dict[int, dict]:
    """The run record of each run row, keyed by conversation id (CR-22, US-38 D6).

    One query bounded by the page's run ids (at most LIST_CONVERSATIONS_MAX_LIMIT); the schedule name is read live,
    so a rename shows at once. A second bounded query reads the form name of the runs without a schedule. A row
    whose meta has no integer run id, whose run is gone, or whose run belongs to another conversation, gets no entry.
    """
    run_of = {}
    for conv in conversations:
        run_id = (conv.meta or {}).get('schedule_run_id')
        if isinstance(run_id, int) and not isinstance(run_id, bool):
            run_of[conv.id] = run_id
    if not run_of:
        return {}
    # Meta is user-writable: a run counts only when its own conversation_id names this conversation
    run_rows = (
        session.query(EntityScheduleRun.id, EntityScheduleRun.conversation_id, EntityScheduleRun.schedule_id,
                      EntitySchedule.name, EntityScheduleRun.status, EntityScheduleRun.trigger,
                      EntityScheduleRun.requested_by)
        .outerjoin(EntitySchedule, EntitySchedule.id == EntityScheduleRun.schedule_id)
        .filter(EntityScheduleRun.id.in_(set(run_of.values())),
                EntityScheduleRun.conversation_id.in_(list(run_of)))
        .all()
    )
    # A Test Run has no schedule row: its name comes from the saved form. The form column exists only after
    # the admin task ran, so it is read in its own query, and only when a run without a schedule is on the page.
    form_names = {}
    test_run_ids = [row[0] for row in run_rows if row[2] is None]
    if test_run_ids:
        try:
            # A failed SELECT aborts the PostgreSQL transaction and every later read of the request would fail
            # with it: the savepoint rolls back only this query.
            with session.begin_nested():
                form_names = dict(
                    session.query(EntityScheduleRun.id, RUN_FORM['name'].astext)
                    .filter(EntityScheduleRun.id.in_(test_run_ids))
                    .all()
                )
        except ProgrammingError as e:
            if error_code(e) != UNDEFINED_COLUMN:
                raise
            log.warning('Run History: the form column of entity_schedule_runs is missing, '
                        'Test Runs are listed without a name')
    deciders = _run_deciders(session, run_rows)
    runs = {
        (run_id, conversation_id): ScheduleRunRef(
            id=run_id, schedule_id=schedule_id,
            schedule_name=name if schedule_id is not None else form_names.get(run_id),
            status=status, trigger=trigger, decider_id=deciders.get(run_id),
        ).model_dump()
        for run_id, conversation_id, schedule_id, name, status, trigger, _requested_by in run_rows
    }
    return {conv_id: runs[(run_id, conv_id)] for conv_id, run_id in run_of.items() if (run_id, conv_id) in runs}


def _run_deciders(session, run_rows) -> dict[int, int | None]:
    """The user who answers the pause of each run row, keyed by run id; an ended schedule run has none.

    A Test run is decided by its starter (`requested_by`, already read). A schedule run that is running or waiting
    is read by one query bounded by the page's run ids, with the same rule as the decision check
    (`run_decider_id`, with the owners of `schedule_owner_ids`): a run can pause after the list loaded, so a running run gets its decider too.
    A failed read leaves the affected runs without a decider (their buttons stay off); it never fails the list.
    The runs without a start line get their live owner from one more query for all of them, in its own savepoint:
    when it fails, the runs that have a start line keep their decider.
    """
    deciders = {row.id: row.requested_by for row in run_rows if row.schedule_id is None}
    live_ids = [row.id for row in run_rows if row.schedule_id is not None and row.status in ACTIVE_STATUSES]
    if not live_ids:
        return deciders
    try:
        # A failed SELECT aborts the PostgreSQL transaction and every later read of the request would fail
        # with it: each savepoint rolls back only its own read.
        with session.begin_nested():
            live_runs = (
                session.query(EntityScheduleRun.id, EntityScheduleRun.schedule_id, EntityScheduleRun.requested_by,
                              EntityScheduleRun.events)
                .filter(EntityScheduleRun.id.in_(live_ids))
                .all()
            )
    except Exception:  # noqa: BLE001 -- the buttons are a convenience: the list of runs must still load
        log.warning('Run History: the decider of %s run(s) was not read', len(live_ids), exc_info=True)
        return deciders
    owners = {}
    needing_owner = schedules_needing_owner(live_runs)
    if needing_owner:  # no savepoint when every run has a start line: nothing is read
        try:
            with session.begin_nested():
                owners = schedule_owner_ids(session, needing_owner)
        except Exception:  # noqa: BLE001 -- same: a run without a start line stays without a decider
            log.warning('Run History: the live owners of %s schedule(s) were not read', len(needing_owner),
                        exc_info=True)
    deciders.update({run.id: run_decider_id(session, run, owners) for run in live_runs})
    return deciders


# The usage call of the complexity filter: a wide period (usage keeps a bounded window) and a bounded wait. The wait
# must stay clearly shorter than the API's wait for this whole list call (10 s), so a slow usage answers
# complexity_unavailable (503) before the API gives up with a generic error.
RPC_TIMEOUT_SECONDS = 5
COMPLEXITY_FROM = datetime.datetime(2000, 1, 1, tzinfo=datetime.timezone.utc)
COMPLEXITY_TO = datetime.datetime(2100, 1, 1, tzinfo=datetime.timezone.utc)

def _complexity_conversation_ids(rpc_manager, labels, entity_id, entity_project_id, project_id=None):
    """The conversation uuids of an entity's runs with one of the complexity labels, from usage (BE-2).

    Returns (uuids, truncated), where truncated says usage held more runs than it returned (it returns the newest
    ones). Returns None when the labels are not available: the entity is unknown, usage failed, or the feature is
    off ("skipped"), so the list says so instead of showing an empty page as "no run matches". The period is every
    run the entity keeps (usage retains a bounded window). `project_id` is the project whose conversations are
    listed: usage's indexes start with it, so naming it keeps the lookup on them.
    """
    if entity_id is None or entity_project_id is None:
        return None
    try:
        result = rpc_manager.timeout(RPC_TIMEOUT_SECONDS).usage_complexity_conversations_by_label(
            entity_project_id, entity_id, COMPLEXITY_FROM, COMPLEXITY_TO, labels, project_id=project_id,
        )
    except Exception:  # pylint: disable=W0703
        log.exception('complexity filter: the usage call failed')
        return None
    if not isinstance(result, dict) or 'conversation_ids' not in result or result.get('skipped'):
        return None
    uuids = []
    for value in result['conversation_ids']:
        try:
            uuids.append(uuid.UUID(str(value)))
        except ValueError:  # usage stores the id as text; one that is not a uuid cannot be a conversation here
            continue
    return uuids, bool(result.get('truncated'))


class RPC:
    @web.rpc("chat_get_conversation_details", "get_conversation_details_rpc")
    def get_conversation_details_rpc(
        self,
        project_id: int,
        conversation_id: int,
        user_id: int = None,
        include_participants: bool = True,
        include_message_groups: bool = True,
        check_ownership: bool = True,
        messages_limit: int = 100,
        messages_offset: int = 0,
        sort_order: str = 'acs',
        return_json: bool = False,
    ) -> dict | str | None:
        """
        Get full conversation details with participants and message groups.

        This is the rich version that includes:
        - Conversation metadata
        - All participants with entity_settings
        - User names/avatars
        - Recent message groups (last 100)
        - Access control checks

        Args:
            project_id: The project ID
            conversation_id: The ID of the conversation
            user_id: Optional user ID for access control (if None, no user-specific filtering)
            include_participants: Whether to include participant details (default True)
            include_message_groups: Whether to include message groups (default True)
            messages_limit: Maximum number of message groups to return (default 15)
            messages_offset: Number of message groups to skip (default 0)
            sort_order: Sort order (default 'acs')

        Returns:
            Dict containing full conversation details or None if not found/unauthorized
        """
        with db.get_session(project_id) as session:
            try:
                result: ConversationDetails = get_conversation_details(
                    session=session,
                    conversation_id=conversation_id,
                    project_id=project_id,
                    user_id=user_id,
                    check_ownership=check_ownership,
                    messages_limit=messages_limit,
                    messages_offset=messages_offset,
                    sort_order=sort_order,
                )

                if not result:
                    return None

                # Heavy fields callers may opt out of.
                exclude = set()
                if not include_participants:
                    exclude.add('participants')
                if not include_message_groups:
                    exclude.add('message_groups')

                # Fast path: single pydantic-core (rust) pass, skips serialize() re-walk.
                if return_json:
                    return result.model_dump_json(exclude=exclude or None)

                serialized = serialize(result)
                for field in exclude:
                    serialized.pop(field, None)
                return serialized

            except Exception as e:
                log.error(f"Error getting conversation details: {str(e)}")
                return None

    @web.rpc("chat_update_conversation_meta", "update_conversation_meta")
    def update_conversation_meta(self, project_id: int, conversation_id: int, meta_updates: dict) -> dict:
        """
        Update conversation metadata

        Args:
            project_id: The project ID
            conversation_id: The ID of the conversation to update
            meta_updates: Dictionary of metadata updates to apply

        Returns:
            Dict containing success status and updated meta
        """
        with db.get_session(project_id) as session:
            try:
                updated = session.query(Conversation).filter(
                    Conversation.id == conversation_id
                ).update(
                    {Conversation.meta: merge_meta_expression(meta_updates)},
                    synchronize_session=False
                )
                if not updated:
                    raise Exception(f"Conversation with ID {conversation_id} not found")

                session.commit()
                row = session.query(Conversation.meta).filter(Conversation.id == conversation_id).first()
                updated_meta = (row[0] if row else None) or {}

                return {
                    "success": True,
                    "conversation_id": conversation_id,
                    "updated_meta": updated_meta
                }

            except Exception as e:
                session.rollback()
                log.error(f"Error updating conversation meta: {str(e)}")
                raise Exception(f"Failed to update conversation meta")

    @web.rpc("chat_update_conversation_rpc", "update_conversation_rpc")
    def update_conversation_rpc(
        self,
        project_id: int,
        conversation_id: int,
        name: str = None,
        instructions: str = None,
        is_private: bool = None,
        is_hidden: bool = None,
        meta: dict = None,
        attachment_participant_id: int = None,
        folder_id: int = None,
        update_folder: bool = False,
        caller_id: int = None,
        can_manage: bool = False,
    ) -> dict:
        """
        Update conversation fields.

        can_manage: the caller already passed the API's check for the owner or a manager (#7757).

        Returns dict with success status and updated conversation.
        """
        from sqlalchemy.orm.attributes import flag_modified
        from ..models.enums.all import ParticipantTypes
        from ..models.participants import Participant, ParticipantMapping
        from tools import this

        with db.get_session(project_id) as session:
            try:
                query = session.query(Conversation).filter(Conversation.id == conversation_id)
                if meta is not None or is_hidden is not None:
                    # Whole-meta write: serialize with the stream-end usage merge so it is not lost
                    query = query.with_for_update(of=Conversation)
                conversation = query.first()

                if not conversation:
                    return {'success': False, 'error': 'Conversation not found'}

                if is_private is not None:
                    from ..utils.utils import get_public_project_id
                    public_project_id = get_public_project_id()

                    if not is_private and conversation.is_private and public_project_id == project_id:
                        return {'success': False, 'error': 'Public conversation cannot exist in public project'}

                    if is_private and not conversation.is_private:
                        if caller_id is None or (conversation.author_id != caller_id and not can_manage):
                            return {'success': False, 'error': 'Only the conversation creator can restrict access'}

                    conversation.is_private = is_private

                if attachment_participant_id is not None:
                    participant_mapping = session.query(ParticipantMapping).filter(
                        ParticipantMapping.conversation_id == conversation_id,
                        ParticipantMapping.participant_id == attachment_participant_id
                    ).first()
                    if not participant_mapping:
                        return {'success': False, 'error': f'Attachment participant {attachment_participant_id} is not in conversation'}

                    participant = session.query(Participant).filter(
                        Participant.id == attachment_participant_id,
                    ).first()
                    if not participant or participant.entity_name != ParticipantTypes.toolkit.value:
                        return {'success': False, 'error': f'Participant {attachment_participant_id} is not a toolkit participant'}

                    toolkit_details = this.module.get_toolkit_by_id(
                        project_id=participant.entity_meta['project_id'],
                        toolkit_id=participant.entity_meta['id']
                    )
                    if toolkit_details.get('type') != 'artifact':
                        return {'success': False, 'error': f'Participant {attachment_participant_id} is not an artifact participant'}

                    conversation.attachment_participant_id = attachment_participant_id

                if name is not None:
                    conversation.name = name

                if instructions is not None:
                    conversation.instructions = instructions

                if meta is not None:
                    conversation.meta = conversation.meta or {}
                    conversation.meta.update(strip_server_owned_meta(drop_run_keys(dict(meta)), conversation.meta))
                    # #5392: instructions are per-persona now, but meta['default_instructions'] was
                    # baked in at creation time from the then-active persona. When the persona
                    # changes here, re-resolve it from the owner's personalization so a switched
                    # conversation stops carrying the previous persona's instructions.
                    if 'persona' in meta:
                        reresolve_persona_instructions(session, conversation, meta['persona'])
                    flag_modified(conversation, 'meta')

                if is_hidden is not None:
                    conversation.meta = conversation.meta or {}
                    conversation.meta['is_hidden'] = is_hidden
                    flag_modified(conversation, 'meta')

                if folder_id is not None or update_folder:
                    conversation.folder_id = folder_id

                session.commit()
                session.refresh(conversation)

                return {
                    'success': True,
                    'conversation': serialize(conversation),
                }

            except Exception as e:
                session.rollback()
                log.error(f"Error updating conversation: {str(e)}")
                return {'success': False, 'error': 'Failed to update conversation'}

    @web.rpc("chat_create_conversation_rpc", "create_conversation_rpc")
    def create_conversation_rpc(
        self,
        project_id: int,
        user_id: int,
        name: str = None,
        source: str = 'elitea',
        is_private: bool = True,
        meta: dict = None,
        instructions: str = None,
        add_dummy_participant: bool = True,
        apply_user_personalization: bool = True,
        apply_context_strategy: bool = True,
    ) -> dict:
        """
        Create conversation with participants and optional context strategy.

        Shared RPC for conversation creation used by:
        - elitea_core conversations API
        - support_assistant plugin
        - Future embedded assistants
        """
        user_personalization = None
        user_context_defaults = None
        user_summarization_defaults = None

        if apply_user_personalization:
            try:
                social_user = rpc_tools.RpcMixin().rpc.timeout(2).social_get_user(user_id)
                if social_user:
                    user_personalization = social_user.get('personalization')
                    user_context_defaults = social_user.get('default_context_management')
                    user_summarization_defaults = social_user.get('default_summarization')
            except Exception:
                pass

        conversation_meta = meta or {}
        effective_instructions = instructions
        context_window_mode = None
        if apply_context_strategy and get_context_manager_feature_flag(project_id):
            context_window_mode = new_chat_window_mode(project_id, user_context_defaults)

        if user_personalization:
            persona = user_personalization.get('persona')
            if persona:
                conversation_meta['persona'] = persona
            # Resolve the instructions for the selected persona (#5392); '' means no override.
            selected_instructions = resolve_persona_instructions(user_personalization, persona)
            if selected_instructions:
                conversation_meta['default_instructions'] = selected_instructions
                if not effective_instructions:
                    effective_instructions = selected_instructions

        with db.get_session(project_id) as session:
            conversation = Conversation(
                name=name or 'New conversation',
                source=source,
                is_private=is_private,
                meta=conversation_meta,
                instructions=effective_instructions,
                author_id=user_id,
            )
            session.add(conversation)
            session.flush()

            user_participant_data = ParticipantCreate(
                entity_name=ParticipantTypes.user,
                entity_meta=ParticipantEntityUser(id=user_id),
                entity_settings={'llm_settings': creation_llm_settings(project_id, surface='chat')},
            )
            add_participant_to_conversation(
                project_id=project_id,
                session=session,
                participant=user_participant_data,
                conversation=conversation,
                initiator_id=user_id
            )
            session.flush()

            if add_dummy_participant:
                dummy_participant_data = ParticipantCreate(
                    entity_name=ParticipantTypes.dummy,
                    entity_meta={}
                )
                add_participant_to_conversation(
                    project_id=project_id,
                    session=session,
                    participant=dummy_participant_data,
                    conversation=conversation,
                    initiator_id=user_id
                )
                session.flush()

            context_strategy = None
            if context_window_mode is not None:
                context_strategy = set_context_strategy(
                    project_id=project_id,
                    conversation_id=conversation.id,
                    user_context_defaults=user_context_defaults,
                    user_summarization_defaults=user_summarization_defaults,
                    context_window_mode=context_window_mode,
                )

            session.commit()
            session.expire_all()

            result: ConversationDetails = get_conversation_details(
                session, conversation.id, project_id, user_id
            )
            serialized = serialize(result)

            if context_strategy and 'meta' in serialized:
                serialized['meta']['context_strategy'] = context_strategy

            return serialized

    @web.rpc("chat_list_conversations_rpc", "list_conversations_rpc")
    def list_conversations_rpc(
        self,
        project_id: int,
        user_id: int,
        source: str = None,
        query: str = None,
        limit: int = 10,
        offset: int = 0,
        sort_by: str = 'created_at',
        sort_order: str = 'desc',
        include_hidden: bool = False,
        is_admin: bool = False,
        participant_id: int = None,
        entity_name: str = None,
        entity_project_id: int = None,
        schedule_id: int | list[int] | None = None,
        run_status: str | list[str] | None = None,
        run_trigger: str | list[str] | None = None,
        run_version_id: int | list[int] | None = None,
        execution_type: str | list[str] | None = None,
        run_outcome: list[str] | None = None,
        tool_name: list[str] | None = None,
        complexity: list[str] | None = None,
    ) -> dict:
        """
        List conversations with filtering, sorting, and pagination.

        Shared RPC for conversation listing used by:
        - elitea_core conversations API
        - support_assistant plugin (with source='support', include_hidden=True)

        Args:
            participant_id: Optional participant ID to filter by single_participant in conversation meta
            entity_project_id: Optional owner project of a skill single_participant
            schedule_id: Optional schedule ID, or a list of them; keeps the conversations of those schedules' runs
            run_status, run_trigger, run_version_id: Optional run options (`run_trigger` is a stored trigger: cron, manual, test,
                webhook); status, version and `schedule_id` combine with each other on the same run row. `run_trigger`
                webhook also keeps the runs listed as Webhook without that trigger (a sample run, an old webhook run)
            tool_name: Optional tool names called in the run. For an MCP toolkit (`entity_name` toolkit) a name that
                is not one of its tools comes back as `unknown_tool_names`, so the API can answer 400 (AC-47a)
            execution_type: Optional list execution type of the conversation (chat, api, mcp): the runs that
                have no run record. It is OR-ed with `run_trigger`: both are options of the Event filter
        """
        with db.get_session(project_id) as session:
            sorting_by = getattr(Conversation, sort_by, Conversation.created_at)
            sorting = desc if sort_order == 'desc' else asc

            distinct_conversation_subquery = _visible_conversation_ids(session, user_id, is_admin)

            base_query = session.query(Conversation).where(
                Conversation.id.in_(distinct_conversation_subquery)
            )

            if query:
                base_query = base_query.where(Conversation.name.ilike(f'%{query}%'))

            run_filters = []
            if source:
                sources = list(set(i.strip().lower() for i in source.split(',')))
                run_filters.append(Conversation.source.in_(sources))

            if not include_hidden:
                base_query = base_query.filter(
                    or_(
                        Conversation.meta['is_hidden'].astext == 'false',
                        Conversation.meta['is_hidden'].astext.is_(None)
                    )
                )

            is_skill_history = participant_id is not None and entity_name == ParticipantTypes.skill.value
            if participant_id is not None:
                filters = [
                    Conversation.meta.has_key('single_participant'),
                    # Meta is user-writable: a text compare never raises on a stored id that is not an integer
                    cast(Conversation.meta['single_participant']['entity_meta']['id'].astext, String)
                    == str(participant_id),
                ]
                if entity_name:
                    filters.append(
                        Conversation.meta['single_participant']['entity_name'].astext == entity_name,
                    )
                if is_skill_history and entity_project_id is not None:
                    filters.append(
                        cast(Conversation.meta['single_participant']['entity_meta']['project_id'].astext, String)
                        == str(entity_project_id),
                    )
                run_filters.extend(filters)

            if is_skill_history:
                base_query = base_query.filter(or_(
                    and_(*run_filters),
                    Conversation.id.in_(openable_skill_chat_ids(session, participant_id, entity_project_id, user_id)),
                ))
            elif run_filters:
                base_query = base_query.filter(*run_filters)

            if is_skill_history and sorting_by is Conversation.created_at:
                sorting_by = skill_run_started_at(session, participant_id, entity_project_id)

            # Late import: that module loads the DB models
            from ..utils.pipeline_execution import TriggerType
            version_in_meta = None
            if run_version_id is not None and participant_id is not None:
                # A test chat of the entity page has no run record: its version is the one the page wrote into the
                # chat's meta, and the table shows that one. So a version filter reads it too, but only inside one
                # entity's history (participant_id), where the entity match already narrows the rows. The meta is
                # client-writable, like the entity id that match reads: a user can only move chats they may already
                # see between the versions of that entity. Text compare, because the stored value may not be a number.
                version_in_meta = Conversation.meta['single_participant']['entity_settings'][
                    'version_id'].astext.in_([str(value) for value in _as_values(run_version_id)])

            def run_conditions(trigger_condition=None) -> list:
                conditions = []
                if schedule_id is not None:
                    conditions.append(_any_of(EntityScheduleRun.schedule_id, schedule_id))
                if run_status is not None:
                    conditions.append(_any_of(EntityScheduleRun.status, run_status))
                if trigger_condition is not None:
                    conditions.append(trigger_condition)
                if run_version_id is not None:
                    conditions.append(_any_of(EntityScheduleRun.version_id, run_version_id))
                return conditions

            def with_run_record(conditions: list):
                # One semi-join on the run row, which owns the link: the chat id column is indexed, and every
                # option must hold for the same run. Only a version alone may also read the chat's meta (above).
                record = Conversation.id.in_(select(EntityScheduleRun.conversation_id).where(*conditions))
                # A version alone also matches a chat without a record by its meta; any other run option needs the record
                only_version = len(conditions) == 1 and version_in_meta is not None
                return or_(record, version_in_meta) if only_version else record

            # The Event filter (#7852): its options are OR-ed, whether an option reads the run record (trigger) or the
            # chat's own execution type. Schedule, status and version still hold for every option.
            other_conditions = run_conditions()
            event_branches = []
            if run_trigger is not None:
                event_branches.append(with_run_record(run_conditions(_any_of(EntityScheduleRun.trigger, run_trigger))))
                if TriggerType.WEBHOOK in _as_values(run_trigger):
                    # The runs of a webhook that its run record does not tell: a sample (Test run) is stored with
                    # trigger test, and a run of the old pipeline webhook trigger has no run record at all. Both
                    # list as Webhook, so they match the option.
                    webhook_rows = Conversation.meta['execution_type'].astext == TriggerType.WEBHOOK
                    event_branches.append(
                        and_(webhook_rows, with_run_record(other_conditions)) if other_conditions else webhook_rows)
            if execution_type is not None:
                typed_rows = or_(*(_execution_type_condition(t) for t in _as_values(execution_type)))
                event_branches.append(
                    and_(typed_rows, with_run_record(other_conditions)) if other_conditions else typed_rows)
            if event_branches:
                base_query = base_query.filter(or_(*event_branches))
            elif other_conditions:
                base_query = base_query.filter(with_run_record(other_conditions))

            complexity_flags = {}
            if complexity:  # BE-2: the rows whose run has one of the complexity labels, from usage
                found = _complexity_conversation_ids(
                    self.context.rpc_manager, _as_values(complexity), participant_id, entity_project_id,
                    project_id=project_id,
                )
                if found is None:
                    return {'total': 0, 'rows': [], 'complexity_unavailable': True}
                labelled, truncated = found
                if truncated:  # usage returned only the newest runs, so the page is partial
                    complexity_flags['complexity_truncated'] = True
                # Usage names a run by the conversation uuid: typed values match the uuid column and its index
                base_query = base_query.filter(Conversation.uuid.in_(labelled) if labelled else false())
            if run_outcome:  # AC-24, AC-26: the derived status of each row, OR within the filter
                base_query = base_query.filter(or_(*(outcome_condition(o) for o in _as_values(run_outcome))))

            if tool_name:  # AC-45: a run matches when any of its tool calls matches (MCP Run History)
                if (participant_id is not None and entity_name == ParticipantTypes.toolkit.value
                        and entity_project_id in (None, project_id)):
                    # AC-47a: a name that is not a tool of this MCP is a 400, not an empty page. A toolkit of another
                    # project is not read here, so its names are not checked and its tool list is not revealed.
                    unknown = unknown_tool_names(
                        session, participant_id, _as_values(tool_name), select(distinct_conversation_subquery.c.id))
                    if unknown:
                        return {'total': 0, 'rows': [], 'unknown_tool_names': unknown}
                base_query = base_query.filter(tool_name_condition(_as_values(tool_name)))

            base_query = base_query.order_by(sorting(sorting_by))

            # Cap page size: keeps the IN(...) lists in the aggregation queries
            # below tightly bounded regardless of caller (audit issue #1).
            limit = min(max(int(limit or 0), 1), LIST_CONVERSATIONS_MAX_LIMIT)
            offset = max(int(offset or 0), 0)

            total = base_query.count()
            conversations = base_query.limit(limit).offset(offset).all()

            if not conversations:
                return {'total': total, 'rows': [], **complexity_flags}

            conv_ids = [c.id for c in conversations]
            skip_duration = bool(source and 'elitea' in source)

            # Pre-aggregate per-conversation counts in two scalar GROUP BY queries
            # instead of N per-row .count()/list accesses (audit issue #1).
            # Both queries are bounded by len(conv_ids) <= LIST_CONVERSATIONS_MAX_LIMIT
            # and project to scalar columns only — no ORM hydration.
            mg_counts: dict[int, int] = dict(
                session.query(
                    ConversationMessageGroup.conversation_id,
                    func.count(ConversationMessageGroup.id),
                )
                .filter(ConversationMessageGroup.conversation_id.in_(conv_ids))
                .group_by(ConversationMessageGroup.conversation_id)
                .all()
            )

            participants_count: dict[int, int] = {}
            users_count: dict[int, int] = {}
            for cid, ename, n in (
                session.query(
                    ParticipantMapping.conversation_id,
                    Participant.entity_name,
                    func.count(Participant.id),
                )
                .join(Participant, Participant.id == ParticipantMapping.participant_id)
                .filter(ParticipantMapping.conversation_id.in_(conv_ids))
                .group_by(ParticipantMapping.conversation_id, Participant.entity_name)
                .all()
            ):
                participants_count[cid] = participants_count.get(cid, 0) + n
                if ename == ParticipantTypes.user.value:
                    users_count[cid] = n

            durations = (
                {} if skip_duration
                else calculate_conversation_durations_batch(conv_ids, session)
            )

            schedule_runs = _schedule_runs(session, conversations)
            running_ids = running_conversation_ids(session, conv_ids)
            # AC-24: a status on every row. A record's own status; a plain chat's status from stored data.
            # Only the Run History of an entity (participant_id) draws these columns, so the sidebar and the skill
            # chat lists skip the extra reads (review: the shared list paid for them on every load).
            run_columns = participant_id is not None
            record_statuses = {conv_id: run['status'] for conv_id, run in schedule_runs.items()}
            outcomes = run_outcomes(session, conv_ids, record_statuses) if run_columns else {}
            # AC-44: the tool names of each row, for the MCP Event column (one batched read over the page)
            tools_of = tool_names_by_conversation(session, conv_ids) if run_columns else {}
            chat_runs = chat_skill_runs(
                session,
                [c.id for c in conversations if 'single_participant' not in (c.meta or {})],
                participant_id,
                entity_project_id,
            ) if is_skill_history else {}

            rows = []
            for conv in conversations:
                conv_dict = {
                    **serialize(conv),
                    "duration": -1 if skip_duration else durations.get(conv.id, 0.0),
                    "participants_count": participants_count.get(conv.id, 0),
                    "message_groups_count": mg_counts.get(conv.id, 0),
                    "users_count": users_count.get(conv.id, 0),
                    "schedule_run": schedule_runs.get(conv.id),
                    "has_running_task": conv.id in running_ids,
                    "run_status": outcomes.get(conv.id),
                    "tool_names": tools_of.get(conv.id, []),
                    **chat_runs.get(conv.id, {}),
                }
                rows.append(serialize(ConversationListExtended.model_validate(conv_dict).model_dump()))

            return {'total': total, 'rows': rows, **complexity_flags}

    @web.rpc("chat_run_history_facets_rpc", "run_history_facets_rpc")
    def run_history_facets_rpc(
        self,
        project_id: int,
        user_id: int,
        entity_id: int,
        is_admin: bool = False,
    ) -> dict:
        """The filter options of one agent's or pipeline's Run History (AC-9, AC-47a).

        The conversations are limited by the same visibility as the run list: public conversations, and those
        where the caller is a user participant (and everyone's runs, for an admin). So a filter never names a run the caller
        cannot list.
        """
        # Late import: the facets read depends on the schedule run tables only
        from ..utils.run_facets import run_facets
        with db.get_session(project_id) as session:
            visible = _visible_conversation_ids(session, user_id, is_admin)
            visible_ids = select(visible.c.id)
            return run_facets(session, self.context.rpc_manager, project_id, entity_id, visible_ids)

    @web.rpc("chat_get_conversation_by_uuid_rpc", "get_conversation_by_uuid_rpc")
    def get_conversation_by_uuid_rpc(
        self,
        project_id: int,
        conversation_uuid: str,
        user_id: int = None,
        check_ownership: bool = True,
    ) -> dict | None:
        """
        Get conversation by UUID with optional ownership verification.

        Used by support_assistant to verify conversation access before operations.
        """
        with db.get_session(project_id) as session:
            conversation = session.query(Conversation).filter(
                Conversation.uuid == conversation_uuid,
            ).first()

            if not conversation:
                return None

            if check_ownership and user_id and conversation.is_private:
                user_participant = session.query(Participant).filter(
                    Participant.entity_name == ParticipantTypes.user.value,
                    Participant.entity_meta['id'].astext.cast(Integer) == user_id,
                ).first()

                if not user_participant:
                    return None

                is_participant = session.query(ParticipantMapping).filter(
                    ParticipantMapping.conversation_id == conversation.id,
                    ParticipantMapping.participant_id == user_participant.id,
                ).first()

                if not is_participant:
                    return None

            return {
                'id': conversation.id,
                'uuid': str(conversation.uuid),
                'name': conversation.name,
                'source': conversation.source,
                'is_private': conversation.is_private,
                'meta': conversation.meta,
                'created_at': conversation.created_at.isoformat(),
                'created_at_ts': conversation.created_at.timestamp(),
            }

    @web.rpc("chat_delete_conversation_rpc", "delete_conversation_rpc")
    def delete_conversation_rpc(
        self,
        project_id: int,
        conversation_id: int = None,
        conversation_uuid: str = None,
        user_id: int = None,
        check_ownership: bool = True,
    ) -> dict:
        """
        Delete conversation by ID or UUID.

        Shared RPC for conversation deletion used by:
        - elitea_core conversations API (by ID)
        - support_assistant plugin (by UUID with ownership check)
        """
        with db.get_session(project_id) as session:
            if conversation_uuid:
                conversation = session.query(Conversation).filter(
                    Conversation.uuid == conversation_uuid,
                ).first()
            else:
                conversation = session.query(Conversation).filter(
                    Conversation.id == conversation_id,
                ).first()

            if not conversation:
                return {'success': False, 'error': 'Conversation not found'}

            if check_ownership and user_id and conversation.is_private:
                verified = self.get_conversation_by_uuid_rpc(
                    project_id=project_id,
                    conversation_uuid=str(conversation.uuid),
                    user_id=user_id,
                    check_ownership=True,
                )
                if not verified:
                    return {'success': False, 'error': 'Unauthorized'}

            try:
                mc = MinioClient.from_project_id(project_id)
                bucket_name = f'conversation_{conversation.uuid}'
                mc.remove_bucket(bucket_name)
            except Exception:
                pass
            try:
                remove_conversation_scratch(project_id, str(conversation.uuid))
            except Exception:  # noqa: BLE001 -- a storage hiccup must not keep the conversation
                log.warning('delete_conversation_rpc: scratch of %s not removed', conversation.uuid, exc_info=True)

            session.delete(conversation)
            session.commit()

            return {'success': True}

    @web.rpc("chat_delete_conversations_rpc", "delete_conversations_rpc")
    def delete_conversations_rpc(
        self,
        project_id: int,
        conversation_ids: list,
        folder_owner_id: int = None,
        time_budget: float = None,
    ) -> dict:
        """
        Bulk delete of the given conversations (project data delete, #7242).

        The caller resolves which conversations it may delete. Each one is committed
        on its own so a failure does not abort the rest. Folders left empty that held
        a deleted conversation or belong to folder_owner_id are removed afterwards.
        Stops once time_budget seconds have passed; the ones not reached are returned as remaining.
        """
        deadline = None if time_budget is None else time.monotonic() + time_budget
        deleted, failed, remaining = 0, 0, 0
        folder_ids = set()
        mc = None
        scratch_index = None
        scratch_bucket = None
        try:
            mc = MinioClient.from_project_id(project_id)
        except Exception:
            log.exception("delete_conversations_rpc: no storage client for project %s", project_id)
        if mc is not None:
            try:
                scratch_bucket = get_default_attachment_bucket(project_id)
                scratch_index = index_conversation_scratch(mc, scratch_bucket)
            except Exception:  # noqa: BLE001 -- the nightly sweep removes what a failed listing leaves behind
                log.warning("delete_conversations_rpc: scratch of project %s not listed", project_id, exc_info=True)

        with db.get_session(project_id) as session:
            for index, conversation_id in enumerate(conversation_ids):
                if deadline is not None and time.monotonic() >= deadline:
                    remaining = len(conversation_ids) - index
                    break
                try:
                    conversation = session.query(Conversation).filter(
                        Conversation.id == conversation_id,
                    ).first()
                    if not conversation:
                        continue
                    if conversation.folder_id:
                        folder_ids.add(conversation.folder_id)
                    if mc is not None:
                        try:
                            mc.remove_bucket(f'conversation_{conversation.uuid}')
                        except Exception:
                            pass
                    if scratch_index is not None:
                        try:
                            remove_indexed_scratch(mc, scratch_bucket, scratch_index, str(conversation.uuid))
                        except Exception:  # noqa: BLE001 -- a storage hiccup must not keep the conversation
                            log.warning('delete_conversations_rpc: scratch of %s not removed', conversation.uuid, exc_info=True)
                    session.delete(conversation)
                    session.commit()
                    deleted += 1
                except Exception:
                    session.rollback()
                    failed += 1
                    log.exception(
                        "delete_conversations_rpc: failed to delete conversation %s of project %s",
                        conversation_id, project_id,
                    )

            folders_deleted = 0
            try:
                folder_filter = ConversationFolder.id.in_(folder_ids)
                if folder_owner_id:
                    folder_filter = or_(folder_filter, ConversationFolder.owner_id == folder_owner_id)
                has_chats = session.query(Conversation.id).filter(
                    Conversation.folder_id == ConversationFolder.id,
                ).exists()
                folders_deleted = session.query(ConversationFolder).filter(
                    folder_filter, ~has_chats,
                ).delete(synchronize_session=False)
                session.commit()
            except Exception:
                session.rollback()
                log.exception("delete_conversations_rpc: failed to delete empty folders of project %s", project_id)

        return {'deleted': deleted, 'failed': failed, 'folders_deleted': folders_deleted, 'remaining': remaining}

    @web.rpc("chat_list_messages_rpc", "list_messages_rpc")
    def list_messages_rpc(
        self,
        project_id: int,
        conversation_id: int,
        query: str = None,
        limit: int = 10,
        offset: int = 0,
        sort_by: str = 'created_at',
        sort_order: str = 'desc',
    ) -> dict:
        """
        List messages from a conversation with filtering and pagination.

        Shared RPC for message listing used by:
        - elitea_core messages API
        - support_assistant plugin
        """
        with db.get_session(project_id) as session:
            sorting_by = getattr(ConversationMessageGroup, sort_by, ConversationMessageGroup.created_at)
            sorting = desc if sort_order == 'desc' else asc

            base_query = session.query(ConversationMessageGroup).options(
                selectinload(ConversationMessageGroup.message_items)
            ).filter(
                ConversationMessageGroup.conversation_id == conversation_id
            )

            if query:
                base_query = base_query.join(
                    TextMessageItem,
                    ConversationMessageGroup.message_items
                ).filter(TextMessageItem.content.ilike(f'%{query}%'))

            total = base_query.count()
            messages = base_query.order_by(sorting(sorting_by)).limit(limit).offset(offset).all()

            rows = [MessageGroupDetail.from_orm(m).model_dump(mode='json') for m in messages]

            return {'total': total, 'rows': rows}

    @web.rpc("chat_add_application_participant_rpc", "add_application_participant_rpc")
    def add_application_participant_rpc(
        self,
        project_id: int,
        conversation_id: int,
        application_id: int,
        application_project_id: int = None,
    ) -> dict | None:
        """
        Add an application (agent) participant to a conversation.
        Returns the participant dict or None if failed.

        Used by support_assistant to add the support agent to conversations.
        """
        from ..models.pd.participant import ParticipantEntityApplication

        effective_project_id = application_project_id or project_id

        with db.get_session(project_id) as session:
            conversation = session.query(Conversation).filter(
                Conversation.id == conversation_id
            ).first()

            if not conversation:
                return None

            existing = session.query(Participant).join(
                ParticipantMapping,
                Participant.id == ParticipantMapping.participant_id
            ).filter(
                ParticipantMapping.conversation_id == conversation_id,
                Participant.entity_name == ParticipantTypes.application.value,
                Participant.entity_meta['id'].astext == str(application_id),
            ).first()

            if existing:
                return {
                    'id': existing.id,
                    'entity_name': existing.entity_name,
                    'entity_meta': existing.entity_meta,
                }

            participant_data = ParticipantCreate(
                entity_name=ParticipantTypes.application.value,
                entity_meta=ParticipantEntityApplication(
                    id=application_id,
                    project_id=effective_project_id,
                ),
            )

            try:
                participant = add_participant_to_conversation(
                    session=session,
                    participant=participant_data,
                    conversation=conversation,
                    project_id=project_id,
                )
                return {
                    'id': participant.id,
                    'entity_name': participant.entity_name,
                    'entity_meta': participant.entity_meta,
                }
            except Exception as e:
                log.error(f"Failed to add application participant: {e}")
                return None

    @web.rpc("chat_delete_all_messages_rpc", "delete_all_messages_rpc")
    def delete_all_messages_rpc(
        self,
        project_id: int,
        conversation_id: int,
        user_id: int,
    ) -> dict:
        """
        Delete all messages from a conversation.
        Only the conversation author can delete all messages.
        """
        from ..models.message_group import ConversationMessageGroup
        from ..models.message_items.base import MessageItem
        from ..utils.sio_utils import get_chat_room, SioEvents
        from ..utils.context_analytics import update_conversation_meta

        with db.get_session(project_id) as session:
            conversation = session.query(Conversation).filter(
                Conversation.id == conversation_id
            ).first()

            if not conversation:
                return {'success': False, 'error': f'No such conversation with id {conversation_id}'}

            if conversation.author_id != user_id:
                return {'success': False, 'error': 'Only conversation author can delete all messages'}

            thread_ids = set()
            agent_messages = session.query(ConversationMessageGroup.meta).filter(
                ConversationMessageGroup.conversation_id == conversation_id,
                ConversationMessageGroup.meta.isnot(None)
            ).all()
            for (meta,) in agent_messages:
                if isinstance(meta, dict) and meta.get('thread_id'):
                    thread_ids.add(meta['thread_id'])
            thread_ids.add(str(conversation.uuid))

            session.query(MessageItem).filter(
                MessageItem.message_group_id.in_(
                    session.query(ConversationMessageGroup.id).filter(
                        ConversationMessageGroup.conversation_id == conversation_id
                    )
                )
            ).delete()

            session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.conversation_id == conversation_id
            ).delete()

            session.commit()

            try:
                update_conversation_meta(project_id, conversation_id, {'context_analytics': None})
            except Exception as e:
                log.error(f"Failed to reset context analytics for conversation {conversation_id}: {e}")

            if thread_ids:
                try:
                    from ..utils.vectorstore import get_pgvector_connection_string
                    from tools import this
                    pgvector_connstr = get_pgvector_connection_string(project_id, default_on_hidden_failure=True)
                    this.module.event_node.emit('indexer_delete_checkpoint', {
                        'thread_ids': list(thread_ids),
                        'pgvector_connstr': pgvector_connstr,
                    })
                except Exception as e:
                    log.error(f"Failed to delete checkpoints for conversation {conversation_id}: {str(e)}")

            room = get_chat_room(conversation.uuid)
            from tools import this
            this.module.context.sio.emit(
                event=SioEvents.chat_message_delete_all,
                data={'conversation_id': conversation_id},
                room=room,
            )

            return {'success': True}

    @web.rpc("chat_send_message_rpc", "send_message_rpc")
    def send_message_rpc(
        self,
        project_id: int,
        conversation_uuid: str,
        user_input: str = None,
        participant_id: int = None,
        llm_settings: dict = None,
        attachments_info: list = None,
        user_ids: list = None,
        await_task_timeout: int = 0,
        return_task_id: bool = False,
        return_message_ids: bool = True,
    ) -> dict:
        """
        Send a message to a conversation and optionally wait for AI response.
        """
        import time
        from pydantic import ValidationError
        from ..models.pd.message import MessagePostPayload, MessageGroupDetail
        from ..utils.sio_utils import SioValidationError
        from tools import this, rpc_tools

        raw = {
            'conversation_uuid': conversation_uuid,
            'user_input': user_input,
            'participant_id': participant_id,
            'llm_settings': llm_settings,
            'attachments_info': attachments_info or [],
            'user_ids': user_ids,
            'await_task_timeout': await_task_timeout,
            'return_task_id': return_task_id,
        }

        if llm_settings is None and participant_id:
            with db.get_session(project_id) as session:
                mapping = session.query(ParticipantMapping).join(
                    Participant, Participant.id == ParticipantMapping.participant_id
                ).join(
                    Conversation, Conversation.id == ParticipantMapping.conversation_id
                ).filter(
                    ParticipantMapping.participant_id == participant_id,
                    Participant.entity_name.in_(SELF_MODELLED_PARTICIPANTS),
                    Conversation.uuid == conversation_uuid,
                ).first()
                if not mapping:
                    models_data = chat_request_default(project_id, conversation_uuid, auth.current_user()['id'])
                    raw['llm_settings'] = models_data

        if llm_settings is None and not participant_id:
            models_data = chat_request_default(project_id, conversation_uuid, auth.current_user()['id'])
            raw['llm_settings'] = models_data

        try:
            request_data = MessagePostPayload.model_validate(raw)
        except ValidationError as e:
            return {'success': False, 'error': f'Validation failed: {e.errors()}'}

        message_payload = {
            "project_id": project_id,
            **serialize(request_data.model_dump(exclude={"await_task_timeout"})),
        }

        if request_data.await_task_timeout > 0 and request_data.return_task_id:
            return {'success': False, 'error': 'Cannot return task id and wait for task completion simultaneously'}

        try:
            result = this.module.chat_predict_sio(
                sid=None,
                data=message_payload,
                await_task_timeout=request_data.await_task_timeout,
                return_message_ids=return_message_ids
            )
        except SioValidationError as e:
            return {'success': False, 'error': f'Wrong input data: {e.error}'}
        except InputGuardrailBlockedError as e:
            return {'success': False, **e.body()}
        except PoolSaturationError as e:
            return {
                'success': False,
                'error': 'temporarily_unavailable',
                'message': 'The service is busy processing other requests. Please try again in a few seconds.',
                'retry_after': e.retry_after,
            }
        except Exception as ex:
            log.error(f"Error in chat_predict_sio: {ex}")
            return {'success': False, 'error': 'Cannot create message'}

        if not isinstance(result, dict):
            return {'success': False, 'error': f'Unexpected result type: {str(result)}'}

        if "error" in result:
            error_value = result["error"]
            if not isinstance(error_value, str):
                error_value = str(error_value)
            return {'success': False, 'error': error_value}

        if request_data.await_task_timeout <= 0 and request_data.return_task_id:
            sanitized_result = {}
            for k, v in result.items():
                sanitized_result[k] = str(v) if isinstance(v, Exception) else v
            return {'success': True, 'data': sanitized_result, 'status_code': 200}

        status_code = 201
        with db.get_session(project_id) as session:
            message_groups = session.query(ConversationMessageGroup).options(
                selectinload(ConversationMessageGroup.message_items)
            ).filter(
                ConversationMessageGroup.id.in_(result.values())
            ).order_by(
                ConversationMessageGroup.created_at.asc()
            ).all()
            if len(message_groups) != 2:
                return {'success': False, 'error': 'Invalid number of message groups: expected to be 2'}
            reply_message = message_groups[-1]
            if not reply_message.message_items:
                for poll_timeout in range(1, 4):
                    session.refresh(reply_message)
                    if not reply_message.is_streaming:
                        break
                    time.sleep(poll_timeout)
                else:
                    status_code = 202
            rows = [MessageGroupDetail.from_orm(i).model_dump(mode='json') for i in message_groups]

        return {'success': True, 'data': {'message_groups': rows}, 'status_code': status_code}
