from datetime import datetime, timedelta, timezone
import time
from typing import Optional
from uuid import uuid4

from pylon.core.tools import web, log
from sqlalchemy.orm.attributes import flag_modified
from sqlalchemy.orm import joinedload, selectinload
from tools import db, auth, serialize, this, VaultClient, rpc_tools, config as c

import redis
from pydantic import ValidationError
from pydantic.utils import deep_update
from sqlalchemy import asc, desc, Integer, String, func
from sqlalchemy.exc import IntegrityError

from ..utils.chat_constants import SUMMARIZATION_LOCKING_TTL
from ..utils.conversation_utils import get_conversation_locked_key
from ..models.all import ApplicationVersion
from ..models.conversation import Conversation
from ..models.enums.all import AgentTypes, ParticipantTypes, ChatHistoryTemplates, PublishStatus
from ..models.message_group import ConversationMessageGroup
from ..models.message_trace_step import MessageTraceStep
from ..models.message_items.text import TextMessageItem
from ..models.participants import ParticipantMapping, Participant
from ..models.pd.message import MessageGroupDetail
from ..models.pd.participant import ParticipantEntityUser, ParticipantEntityDummy, ParticipantBase, entity_meta_mapping, ParticipantCreate
from ..models.pd.participant_settings import EntitySettingsApplication, EntitySettingsUser
from ..models.pd.llm import merge_llm_selection_override
from ..models.pd.predict import SioPredictModel, SioContinuePredictModel, ToolkitToolCallPayload
from ..utils.chat_history import (
    generate_chat_history,
    generate_payload_chat_history,
    generate_user_input
)
from ..utils.chat_feature_flags import get_context_manager_feature_flag
from ..utils.participant_utils import get_or_create_one, delete_entity_from_all_conversations, add_participant_to_conversation, notify_user_mentioned_in_conversation
from ..utils.sio_utils import get_chat_room
from ..utils.admission import GENERIC_MESSAGE, storable_refusal
from ..utils.message_stream import persist_run_failure, persist_run_refusal
from ..utils.run_status import RunStatus, build_notice, send_notice
from ..models.message_items.attachment import AttachmentMessageItem
from ..utils.attachments import NotSupportableProcessorExtension, read_file_content, process_single_attachment_file
from ..utils.sio_utils import RUN_NOT_STARTED_CODE, SioEvents, SioValidationError, emit_refusal
from ..utils.conversation_access import check_continue_access, check_mentions, check_post_access
from ..utils.application_utils import build_skill_mappings_list, validate_and_resolve_llm_settings
from ..utils.skill_utils import validate_agent_skills, SkillInvocationLimitError, SkillVersionDeletedError
from ..utils.capability_vector_fill import rank_by_embeddings_when_discovering
from ..utils.discovery_check_fill import check_descriptions_when_discovering
from ..utils.project_capabilities import (
    add_project_capabilities, one_folder_lookup_when_discovering, pop_project_capabilities,
)
from ..utils.project_skills import UnknownSkillMentionError
from ..utils.skill_participant_utils import SkillParticipantError, build_skill_participant_payload, \
    apply_participant_skill_mentions, validate_turn_skill_limit, pop_chat_skills, pop_skill_dispatch, record_skill_run, \
    resolve_skill_attachment_llm_settings
from ..utils.exceptions import InputGuardrailBlockedError, PoolSaturationError
from ..utils.input_guardrail import (
    INSPECTED_PAYLOAD_KEY, accepted_history_hashes, check_chat_input, check_resume_input, participant_entity, redacted_input,
)
from ..utils.run_id import resume_run_id
from ..utils.parallel_hitl import (
    EXECUTION_GENERATION_KEY, begin_execution_generation,
    claim_supervisor_decision_phase, decisions_for_child,
    INTERNAL_CONTINUE_TOKEN, decision_ack_key, interrupt_identity, pending_interrupts,
    persist_supervisor_decision, update_supervisor_decision_phase,
    partition_root_hitl_decisions,
    retire_all_interrupts, retire_child_interrupts, retire_interrupts,
    validate_child_decisions,
)
from ..utils.toolkit_authorization import (
    authorization_identity, pending_authorization_requests,
    retire_all_authorization_requests, retire_authorization_requests,
)
from ..utils.authoring import is_authoring_conversation
from ..utils.authors import get_authors_data
from ..utils.schedule_runs import (
    DECISION_REFUSED, ScheduleApproveAllForbidden, ScheduleApproveAllOff, ScheduleApproveAllWebhook,
    ScheduleDecisionForbidden, ScheduleDecisionInvalid, ScheduleRunNotWaiting, apply_schedule_decision,
    approves_all, check_schedule_decision, finish_schedule_run, is_running_in_conversation, schedule_run_actor_id,
)
from ..utils.schedule_settings import is_run_without_asking_allowed
from ..utils.internal_tools import (
    inject_internal_imagegen_tool, ImageGenConfigurationError,
    inject_internal_attachment_tool, ATTACHMENT_INTERNAL_TOOL_KEY,
    inject_mcp_toolkits, should_inject_runtime_context,
    get_builder_payload, resolve_builder_scope_project_id,
)
from ..utils.utils import get_public_project_id
from ..utils.predict_utils import get_project_context
from ..utils.project_context_utils import prepare_project_context_delivery
from ..utils.token_limit_continuation import (
    is_token_limit_continuation,
    prepare_token_limit_payload,
)
from ..utils.pipeline_hitl_history import (
    create_pipeline_hitl_resume_segments,
    get_direct_pipeline_hitl_interrupt,
)
from ..utils.pipeline_execution import TriggerType, with_execution_type


TIMEOUT_CANCEL_TEXT = "No response, cancelled by timeout"

CHAT_PREDICT_MAPPER = {
    ParticipantTypes.dummy: 'applications_predict_sio_llm',
    ParticipantTypes.llm: 'applications_predict_sio_llm',
    ParticipantTypes.application: 'applications_predict_sio',
    ParticipantTypes.toolkit: 'applications_test_toolkit_tool_sio',
    ParticipantTypes.skill: 'applications_predict_sio',
    # ParticipantTypes.pipeline: 'applications_predict_sio',
}


def authoring_kwargs(conversation, participant, chat_project_id, rpc_func) -> dict:
    """The ``authoring`` flag of ``applications_predict_sio`` for a turn of the editor's test chat (#7213), read from the
    conversation row this process loaded, never from the client's turn; nothing for any other turn or participant."""
    if rpc_func != CHAT_PREDICT_MAPPER[ParticipantTypes.application]:
        return {}
    return {"authoring": True} if is_authoring_conversation(conversation, participant, chat_project_id) else {}


def _resumed_run_kwargs(run_id, rpc_func):
    # Only the application predict RPC takes a platform run id; its payload model drops unknown keys
    return {'platform_run_id': run_id} if run_id and rpc_func == 'applications_predict_sio' else {}


def _chat_trigger_kwargs(rpc_func: str) -> dict:
    """The chat trigger source of an agent, pipeline or skill run; the other predict RPCs take no such argument."""
    return {'trigger_source': TriggerType.CHAT} if rpc_func == 'applications_predict_sio' else {}


def _approve_all_kwargs(session, conversation, rpc_func: str, project_id: int) -> dict:
    """``auto_approve_sensitive_actions=True`` on a resume of a scheduled run whose owner chose "approve all".

    Only while the project still allows "Run without asking": an admin may switch it off after the choice, and the
    next resume then asks again.

    The server-side keyword is the only way in: ``predict_sio`` builds the worker payload again and ignores a payload key.
    The other predict RPCs take no such argument; a chat that is not a scheduled run gets nothing.
    lean: a supervised fan-out answered in this process gets no flag; a scheduled run fails a child pause before then.
    """
    if rpc_func != 'applications_predict_sio':
        return {}
    run_id = (getattr(conversation, 'meta', None) or {}).get('schedule_run_id')
    if run_id is None or not approves_all(session, run_id) or not is_run_without_asking_allowed(project_id):
        return {}
    log.debug('Schedule run %s resumes with all sensitive tools approved by its owner', run_id)
    return {'auto_approve_sensitive_actions': True}


def _owner_absent_kwargs(session, conversation, rpc_func: str) -> dict:
    """``owner_absent=True`` for an agent resume of this chat's schedule or webhook run while it runs (#7832)."""
    if rpc_func != 'applications_predict_sio':
        return {}
    run_id = (getattr(conversation, 'meta', None) or {}).get('schedule_run_id')
    if run_id is None or not is_running_in_conversation(session, run_id, conversation.id):
        return {}
    return {'owner_absent': True}


def _get_agent_type(
    session, app_participant, app_version_id, *, owner_project_id=None, chat_project_id=None,
) -> str | None:
    agent_type = app_participant.meta.get('agent_type')
    if not agent_type and app_version_id:
        try:
            if owner_project_id is not None and owner_project_id != chat_project_id:
                with db.get_session(owner_project_id) as owner_session:
                    version_row = owner_session.query(ApplicationVersion.agent_type).filter(
                        ApplicationVersion.id == app_version_id
                    ).first()
            else:
                version_row = session.query(ApplicationVersion.agent_type).filter(
                    ApplicationVersion.id == app_version_id
                ).first()
            if version_row:
                agent_type = version_row[0]
        except Exception:
            log.debug(f"Could not fetch agent_type for version {app_version_id}")
    return agent_type


# The answer of each refused schedule decision (EL-7011)
_SCHEDULE_REFUSALS = {
    ScheduleDecisionForbidden: {"error": DECISION_REFUSED, "status": 403},
    ScheduleDecisionInvalid: {
        "error": "hitl_action must be approve, edit, answer, block_with_comment or reject",
        "field": "hitl_action", "status": 400,
    },
    ScheduleRunNotWaiting: {"error": "This schedule run is not waiting for approval", "status": 409},
    ScheduleApproveAllForbidden: {
        "error": "Only the person who started this run can approve all its tools", "field": "approve_all",
        "status": 403,
    },
    ScheduleApproveAllWebhook: {
        "error": "A run started by a webhook cannot approve all its tools", "field": "approve_all",
        "code": "approve_all_webhook", "status": 403,
    },
    ScheduleApproveAllOff: {
        "error": 'This project does not allow "Run without asking", so all tools cannot be approved',
        "field": "approve_all", "code": "approve_all_off", "status": 409,
    },
}
_SIGN_IN_REFUSAL = {"error": "mcp_auth_action must be authorize or skip", "field": "mcp_auth_action", "status": 400}


def _check_schedule_decision(parsed, caller_id) -> tuple[tuple | None, dict | None]:
    """Check a HITL decision on the schedule run of the conversation (EL-7011); the run stays as it is.

    The (run id, decision, approve all) that `_apply_schedule_decision` writes later, or the error dict that refuses it.
    The decision is None for a fan-out child of a pause that was resumed already: the caller passed the check, nothing
    is written. Only the decider of the run decides it (`run_decider_id`), and the run must be linked to this chat.
    "Approve all" also needs the caller to be the actor of the run (`run_actor_id`).
    """
    sign_in = bool(getattr(parsed, 'mcp_auth_resume', False))
    if not (parsed.hitl_resume or sign_in):
        return None, None
    with db.get_session(parsed.project_id) as session:
        chat = session.query(Conversation.id, Conversation.meta).where(
            Conversation.uuid == parsed.conversation_uuid).first()
    conversation_id, meta = (chat.id, chat.meta) if chat else (None, None)
    run_id = (meta or {}).get('schedule_run_id')
    if run_id is None:
        return None, None
    decisions = parsed.hitl_decisions
    # A non-dict item has no action, so it is refused as invalid (400) instead of failing (500)
    actions = (
        [item.get('action') if isinstance(item, dict) else None for item in decisions]
        if decisions else [parsed.hitl_action]
    )
    if sign_in:
        # One answer per request: a single skip among them rejects the run, whatever the top action says
        answers = getattr(parsed, 'mcp_auth_decisions', None)
        actions = ([item.get('action') if isinstance(item, dict) else None for item in answers]
                   if answers else [parsed.mcp_auth_action])
    # A sign-in answer never carries it; the checks refuse a request that may not choose it
    approve_all = bool(getattr(parsed, 'approve_all', False)) and not sign_in
    try:  # the run id in the meta is client-written: the run must be linked to this chat
        decision = check_schedule_decision(
            parsed.project_id, run_id, caller_id, actions, fan_out=bool(parsed.thread_id), sign_in=sign_in,
            conversation_id=conversation_id, approve_all=approve_all)
    except ScheduleDecisionInvalid:
        return None, (_SIGN_IN_REFUSAL if sign_in else _SCHEDULE_REFUSALS[ScheduleDecisionInvalid])
    except tuple(_SCHEDULE_REFUSALS) as e:
        return None, _SCHEDULE_REFUSALS[type(e)]
    return (run_id, decision, approve_all and decision == 'approve'), None


def _resume_user_id(project_id, pending, caller_id) -> int:
    """The user a chat resume runs as: the user a decided schedule run acts as, else the caller.

    The schedule owner decides, but the tools of the run use the identity and credentials of the user it started as.
    """
    if pending is None:
        return caller_id
    return schedule_run_actor_id(project_id, pending[0]) or caller_id


# When the schedule owner decides a run another user started, only a plain answer passes (see `_bare_decision_refusal`)
_BARE_HITL_ACTIONS = ('approve', 'reject')
_BARE_SIGN_IN_ACTIONS = ('authorize', 'skip')
# What a decision item may carry: the action and the identity of the card it answers; `value` only when empty
_BARE_ITEM_KEYS = frozenset({
    'action', 'value', 'interrupt_id', 'decision_id', 'tool_call_id', 'thread_id', 'child_thread_id',
    'root_thread_id', 'authorization_request_id',
})
# The continue fields a plain answer may carry. The caller's own tokens, server lists, model settings and attachments are
# cleared by `_drop_caller_inputs`; any other field that is set and truthy changes what runs as the actor, so it is refused
_BARE_PAYLOAD_FIELDS = frozenset({
    'project_id', 'conversation_uuid', 'message_id', 'thread_id', 'should_continue', 'hitl_resume', 'hitl_action',
    'hitl_value', 'hitl_decisions', 'mcp_auth_resume', 'mcp_auth_action', 'mcp_auth_decisions',
    'authorization_request_id', 'interaction_uuid', 'question_id', 'user_input', 'mcp_tokens', 'ignored_mcp_servers',
    'user_declined_mcp_servers', 'llm_settings', 'attachments_info',
})
_BARE_REFUSAL = {
    "error": "This run acts as another user: only a plain approve or reject (authorize or skip for a sign-in) is accepted",
    "field": "hitl_action", "status": 400,
}


def _confirm_builder_changesets(pending, decisions, parsed, decider_id, resume_user_id) -> bool:
    """Mark every Elitea Builder changeset the user applied as confirmed (#7383), in the project it was stored in.
    False when one can't be confirmed (expired, already applied, or decided by someone the run doesn't act for)."""
    from ..utils.builder.runtime import confirm_changeset  # pylint: disable=C0415
    by_identity = {interrupt_identity(item): item for item in pending or []}
    if decisions:
        chosen = [(by_identity.get(str(d.get('interrupt_id') or '')), d.get('action')) for d in decisions]
    else:
        chosen = [(pending[0], parsed.hitl_action)] if len(pending or []) == 1 else []
    for interrupt, action in chosen:
        if not interrupt or interrupt.get('guardrail_type') != 'builder_changeset' or action != 'apply':
            continue
        if decider_id != resume_user_id:
            return False
        project_id = interrupt.get('builder_project_id') or parsed.project_id
        if not interrupt.get('changeset_id') or not confirm_changeset(
            project_id, resume_user_id, interrupt['changeset_id'],
        ):
            return False
    return True


def _bare_decision_refusal(parsed) -> dict | None:
    """The 400 dict unless the answer is a plain approve or reject (authorize or skip for a sign-in), else None.

    The schedule owner may decide a run an admin started, but the run resumes as the admin: an edit, a typed answer,
    a note, a filled item value, a typed message or any other field of the payload (such as an approve-all switch)
    would be run with the admin's rights, so none of them passes.
    """
    def plain(action, allowed) -> bool:  # an action of another type is no action, never a TypeError
        return action is None or (isinstance(action, str) and action in allowed)

    def plain_items(items, allowed) -> bool:
        return all(
            isinstance(item, dict) and set(item) <= _BARE_ITEM_KEYS and item.get('value') in (None, '')
            and isinstance(item.get('action'), str) and item['action'] in allowed
            for item in items or []
        )

    if not (
        plain(parsed.hitl_action, _BARE_HITL_ACTIONS) and plain(parsed.mcp_auth_action, _BARE_SIGN_IN_ACTIONS)
        and plain_items(parsed.hitl_decisions, _BARE_HITL_ACTIONS)
        and plain_items(parsed.mcp_auth_decisions, _BARE_SIGN_IN_ACTIONS)
        and parsed.hitl_value in (None, '') and not parsed.user_input
        and not any(getattr(parsed, name, None) for name in parsed.model_fields_set - _BARE_PAYLOAD_FIELDS)
    ):
        return _BARE_REFUSAL
    return None


def _drop_caller_inputs(parsed) -> None:
    """Clear what the deciding user sent along: their tokens, server choices, model settings and attachments belong to
    them, not to the run that resumes as another user."""
    parsed.llm_settings = None
    parsed.attachments_info = None
    parsed.mcp_tokens = {}
    parsed.ignored_mcp_servers = []
    parsed.user_declined_mcp_servers = None
    parsed.user_input = None


def _apply_schedule_decision(project_id, pending) -> dict | None:
    """Write a checked schedule decision right before the resume (EL-7011); the 409 dict when it came too late."""
    if pending is None or pending[1] is None:
        return None
    try:
        apply_schedule_decision(project_id, *pending)
    except ScheduleRunNotWaiting:
        return _SCHEDULE_REFUSALS[ScheduleRunNotWaiting]
    return None


def generate_toolkit_payload(
    session,
    conversation_uuid: str,
    user_id: int,
    conversation_project_id: int,
    current_participant_id: int = None,
    internal_tools: list[str] = None,
    is_llm_chat: bool = False,
    scope_project_id: int = None
) -> Optional[list]:
    """
    Generate toolkit payload for SDK. This is a transport layer - no filtering logic.
    All filtering (duplicates, self-handoff prevention) should happen in SDK.

    Args:
        current_participant_id: The participant being predicted to. Passed to SDK for self-identification.
        internal_tools: List of enabled internal tools (from conversation + agent version meta).
        is_llm_chat: If True, always inject attachment toolkit (LLM/dummy chats).
        scope_project_id: The only project the injected builder MCP toolkits may act on.
    """
    tools = []
    conversation = session.query(Conversation).filter(
        Conversation.uuid == conversation_uuid
    ).first()
    participants_toolkits = [p for p in conversation.participants if p.entity_name == ParticipantTypes.toolkit]

    # TODO: expand all at once for speed, but eventually may have different project_ids
    for participant_plus in participants_toolkits:
        try:
            toolkit_id = participant_plus.entity_meta.get('id')
            toolkit_details = this.module.get_toolkit_by_id_expanded(
                project_id=participant_plus.entity_meta.get('project_id'),
                toolkit_id=toolkit_id,
                user_id=user_id,
                unsecret=True,
            )
            if 'error' in toolkit_details:
                log.warning(f"Skipping toolkit id={toolkit_id} due to error: {toolkit_details['error']}")
                continue
            tools.append(toolkit_details)
        except Exception as e:
            log.warning(f"Skipping toolkit id={participant_plus.entity_meta.get('id')} due to error: {str(e)}")
            continue

    # When to inject sibling Application participants as callable handoff/sub-agent tools:
    #
    #   * Ad-hoc chat (is_llm_chat=True, the responder is a plain MODEL/dummy): ALWAYS.
    #     This is the orchestration use case — the model is expected to delegate to the
    #     agents/pipelines attached to the conversation.
    #   * Selected agent/pipeline chat (is_llm_chat=False): ONLY in swarm mode. A directly
    #     selected agent must run standalone; its OWN configured sub-agents arrive separately
    #     via app_version_details['tools'] and are unaffected by this gate. Without this,
    #     every conversation participant auto-binds as a handoff (the SDK force-binds all
    #     Application tools regardless of swarm) and the selected agent fans out to its
    #     siblings — most visibly after a HITL resume (#4993).
    swarm_enabled = 'swarm' in (internal_tools or [])
    inject_sibling_applications = is_llm_chat or swarm_enabled
    participants_applications = (
        [p for p in conversation.participants if p.entity_name == ParticipantTypes.application]
        if inject_sibling_applications else []
    )
    for app_participant in participants_applications:
        try:
            # Get application version from participant mapping
            participant_mapping = session.query(ParticipantMapping).filter(
                ParticipantMapping.participant_id == app_participant.id,
                ParticipantMapping.conversation_id == conversation.id
            ).first()
            if not participant_mapping:
                log.warning(
                    f"Skipping application participant name={app_participant.meta.get('name')} id={app_participant.id} "
                    f"due to error: not in conversation {conversation.id}"
                )
                continue

            app_id = app_participant.entity_meta['id']
            app_version_id = participant_mapping.entity_settings.get('version_id')
            owner_project_id = app_participant.entity_meta.get(
                'project_id', conversation_project_id,
            )

            # --- Depth-aware nesting guard for adhoc LLM-chat binding (issue #5778) ---
            # In an LLM/dummy chat, the chat model is the tier-1 orchestrator and each injected
            # agent becomes its CHILD at TIER 2. As of #5778 a container agent (one that itself
            # uses other agents) is LEGAL here — the tier-1 → tier-2 container → tier-3 leaf shape
            # is exactly what depth-3 nesting enables. What is NOT legal is a bound container whose
            # OWN subtree busts the 3-tier budget (a tier-3 container → tier-4 leaves), which is
            # what triggered the parallel-run/HITL restart problems #5680 originally banned wholesale.
            #
            # So we validate the bound version's subtree as if rooted at tier 2 (start_depth=2) and
            # SKIP (not raise) only when it violates. Skipping (rather than raising) is retained on
            # purpose: this path runs on EVERY chat turn, so a raise would brick the whole
            # conversation instead of just declining the one illegal tool. A legal tier-2 container
            # falls through and is offered as a callable tool. This does NOT apply to swarm sibling
            # injection (is_llm_chat=False), where agents are peer handoff targets, not children.
            if is_llm_chat and app_version_id is not None:
                from ..utils.publish_utils import (
                    assert_no_invalid_nesting, SubAgentTreeError,
                    MAX_SUB_AGENT_VALIDATION_DEPTH,
                )
                try:
                    assert_no_invalid_nesting(
                        owner_project_id, app_version_id,
                        session=session if owner_project_id == conversation_project_id else None,
                        max_depth=MAX_SUB_AGENT_VALIDATION_DEPTH,
                        start_depth=2,
                    )
                except SubAgentTreeError as tree_err:
                    log.warning(
                        "Skipping agent '%s' (ver=%s) as an adhoc tool for the chat model — its "
                        "sub-agent tree exceeds the supported nesting for a bound tool: %s",
                        app_participant.meta.get('name'), app_version_id, tree_err,
                    )
                    continue

            # Include all application participants - SDK will handle:
            # - Whether to create handoff tools (based on internal_tools having 'swarm')
            # - Self-handoff prevention (using participant_id)
            # - Deduplication
            app_toolkit_details = {
                "type": "application",
                "name": app_participant.meta['name'],
                "description": app_participant.meta.get('description', ''),
                "author_id": user_id,
                "participant_id": app_participant.id,  # For SDK to identify self
                "project_id": owner_project_id,
                "settings": {
                    "variables": [],
                    "application_id": app_id,
                    "selected_tools": [],
                    "application_version_id": app_version_id,
                },
                "id": None,
                "toolkit_name": app_participant.meta['name'],
                "agent_type": _get_agent_type(
                    session, app_participant, app_version_id,
                    owner_project_id=owner_project_id,
                    chat_project_id=conversation_project_id,
                ),
                "created_at": datetime.now(tz=timezone.utc).isoformat(),
            }
            tools.append(app_toolkit_details)
        except Exception as e:
            log.warning(f"Skipping application id={app_participant.entity_meta.get('id')} due to error: {str(e)}")
            continue

    # Inject internal ImageGen tool if toggle is enabled and no manual ImageGen exists
    try:
        imagegen_tool = inject_internal_imagegen_tool(
            internal_tools=internal_tools or [],
            user_id=user_id,
            project_id=conversation_project_id,
            existing_tools=tools,
            conversation_uuid=conversation_uuid,
        )
        if imagegen_tool:
            tools.append(imagegen_tool)
    except ImageGenConfigurationError as e:
        # Convert to PayloadGenerationError so caller can handle consistently
        raise PayloadGenerationError(str(e)) from e
    except Exception as e:
        # Log but don't fail the entire payload generation for optional feature
        log.warning(f"Failed to inject internal ImageGen tool: {e}")

    from ..utils.web_search import inject_internal_web_search_tool
    web_search_tool = inject_internal_web_search_tool(
        internal_tools=internal_tools or [], user_id=user_id,
        project_id=conversation_project_id, existing_tools=tools,
    )
    if web_search_tool:
        tools.append(web_search_tool)

    # Inject internal attachment tool:
    # - For LLM/dummy chats: always inject (is_llm_chat=True)
    # - For agent chats: inject only if 'attachments' in internal_tools from agent version
    try:
        # SECURITY: For agent chats, use ONLY agent's internal_tools - never merge with conversation meta
        # For LLM chats, internal_tools will be None and always_inject=True handles it
        attachment_tool = inject_internal_attachment_tool(
            project_id=conversation_project_id,
            existing_tools=tools,
            internal_tools=internal_tools or [],
            always_inject=is_llm_chat
        )
        if attachment_tool:
            tools.append(attachment_tool)
    except Exception as e:
        # Log but don't fail the entire payload generation for optional feature
        log.warning(f"Failed to inject internal attachment tool: {e}")

    # Inject MCP toolkits if enabled via internal_tools
    try:
        mcp_tools = inject_mcp_toolkits(
            user_id=user_id,
            current_project_id=conversation_project_id,
            internal_tools=internal_tools or [],
            existing_tools=tools,
            scope_project_id=scope_project_id,
        )
        tools.extend(mcp_tools)
    except Exception as e:
        log.warning(f"Failed to inject internal MCP toolkits: {e}")

    return tools


def process_attachment_message_items(
    session,
    project_id: int,
    message_group,
    attachments_info,
    stream_id=None,
    message_id=None,
    user_id=None,
    sid=None,
    collection_suffix="attach",
    llm_settings=None,
    pipeline_mode: bool = False,
):
    if not attachments_info:
        return message_group

    conversation = message_group.conversation

    attachment_message_items = []
    items_needing_content = []
    failed_attachments = []  # Track failed attachments

    for order_index, attachment_info in enumerate(attachments_info, start=1):
        filepath = attachment_info.filepath
        
        try:
            # Use the common processing function with filepath
            attachment_msg, needs_content_extraction = process_single_attachment_file(
                session=session,
                project_id=project_id,
                msg_group=message_group,
                filepath=filepath,
                order_index=order_index,
                user_id=user_id,
                collection_suffix=collection_suffix,
                pipeline_mode=pipeline_mode,
            )
            
            session.add(attachment_msg)
            attachment_message_items.append(attachment_msg)

            if needs_content_extraction:
                # Track items that need content extraction
                items_needing_content.append(attachment_msg)

        except NotSupportableProcessorExtension:
            error_msg = f"Unsupported file type for filepath {filepath}"
            log.error(error_msg)
            failed_attachments.append({"filepath": filepath, "error": error_msg})
            # Continue processing other attachments
        except Exception as e:
            error_msg = f"Failed to process filepath {filepath}: {str(e)}"
            log.error(error_msg)
            failed_attachments.append({"filepath": filepath, "error": str(e)})
            # Continue processing other attachments
    
    # If all attachments failed, raise an error
    if failed_attachments and not attachment_message_items:
        errors = "; ".join([f"{item['filepath']}: {item['error']}" for item in failed_attachments])
        raise RuntimeError(f"All attachments failed to process: {errors}") from None
    
    # If some attachments failed, log warning but continue
    if failed_attachments:
        log.warning(f"{len(failed_attachments)} attachment(s) failed to process: {failed_attachments}")

    # Content extraction: read file content and enrich attachment messages
    if items_needing_content and not pipeline_mode:
        log.debug("Starting content extraction for %d documents in message group %s", len(items_needing_content), message_group.uuid)
        try:
            if not llm_settings:
                raise RuntimeError("LLM settings must be provided for reading attachment content")

            # Batch read all file contents
            filepaths = [item.name for item in items_needing_content]
            read_result = read_file_content(
                project_id=project_id,
                llm_settings=llm_settings,
                filepaths=filepaths,
                sid=sid,
                stream_id=stream_id,
                message_id=message_id,
                question_id=str(message_group.uuid),  # Use user message uuid as question_id
            )
            
            # Enrich each AttachmentMessageItem with file content
            # read_result structure: {'success': True, 'result': {filename: content, ...}, ...}
            file_contents = read_result.get('result', {})
            for item in items_needing_content:
                file_content = file_contents.get(item.name, "")
                if file_content:
                    # Append content as text chunk (normal content or size limit error message)
                    current_content = item.content or []
                    current_content.append({
                        "type": "text",
                        "text": str(file_content)
                    })
                    item.content = current_content
                    flag_modified(item, "content")  # Mark JSONB field as modified
                else:
                    log.warning(f"No content returned for file {item.name}")

            log.debug("Successfully enriched content for %d documents", len(items_needing_content))

        except Exception as e:
            log.error(f"Content extraction failed for message group {message_group.uuid}: {e}")
            raise RuntimeError(f"Failed to read document content: {str(e)}") from None

    log.debug("Processed %d attachment items for message group %s", len(attachment_message_items), message_group.uuid)
    return message_group


class PayloadGenerationError(Exception):
    """Custom exception for errors during payload generation."""

    def __init__(self, message, code: Optional[str] = None):
        super().__init__(message)
        self.code = code

    @property
    def content(self):
        return {'code': self.code, 'error': str(self)} if self.code else str(self)


def generate_summary_payload(
        project_id: int,
        message_groups: list[ConversationMessageGroup],
        llm_settings: dict | None = None,
        summary_instructions: str | None = None,
        prompt: str | None = None,
) -> dict:
    """
    Generate payload for LLM summary prediction using message groups ORM objects

    Args:
        project_id: The project ID
        message_groups: List of ConversationMessageGroup ORM objects
        llm_settings: LLM configuration settings
        summary_instructions: Custom instructions for summary generation
        prompt: Ready summary prompt with the conversation embedded; sent as the only message
    Returns:
        Dict containing the structured payload for applications_predict_sio_llm
    """
    try:
        if prompt:
            if not llm_settings:
                raise PayloadGenerationError("LLM settings must be provided for summary generation")
            return {
                "project_id": project_id,
                "llm_settings": llm_settings,
                "user_input": prompt,
                "chat_history": [],
                "thread_id": None,
                "instructions": None,
                "interaction_uuid": None,
                "tools": [],
                "variables": None,
            }

        # Convert message groups to chat history format using existing utility
        chat_history = generate_chat_history(message_groups, include_context=False)

        # Default summary instructions if not provided
        if not summary_instructions:
            summary_instructions = (
                "Generate a concise summary of the following conversation messages."
            )

        # Create the user input for summary generation
        user_input: str = summary_instructions

        # Prepare LLM settings with defaults
        if not llm_settings:
            raise PayloadGenerationError("LLM settings must be provided for summary generation")

        # Create the payload structure compatible with applications_predict_sio_llm
        payload = {
            "project_id": project_id,
            "llm_settings": llm_settings,
            "user_input": user_input,
            "chat_history": chat_history,
            "thread_id": None,
            "instructions": summary_instructions,
            "interaction_uuid": None, # No interaction_uuid needed for summary
            "tools": [],  # No tools needed for summary
            "variables": None,  # No variables needed
        }

        log.debug("Chat history contains %d messages", len(chat_history))
        return payload

    except Exception as e:
        log.error(f"Error in generate_summary_payload: {str(e)}")
        raise Exception(f"Failed to generate summary payload: {str(e)}")


def generate_toolkit_participant_payload(
    session,
    msg_group: ConversationMessageGroup,
    predict_payload: SioPredictModel,
) -> dict:
    """
    Generate payload for toolkit participant predict calls.
    
    Args:
        session: Database session
        msg_group: Message group object
        predict_payload: Predict payload model
        
    Returns:
        Dict containing the structured payload for applications_test_toolkit_tool_sio
    """
    participant: Participant = msg_group.sent_to
    
    # Get toolkit details from entity_meta
    toolkit_id = participant.entity_meta.get('id')
    toolkit_project_id = participant.entity_meta.get('project_id')
    
    # Check if tool_call_input is provided first (required for all cases)
    if not predict_payload.tool_call_input:
        raise PayloadGenerationError(
            "Toolkit participant requires tool_call_input to be provided"
        )
    
    user_input_payload: ToolkitToolCallPayload = predict_payload.tool_call_input
    
    # Fetch toolkit from database
    toolkit_details = this.module.get_toolkit_by_id(
        project_id=toolkit_project_id,
        toolkit_id=toolkit_id
    )
    
    if 'error' in toolkit_details:
        raise PayloadGenerationError(
            f"Failed to get toolkit id={toolkit_id} details: {toolkit_details['error']}"
        )
    
    toolkit_name = toolkit_details.get('name') or toolkit_details.get('toolkit_name')
    toolkit_type = toolkit_details.get('type')
    toolkit_settings = toolkit_details.get('settings', {})
    
    # Build the toolkit configuration
    toolkit_config = {
        'type': toolkit_type,
        'toolkit_name': toolkit_name,
        'toolkit_id': toolkit_id,
        'project_id': toolkit_project_id,
        'settings': toolkit_settings,
        'meta': toolkit_details.get('meta') or {},
    }
    
    # Build the final payload
    result = {
        'toolkit_config': toolkit_config,
        'tool_name': user_input_payload.tool_name,
        'tool_params': user_input_payload.tool_params,
        'project_id': predict_payload.project_id,
        'stream_id': predict_payload.conversation_uuid,
        'message_id': predict_payload.question_id,
        'mcp_tokens': predict_payload.mcp_tokens or {},
        'ignored_mcp_servers': predict_payload.ignored_mcp_servers or [],
    }
    
    # Add llm_settings if provided (ensure it's a dict, not a Pydantic model)
    if predict_payload.llm_settings:
        result['llm_settings'] = predict_payload.llm_settings.dict()
        
    if predict_payload.conversation_uuid:
        conversation = session.query(Conversation).filter(
            Conversation.uuid == predict_payload.conversation_uuid
        ).first()
        if conversation:
            result['conversation_id'] = conversation.id
    
    log.debug(
        f'Generated toolkit participant payload for question_id={predict_payload.question_id}, '
        f'toolkit_id={toolkit_id}, tool_name={user_input_payload.tool_name}'
    )
    
    return result


def resolve_attachment_llm_settings(session, parsed, conversation_id: int, target_participant) -> Optional[dict]:
    if parsed.llm_settings:
        return parsed.llm_settings.dict()
    if target_participant is None or target_participant.entity_name != ParticipantTypes.skill.value:
        return None
    return resolve_skill_attachment_llm_settings(session, conversation_id, target_participant, parsed.project_id)


def resolve_turn_runtime_context(msg_group: ConversationMessageGroup, predict_payload) -> dict | None:
    """The runtime context governing this turn.

    Continue and regenerate rebuild the payload from `SioContinuePredictModel` / a stored payload,
    neither of which carries runtime_context. Falling back to the conversation's own project would
    scope a support-assistant turn to the support project while the block already persisted on the
    question group still names the project the user was viewing — so the model reads one project,
    the server enforces another, and every resumed turn is refused. Read it back instead.
    """
    live_context = getattr(predict_payload, 'runtime_context', None)
    if live_context:
        return live_context
    for item in msg_group.message_items or []:
        persisted = getattr(item, 'context_data', None)
        if persisted:
            return persisted
    return None


def generate_application_version_payload(
    session,
    msg_group: ConversationMessageGroup,
    predict_payload: SioPredictModel,
    entity_settings: EntitySettingsApplication,
) -> dict:
    """Generate application version payload from agent version and conversation toolkit participants with expanded toolkits configurations."""
    participant: Participant = msg_group.sent_to
    project_id = participant.entity_meta.get('project_id')

    application_id = participant.entity_meta.get('id')
    user_id = msg_group.author_participant.entity_meta['id']

    app_version_details = this.module.get_application_version_details_expanded(
        project_id=project_id,
        application_id=application_id,
        version_id=entity_settings.version_id,
        user_id=user_id,
        unsecret=True,
        llm_project_id=predict_payload.project_id,
    )
    if 'error' in app_version_details:
        raise PayloadGenerationError(app_version_details['error'])

    try:
        validate_agent_skills(app_version_details.get('skills', []))
    except SkillVersionDeletedError as skill_err:
        raise PayloadGenerationError(str(skill_err)) from skill_err

    # Block prediction for unpublished or embedded-only versions
    version_status = app_version_details.get('status', '')
    if version_status in (PublishStatus.unpublished, PublishStatus.embedded):
        raise PayloadGenerationError(
            f"Agent version {entity_settings.version_id} has status '{version_status}' and cannot be used directly"
        )

    # --- Authoritative sub-agent-tree gate (issue #5680) ---
    # This runs every chat turn on the version ACTUALLY selected (top-level or switched via a
    # per-subagent version dropdown), so it catches circular/over-nested references that
    # bind-time and UI guards cannot — e.g. a leaf promoted to a container by a version switch.
    # Rejects a poisoned config here instead of forwarding it to the SDK (which would recurse).
    from ..utils.publish_utils import assert_no_invalid_nesting, SubAgentTreeError, MAX_SUB_AGENT_VALIDATION_DEPTH
    try:
        # The ambient session is bound to the CONVERSATION's project schema; a
        # cross-project participant (e.g. a catalog agent chatted from another
        # project) must be validated against its OWN schema, so let the guard
        # open its own session in that case.
        assert_no_invalid_nesting(
            project_id, entity_settings.version_id,
            session=session if project_id == predict_payload.project_id else None,
            max_depth=MAX_SUB_AGENT_VALIDATION_DEPTH,
        )
    except SubAgentTreeError as tree_err:
        raise PayloadGenerationError(
            f"Agent version {entity_settings.version_id} has an invalid sub-agent "
            f"configuration: {tree_err}"
        ) from tree_err
    except ValueError as tree_err:
        # A missing/incomplete sub-agent reference: surface it to the user
        # instead of killing the socket handler.
        raise PayloadGenerationError(str(tree_err)) from tree_err


    # Get internal_tools from agent version meta for attachment injection decision
    agent_internal_tools = app_version_details.get('meta', {}).get('internal_tools', [])

    # Also get internal_tools from conversation meta and merge with agent's
    # This allows conversation-level settings (like 'elitea_builder' from support assistant)
    # to be applied even when chatting with agents
    conversation_internal_tools = msg_group.conversation.meta.get('internal_tools', []) if msg_group.conversation.meta else []
    merged_internal_tools = list(set(agent_internal_tools + conversation_internal_tools))

    # Get conversation participants as tools - SDK handles all filtering logic:
    # - Swarm mode detection (checks internal_tools for 'swarm')
    # - Self-handoff prevention (uses current_participant_id)
    # - Toolkit deduplication
    # For agent chats, inject attachment toolkit only if 'attachments' in internal_tools
    participants_toolkits = generate_toolkit_payload(
        session=session,
        conversation_uuid=predict_payload.conversation_uuid,
        user_id=msg_group.author_participant.entity_meta['id'],
        conversation_project_id=predict_payload.project_id,
        current_participant_id=msg_group.sent_to_id,
        internal_tools=merged_internal_tools,
        is_llm_chat=False,
        scope_project_id=resolve_builder_scope_project_id(
            predict_payload.project_id, resolve_turn_runtime_context(msg_group, predict_payload)
        )
    )
    if participants_toolkits:
        # Pass all tools to SDK - deduplication happens there
        app_version_details['tools'].extend(participants_toolkits)
    # Pass current participant ID so SDK can identify self for loop prevention
    app_version_details['current_participant_id'] = msg_group.sent_to_id
    # Identifiers only: the payload carries expanded toolkit configurations (credential material)
    log.debug(
        'Generated chat application version details payload for question_id=%s: application_id=%s version_id=%s tools=%d',
        predict_payload.question_id, app_version_details.get('application_id'), app_version_details.get('id'),
        len(app_version_details.get('tools') or []),
    )
    return app_version_details


def _resolve_application_llm_settings(
    version_details: dict,
    entity_settings: 'EntitySettingsApplication',
    predict_payload: 'SioPredictModel',
    agent_project_id: int | None,
) -> dict:
    """Resolve llm_settings for an application participant with clear precedence.

    Precedence (highest wins):
      1. predict_payload.llm_settings — one-shot transient override from the request
      2. entity_settings.llm_settings — per-conversation stored override (published public agents only)
      3. version_details.llm_settings — agent version baseline (source of truth)
    """
    # Start from version baseline
    llm_settings = version_details.get('llm_settings', {})
    if llm_settings:
        llm_settings = dict(llm_settings)

    # Per-conversation override for published agents from public project (whole-object replacement)
    is_published_public_agent = (
        version_details.get('status', '') == PublishStatus.published
        and agent_project_id is not None
        and agent_project_id == get_public_project_id()
    )
    if is_published_public_agent and entity_settings.llm_settings:
        override = entity_settings.llm_settings.dict(exclude_none=True)
        if override:
            llm_settings = override

    # Selection is atomic; omitted non-selection settings retain their baseline.
    requested = predict_payload.llm_settings
    if requested and (requested.model_name or requested.selection is not None):
        llm_settings = merge_llm_selection_override(
            llm_settings, requested.dict(exclude_unset=True)
        )

    if is_published_public_agent:
        return validate_and_resolve_llm_settings(predict_payload.project_id, llm_settings)
    return llm_settings


@one_folder_lookup_when_discovering
@check_descriptions_when_discovering
@rank_by_embeddings_when_discovering
def generate_payload(session, msg_group: ConversationMessageGroup, predict_payload: SioPredictModel,
                     strict_skill_mentions: bool = False, run_user_id=None) -> dict:
    participant_chat_settings: ParticipantMapping = session.query(
        ParticipantMapping.entity_settings
    ).where(
        ParticipantMapping.participant_id == msg_group.sent_to_id,
        ParticipantMapping.conversation_id == msg_group.conversation_id
    ).first()

    if not participant_chat_settings:
        raise ValueError(
            f"No participant mapping found for participant_id={msg_group.sent_to_id} "
            f"in conversation_id={msg_group.conversation_id}"
        )

    participant: Participant = msg_group.sent_to

    result = {
        'stream_id': predict_payload.conversation_uuid,
        'project_id': predict_payload.project_id,
        'interaction_uuid': predict_payload.interaction_uuid,
        'chat_history_template': participant_chat_settings.entity_settings.get(
            'chat_history_template', ChatHistoryTemplates.all.value
        ),
        'mcp_tokens': predict_payload.mcp_tokens or {},
        'ignored_mcp_servers': predict_payload.ignored_mcp_servers or [],
        'user_declined_mcp_servers': getattr(predict_payload, 'user_declined_mcp_servers', None) or [],
        'conversation_id': predict_payload.conversation_uuid,  # For planning toolkit scoping
        'should_continue': predict_payload.should_continue or False,
        'hitl_resume': bool(getattr(predict_payload, 'hitl_resume', False)),
        'hitl_action': getattr(predict_payload, 'hitl_action', None),
        'hitl_value': getattr(predict_payload, 'hitl_value', None),
        'hitl_decisions': getattr(predict_payload, 'hitl_decisions', None),
        'mcp_auth_resume': bool(getattr(predict_payload, 'mcp_auth_resume', False)),
        'mcp_auth_action': getattr(predict_payload, 'mcp_auth_action', None),
        'mcp_auth_decisions': getattr(predict_payload, 'mcp_auth_decisions', None),
        'thread_id': predict_payload.thread_id,
    }

    match participant.entity_name:
        case ParticipantTypes.application:
            entity_settings = EntitySettingsApplication.parse_obj(participant_chat_settings.entity_settings)
            result['project_id'] = participant.entity_meta.get('project_id')
            result['application_id'] = participant.entity_meta.get('id')
            result['entity_name'] = (participant.meta or {}).get('name', '')

            # Merge entity_settings into result, excluding llm_settings
            # (llm_settings resolution is handled separately below)
            es_dict = entity_settings.dict()
            es_dict.pop('llm_settings', None)
            result = deep_update(result, es_dict)

            result['version_details'] = generate_application_version_payload(
                session=session,
                msg_group=msg_group,
                predict_payload=predict_payload,
                entity_settings=entity_settings
            )

            # Resolve llm_settings with clear precedence in a single place
            result['llm_settings'] = _resolve_application_llm_settings(
                version_details=result.get('version_details', {}),
                entity_settings=entity_settings,
                predict_payload=predict_payload,
                agent_project_id=participant.entity_meta.get('project_id'),
            )

            # Inject project context into agent instructions (skip for pipelines)
            _vd = result.get('version_details') or {}
            _is_pipeline = _vd.get('agent_type') == AgentTypes.pipeline.value
            if not _is_pipeline:
                result['_routing_projection'] = {'instructions': _vd.get('instructions') or ''}
                _ignore = (_vd.get('meta') or {}).get('ignore_project_context', False)
                if not _ignore:
                    _vd['instructions'], _runtime_ctx = prepare_project_context_delivery(
                        _vd.get('instructions') or '',
                        get_project_context(predict_payload.project_id),
                    )
                    if _runtime_ctx:
                        result['project_context'] = _runtime_ctx
                    else:
                        result['_routing_projection']['instructions'] = _vd['instructions']
                result['version_details'] = _vd

            # IMPORTANT: Use offset(1) to retrieve the previous agent message, skipping the newly created response
            last_agent_message: ConversationMessageGroup = session.query(ConversationMessageGroup).where(
                ConversationMessageGroup.author_participant_id == msg_group.sent_to_id,
                ConversationMessageGroup.conversation_id == msg_group.conversation_id
            ).order_by(desc(ConversationMessageGroup.created_at)).offset(1).first()
            log.debug("last_agent_message=%s", serialize(last_agent_message))
            if last_agent_message:
                result['thread_id'] = last_agent_message.meta.get('thread_id')

            # Merge internal_tools from conversation (UI toggle) and agent version (stored config)
            conversation_internal_tools = msg_group.conversation.meta.get('internal_tools', []) if msg_group.conversation.meta else []
            version_internal_tools = result.get('version_details', {}).get('meta', {}).get('internal_tools', [])
            # Combine both sources, removing duplicates while preserving order
            combined_tools = list(conversation_internal_tools)
            for tool in version_internal_tools:
                if tool not in combined_tools:
                    combined_tools.append(tool)
            result['internal_tools'] = combined_tools

            # Elitea Builder: the SDK BuilderMiddleware places its prompt; pipelines get none
            if builder_block := get_builder_payload(combined_tools, _is_pipeline):
                result['builder'] = builder_block
        # case ParticipantTypes.pipeline:
        #     # TODO: handle as simplified application, but should not ?
        #     entity_settings = EntitySettingsApplication.parse_obj(participant_chat_settings.entity_settings)
        #     result['project_id'] = participant.entity_meta.get('project_id')
        #     result['application_id'] = participant.entity_meta.get('id')
        #     result = deep_update(result, entity_settings.dict())
        #     result['user_input'] = predict_payload.user_input
        #     last_agent_message: ConversationMessageGroup = session.query(ConversationMessageGroup).where(
        #         ConversationMessageGroup.author_participant_id == msg_group.sent_to_id,
        #         ConversationMessageGroup.conversation_id == msg_group.conversation_id
        #     ).order_by(desc(ConversationMessageGroup.created_at)).first()
        #     log.debug(f'{serialize(last_agent_message)=}')
        #     if last_agent_message:
        #         result['thread_id'] = last_agent_message.meta.get('thread_id')
        case ParticipantTypes.dummy:
            author_participant_settings = session.query(
                ParticipantMapping
            ).where(
                ParticipantMapping.participant_id == msg_group.author_participant_id,
                ParticipantMapping.conversation_id == msg_group.conversation_id
            ).first()
            author_settings = EntitySettingsUser.parse_obj(author_participant_settings.entity_settings)
            result['llm_settings'] = author_settings.dict().get('llm_settings', {})
            # Get internal_tools from conversation meta for LLM chats
            llm_chat_internal_tools = msg_group.conversation.meta.get('internal_tools', []) if msg_group.conversation.meta else []
            # For LLM chats, always inject attachment toolkit (is_llm_chat=True)
            result['tools'] = generate_toolkit_payload(
                session=session,
                conversation_uuid=predict_payload.conversation_uuid,
                user_id=msg_group.author_participant.entity_meta['id'],
                conversation_project_id=predict_payload.project_id,
                current_participant_id=msg_group.sent_to_id,
                internal_tools=llm_chat_internal_tools,
                is_llm_chat=True,
                scope_project_id=resolve_builder_scope_project_id(
                    predict_payload.project_id,
                    resolve_turn_runtime_context(msg_group, predict_payload)
                )
            )
            # The registry, its consents among it, is the run's user's: the owner regenerating or a member resuming
            # another member's question must not run on what that member may use or approved (#6748)
            add_project_capabilities(
                result, predict_payload.project_id,
                msg_group.author_participant.entity_meta['id'] if run_user_id is None else run_user_id,
                msg_group.conversation, msg_group.id,
            )
            # Pass current participant ID so SDK can identify self for loop prevention
            result['current_participant_id'] = msg_group.sent_to_id
            # Get instructions: conversation instructions + user's default instructions from profile
            base_instructions = str(msg_group.conversation.instructions or '')
            user_default_instructions = msg_group.conversation.meta.get('default_instructions', '')
            # New chats are seeded with the persona prompt in conversation.instructions; don't append it twice (#7468)
            if user_default_instructions and user_default_instructions.strip() in base_instructions:
                result['instructions'] = base_instructions
            elif user_default_instructions and base_instructions:
                result['instructions'] = f"{base_instructions}\n\n{user_default_instructions}"
            elif user_default_instructions:
                result['instructions'] = user_default_instructions
            else:
                result['instructions'] = base_instructions

            # Typed authored requirements, before disclosure/tool scaffolding.
            result['_routing_projection'] = {'instructions': result['instructions']}
            # Inject project context into LLM chat instructions
            result['instructions'], _runtime_ctx = prepare_project_context_delivery(
                result.get('instructions') or '',
                get_project_context(predict_payload.project_id),
            )
            if _runtime_ctx:
                result['project_context'] = _runtime_ctx
            else:
                result['_routing_projection']['instructions'] = result['instructions']

            if builder_block := get_builder_payload(llm_chat_internal_tools):
                result['builder'] = builder_block

            if predict_payload.llm_settings:
                result['llm_settings'] = merge_llm_selection_override(
                    result['llm_settings'], predict_payload.llm_settings.dict(exclude_none=True)
                )
            result['internal_tools'] = llm_chat_internal_tools
            # Get persona from conversation settings (user's saved preference), default to 'generic'
            result['persona'] = msg_group.conversation.meta.get('persona', 'generic')

        case ParticipantTypes.skill:
            try:
                skill_payload = build_skill_participant_payload(
                    session, msg_group, predict_payload, participant_chat_settings.entity_settings,
                )
            except SkillParticipantError as e:
                raise PayloadGenerationError(str(e), code=e.code) from e
            result.update(skill_payload)
        case ParticipantTypes.toolkit:
            # Toolkit participant: generate payload for toolkit tool call
            toolkit_payload = generate_toolkit_participant_payload(
                session=session,
                msg_group=msg_group,
                predict_payload=predict_payload
            )
            # Merge toolkit payload into result
            result = deep_update(result, toolkit_payload)
            return result

    # Continue flow can provide explicit user_input (e.g., a custom continue note).
    # Fall back to the original message-group content when absent.
    continues_with_own_text = getattr(predict_payload, 'should_continue', False) and predict_payload.user_input is not None
    if continues_with_own_text:
        result['user_input'] = predict_payload.user_input
    else:
        result['user_input'] = generate_user_input(msg_group)

    # Internal RPC argument only; never parsed from the public request DTO.
    result.setdefault('_routing_projection', {})['task'] = (
        predict_payload.user_input if getattr(predict_payload, 'should_continue', False) and predict_payload.user_input is not None
        else generate_user_input(msg_group, include_context=False)
    )

    # Add steps limit parameter if any
    result['steps_limit'] = msg_group.conversation.meta.get('steps_limit', None)

    try:
        apply_participant_skill_mentions(
            session, msg_group, result, predict_payload.project_id, strict_mentions=strict_skill_mentions,
            mention_source=generate_user_input(msg_group) if continues_with_own_text else None,
        )
    except SkillInvocationLimitError as e:
        raise PayloadGenerationError(str(e), code=e.code) from e
    except UnknownSkillMentionError as e:
        raise PayloadGenerationError(str(e)) from e

    return result


def resolve_target_application_context(
    session, conversation_id: int, participant, chat_project_id: int,
) -> tuple:
    application_id = participant.entity_meta.get('id')
    version_id = _pinned_version_id(session, conversation_id, participant.id)
    owner_project_id = participant.entity_meta.get('project_id')

    if owner_project_id is None or owner_project_id == chat_project_id:
        return _read_application_context(session, application_id, version_id)

    try:
        with db.get_session(owner_project_id) as owner_session:
            return _read_application_context(owner_session, application_id, version_id)
    except Exception:
        log.warning(
            "Could not read project %s for application %s; treating as an agent with no "
            "stored builder tools",
            owner_project_id, application_id, exc_info=True,
        )
        return False, []


def read_target_version_skills(session, conversation_id: int, participant, chat_project_id: int) -> Optional[dict]:
    if participant is None or participant.entity_name != ParticipantTypes.application:
        return None
    version_id = _pinned_version_id(session, conversation_id, participant.id)
    owner_project_id = participant.entity_meta.get('project_id')
    if owner_project_id is None or owner_project_id == chat_project_id:
        return _version_skills(session, version_id)
    with db.get_session(owner_project_id) as owner_session:
        return _version_skills(owner_session, version_id)


def _version_skills(session, version_id) -> Optional[dict]:
    if not version_id:
        return None
    version = session.query(ApplicationVersion).options(
        selectinload(ApplicationVersion.skill_mappings),
    ).filter(ApplicationVersion.id == version_id).first()
    if not version:
        return None
    return {'agent_type': version.agent_type, 'skills': build_skill_mappings_list(version.skill_mappings)}


def _pinned_version_id(session, conversation_id: int, participant_id: int):
    participant_mapping = session.query(ParticipantMapping.entity_settings).where(
        ParticipantMapping.participant_id == participant_id,
        ParticipantMapping.conversation_id == conversation_id,
    ).first()
    if not participant_mapping:
        return None
    return (participant_mapping.entity_settings or {}).get('version_id')


def _read_application_context(session, application_id, version_id) -> tuple:
    return (
        _has_any_pipeline_version(session, application_id),
        _version_internal_tools(session, version_id),
    )


def _has_any_pipeline_version(session, application_id) -> bool:
    if not application_id:
        return False
    return session.query(ApplicationVersion.id).filter(
        ApplicationVersion.application_id == application_id,
        ApplicationVersion.agent_type == AgentTypes.pipeline.value,
    ).first() is not None


def _version_internal_tools(session, version_id) -> list:
    if not version_id:
        return []
    version_row = session.query(ApplicationVersion.meta).filter(
        ApplicationVersion.id == version_id
    ).first()
    if not version_row:
        return []
    return list((version_row[0] or {}).get('internal_tools') or [])


def prepare_conversation_history(
    session, sio, conversation: Conversation, msg_group: ConversationMessageGroup,
):
    """
    :param session: database session
    :param sio: socketio instance (unused, kept for API compatibility)
    :param conversation: conversation ORM object
    :param msg_group: message group ORM object
    :return: (message_groups list, summaries list, preserve_instructions bool)

    When a summary exists in context_analytics, only messages after the last summarized
    group are returned. The summary is prepended via the summaries list.
    """
    summaries: list[dict] = []
    preserve_instructions: bool = True

    context_analytics = (conversation.meta or {}).get('context_analytics', {})
    last_summarization = context_analytics.get('last_summarization') if context_analytics else None
    last_summarized_group_id = (
        last_summarization.get('last_summarized_group_id') if last_summarization else None
    )

    if last_summarized_group_id and last_summarization.get('summary_content'):
        chat_history_groups = conversation.message_groups.options(
            selectinload(ConversationMessageGroup.message_items)
        ).where(
            ConversationMessageGroup.id > last_summarized_group_id,
            ConversationMessageGroup.created_at < msg_group.created_at,
        ).order_by(
            asc(ConversationMessageGroup.created_at)
        ).all()
        summaries = [{'summary_content': last_summarization['summary_content']}]
    else:
        chat_history_template = ChatHistoryTemplates.all.value
        try:
            chat_history_template = int(chat_history_template)
            chat_history_groups = list(reversed(conversation.message_groups.options(
                selectinload(ConversationMessageGroup.message_items)
            ).where(
                ConversationMessageGroup.created_at < msg_group.created_at,
            ).order_by(
                desc(ConversationMessageGroup.created_at)
            ).limit(chat_history_template).all()))
        except ValueError:
            chat_history_groups = conversation.message_groups.options(
                selectinload(ConversationMessageGroup.message_items)
            ).where(
                ConversationMessageGroup.created_at < msg_group.created_at
            ).order_by(
                asc(ConversationMessageGroup.created_at)
            ).all()

    return list(chat_history_groups), summaries, preserve_instructions


class RPC:
    @web.rpc("chat_predict_sio", "chat_predict_sio")
    def predict_sio(
        self, sid: str | None, data: dict, await_task_timeout: int = -1, return_message_ids: bool = False,
        return_chat_history: bool = False, eligible_for_autoapproval: bool = False,
    ) -> Optional[str | dict]:
        try:
            parsed = SioPredictModel.model_validate(data)
        except ValidationError as e:
            raise SioValidationError(
                sio=self.context.sio,
                sid=sid,
                event=SioEvents.chat_predict.value,
                error=e.errors(),
                stream_id=data.get("conversation_uuid"),
                message_id=data.get("payload", {}).get("message_id"),
            )

        if sid:
            current_user = auth.current_user(
                auth_data=auth.sio_users[sid]
            )
        else:
            current_user = auth.current_user()
        
        with db.get_session(parsed.project_id) as session:
            conversation: Conversation = session.query(Conversation).where(
                Conversation.uuid == parsed.conversation_uuid
            ).first()
            # Checked before any write so a rejected sender leaves no trace in the conversation
            denied = check_post_access(parsed.project_id, conversation, current_user['id'])
            if denied:
                denied_error = denied[0]['error']
                if sid:
                    raise SioValidationError(
                        sio=self.context.sio,
                        sid=sid,
                        event=SioEvents.chat_predict.value,
                        error=denied_error,
                        stream_id=parsed.conversation_uuid,
                        message_id=parsed.question_id,
                    )
                return {"error": denied_error}

            mentioned_user_ids, mention_refusal = check_mentions(
                parsed.project_id, conversation, current_user['id'], parsed.mentioned_user_ids,
            )
            if mention_refusal:
                if sid:
                    raise SioValidationError(
                        sio=self.context.sio,
                        sid=sid,
                        event=SioEvents.chat_predict.value,
                        error=mention_refusal['error'],
                        stream_id=parsed.conversation_uuid,
                        message_id=parsed.question_id,
                        details={'rejected_user_ids': mention_refusal['rejected_user_ids']},
                    )
                return mention_refusal

            context_management_enabled = get_context_manager_feature_flag(
                parsed.project_id,
            )

            if parsed.participant_id is None and not parsed.user_ids and not mentioned_user_ids:
                dummy_participant, _ = get_or_create_one(
                    session=session,
                    entity_name=ParticipantTypes.dummy,
                    entity_meta=ParticipantEntityDummy()
                )
                parsed.participant_id = dummy_participant.id
                # in case dummy is not added yet to this conversation
                dummy_participant_data = ParticipantCreate(
                    entity_name=ParticipantTypes.dummy,
                    entity_meta=ParticipantEntityDummy()
                )
                try:
                    add_participant_to_conversation(
                        session=session,
                        participant=dummy_participant_data,
                        conversation=conversation,
                        project_id=parsed.project_id,
                        initiator_id=None
                    )
                    session.refresh(conversation)

                except ValueError:
                    # Dummy already in conversation
                    pass

            author_participant, _ = get_or_create_one(
                session=session,
                entity_name=ParticipantTypes.user,
                entity_meta=ParticipantEntityUser(id=current_user['id'])
            )

            room = get_chat_room(conversation.uuid)

            # question_id is client-supplied and lands verbatim in the unique
            # ConversationMessageGroup.uuid, so a resend of an already-stored turn
            # used to surface as an IntegrityError at the next autoflush instead.
            duplicate_question = session.query(ConversationMessageGroup.id).filter(
                ConversationMessageGroup.uuid == parsed.question_id
            ).first()
            if duplicate_question is not None:
                log.warning(
                    "Rejecting resend of question_id %s in conversation %s",
                    parsed.question_id, parsed.conversation_uuid,
                )
                emit_refusal(
                    self.context.sio, sid, room, SioEvents.chat_predict.value,
                    'This message has already been submitted', parsed.conversation_uuid, parsed.question_id,
                )
                return {"error": "This message has already been submitted"}

            conversation.meta = with_execution_type(conversation.meta, TriggerType.CHAT)
            # Checkpoint A (#6886): before the turn is stored, broadcast or used to
            # name the conversation. A blocked turn is stored redacted with the refusal
            # as its answer (plan D5), so the card survives a reload; REST callers get
            # the error raised (422) and nothing is stored
            try:
                parsed.user_input, input_guardrail_verdict = check_chat_input(
                    parsed.user_input, parsed.project_id, current_user['id'],
                    entity=participant_entity(
                        session.get(Participant, parsed.participant_id) if parsed.participant_id else None
                    ),
                )
            except InputGuardrailBlockedError as blocked:
                if not sid:
                    raise
                stored_ids = self._store_blocked_turn(
                    session, conversation, author_participant, parsed, blocked, room, sid,
                ) or {}
                self.context.sio.emit(
                    event=SioEvents.chat_predict.value,
                    data={
                        'type': 'input_guardrail_blocked',
                        'stream_id': parsed.conversation_uuid,
                        'message_id': parsed.question_id,
                        'question_id': parsed.question_id,
                        # The sender's placeholders carry client-made ids; without the stored
                        # ones an edit or regenerate of the card cannot find the rows (#6886)
                        **stored_ids,
                        'content': blocked.message,
                        'response_metadata': {
                            'human_readable': blocked.message,
                            'input_guardrail': blocked.verdict(),
                        },
                    },
                    to=sid,
                )
                return {"error": blocked.type, **blocked.body()}

            target = session.get(Participant, parsed.participant_id) if parsed.participant_id else None
            try:
                with session.no_autoflush:
                    validate_turn_skill_limit(
                        session, conversation.id, target, parsed.user_input, parsed.project_id,
                        lambda: read_target_version_skills(session, conversation.id, target, parsed.project_id),
                        conversation=conversation, sender_id=(author_participant.entity_meta or {}).get('id'),
                    )
            except SkillInvocationLimitError as limit:
                self.check_and_generate_conversation_name(parsed.project_id, 'New Chat', room, conversation)
                if sid:
                    raise SioValidationError(
                        sio=self.context.sio,
                        sid=sid,
                        event=SioEvents.chat_predict.value,
                        error=limit.refusal(),
                        stream_id=parsed.conversation_uuid,
                        message_id=parsed.question_id,
                    )
                return limit.refusal()

            self.check_and_generate_conversation_name(
                parsed.project_id, parsed.user_input, room, conversation
            )

            if not any(p.id == author_participant.id for p in conversation.participants):
                conversation.participants.append(author_participant)
                participant_model = ParticipantBase.from_orm(author_participant)
                if participant_model.entity_name == ParticipantTypes.user.value:
                    authors_data = get_authors_data([participant_model.entity_meta['id']])
                    if authors_data:
                        participant_model.meta['user_name'] = authors_data[0].get('name')
                        participant_model.meta['user_avatar'] = authors_data[0].get('avatar')
                self.context.sio.emit(
                    event=SioEvents.chat_participant_update,
                    data=participant_model.dict(),
                    room=room,
                )

            try:
                client = self.get_redis_client()
                conversation_locked_key: str = get_conversation_locked_key(parsed.project_id, parsed.conversation_uuid)
                is_conversation_locked: bool = client.get(conversation_locked_key) == 'true'

                if is_conversation_locked:
                    log.error("Conversation is locked while summarization is in progress")
                    emit_refusal(
                        self.context.sio, sid, room, SioEvents.chat_predict.value,
                        'Conversation is locked while summarization is in progress',
                        parsed.conversation_uuid, parsed.question_id,
                    )
                    return {"error": "Conversation is locked while summarization is in progress"}
            except redis.exceptions.ConnectionError:
                log.error("Redis connection error")
                emit_refusal(
                    self.context.sio, sid, room, SioEvents.chat_predict.value,
                    "Redis connection error", parsed.conversation_uuid, parsed.question_id,
                )
                return {"error": "Redis connection error"}

            # Cleanup: Remove any paused/empty response messages from previous MCP auth interruptions
            # If user sends a new message instead of clicking "Continue", we should clean up the empty response
            paused_empty_responses = session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.conversation_id == conversation.id,
                ConversationMessageGroup.is_streaming == False,
                ConversationMessageGroup.reply_to_id.isnot(None),  # It's a response message
            ).all()
            
            for paused_msg in paused_empty_responses:
                # Check if the message has no content (empty response waiting for auth)
                has_content = session.query(TextMessageItem).filter(
                    TextMessageItem.message_group_id == paused_msg.id
                ).first() is not None
                
                if not has_content:
                    log.debug(f"Cleaning up paused empty response message: {paused_msg.uuid}")
                    session.delete(paused_msg)
            
            session.flush()

            msg_group_meta = dict()
            msg_group_meta['mentioned_user_ids'] = mentioned_user_ids
            if parsed.interaction_uuid:
                # todo: add [30] min check last message for interaction_uuid
                msg_group_meta['interaction_uuid'] = parsed.interaction_uuid
            if input_guardrail_verdict:
                msg_group_meta['input_guardrail'] = input_guardrail_verdict
            
            # Initialize context metadata for new message group
            if context_management_enabled:
                msg_group_meta['context'] = {
                    'token_count': None,  # Will be calculated below
                    'weight': 1.0,
                    'included': True,
                    'priority': 1.0,
                    'created_at': datetime.now(tz=timezone.utc).isoformat()
                }
            
            msg_group: ConversationMessageGroup = ConversationMessageGroup(
                uuid=parsed.question_id,
                conversation=conversation,
                author_participant=author_participant,
                sent_to_id=parsed.participant_id,
                meta=msg_group_meta,
            )
            msg: TextMessageItem = TextMessageItem(
                message_group=msg_group,
                item_type=TextMessageItem.__mapper_args__['polymorphic_identity'],
                content=parsed.user_input,
                order_index=0,
            )
            session.add(msg_group)
            session.add(msg)

            # Determine once whether this turn targets a pipeline application.
            # Pipelines consume the raw user input directly and must not receive
            # the synthetic <runtime_context> block (see below) or attachment
            # graph-state handling further down.
            target_is_pipeline = False
            target_version_internal_tools = []
            target_participant = None
            if parsed.participant_id:
                target_participant = session.query(Participant).filter(
                    Participant.id == parsed.participant_id
                ).first()
                if (
                    target_participant is not None
                    and str(target_participant.entity_name) == ParticipantTypes.application.value
                ):
                    target_is_pipeline, target_version_internal_tools = (
                        resolve_target_application_context(
                            session, conversation.id, target_participant, parsed.project_id
                        )
                    )

            targets_skill = (
                target_participant is not None and target_participant.entity_name == ParticipantTypes.skill.value
            )
            conversation_internal_tools = (conversation.meta or {}).get('internal_tools', [])
            turn_internal_tools = list(conversation_internal_tools) + target_version_internal_tools
            if not targets_skill and should_inject_runtime_context(turn_internal_tools, target_is_pipeline):
                effective_runtime_context = dict(parsed.runtime_context) if parsed.runtime_context else {}

                # Always set server-side truth values
                effective_runtime_context['user_id'] = current_user['id']
                effective_runtime_context['project_id'] = resolve_builder_scope_project_id(
                    parsed.project_id, parsed.runtime_context
                )

                from ..models.message_items.context import ContextMessageItem
                context_msg = ContextMessageItem(
                    message_group=msg_group,
                    item_type=ContextMessageItem.__mapper_args__['polymorphic_identity'],
                    order_index=-1,
                    context_data=effective_runtime_context,
                    context_type='support_assistant_context',
                )
                session.add(context_msg)

            session.flush()

            response_msg = None
            if msg_group.sent_to_id:
                response_msg: ConversationMessageGroup = ConversationMessageGroup(
                    conversation=conversation,
                    author_participant_id=msg_group.sent_to_id,
                    is_streaming=True,
                    reply_to_id=msg_group.id,
                    created_at=datetime.now(tz=timezone.utc) + timedelta(seconds=1),
                )
                session.add(response_msg)
                session.flush()

            is_pipeline = target_is_pipeline
            pipeline_attachment_filepaths = []

            if parsed.attachments_info:
                try:
                    msg_group = process_attachment_message_items(
                        session,
                        parsed.project_id,
                        msg_group,
                        parsed.attachments_info,
                        stream_id=parsed.conversation_uuid,
                        message_id=str(response_msg.uuid) if response_msg else None,
                        user_id=current_user['id'],
                        sid=sid,
                        llm_settings=resolve_attachment_llm_settings(
                            session, parsed, conversation.id, target_participant,
                        ),
                        pipeline_mode=is_pipeline,
                    )
                    # Collect attachment filepaths from pipeline text chunks for graph state injection
                    if is_pipeline:
                        for item in msg_group.message_items:
                            if isinstance(item, AttachmentMessageItem):
                                for chunk in (item.content or []):
                                    if isinstance(chunk, dict) and 'attachment_filepath' in chunk:
                                        pipeline_attachment_filepaths.append(chunk['attachment_filepath'])
                except Exception as e:
                    log.error(e)
                    room = get_chat_room(parsed.conversation_uuid)
                    emit_refusal(
                        self.context.sio, sid, room, SioEvents.chat_predict.value, str(e),
                        parsed.conversation_uuid, parsed.question_id,
                    )
                    return {"error": str(e)}

            session.commit()
            session.refresh(msg_group)

            # session.add(msg_group)  # Ensure the updated token count is tracked

            room = get_chat_room(parsed.conversation_uuid)
            self.context.sio.emit(
                event=SioEvents.chat_predict.value,
                data={
                    'type': 'chat_user_message',
                    **serialize(MessageGroupDetail.model_validate(msg_group))
                },
                room=room,
                skip_sid=sid
            )
            if sid and input_guardrail_verdict:
                # The sender's optimistic copy still holds what they typed; replace it
                # with the stored (redacted) text and show the notice (#6886)
                self.context.sio.emit(
                    event=SioEvents.chat_predict.value,
                    data={
                        'type': 'input_guardrail_notice',
                        'stream_id': parsed.conversation_uuid,
                        'message_id': parsed.question_id,
                        'question_id': parsed.question_id,
                        'content': parsed.user_input if input_guardrail_verdict.get('action') == 'redact' else None,
                        'response_metadata': {'input_guardrail': input_guardrail_verdict},
                    },
                    to=sid,
                )

            notified_user_ids = set()
            if parsed.user_ids:
                mentioned_participants = session.query(Participant).filter(
                    Participant.id.in_(parsed.user_ids),
                    Participant.entity_name == ParticipantTypes.user
                ).all()
                for participant in mentioned_participants:
                    auth_user_id = participant.entity_meta.get('id')
                    if not auth_user_id:
                        continue
                    notified_user_ids.add(str(auth_user_id))
                    try:
                        notify_user_mentioned_in_conversation(
                            project_id=parsed.project_id,
                            user_id=auth_user_id,
                            conversation=conversation,
                            initiator_id=current_user['id'],
                            message_id=parsed.question_id
                        )
                    except Exception as e:
                        log.warning(f'Failed to notify mentioned user (participant {participant.id}): {e}')

            if mentioned_user_ids:
                # Another message may add one of these people first; the retry skips them, a second miss only delays their participant entry
                if not self.add_mentioned_users_as_participants(session, conversation, mentioned_user_ids, room):
                    self.add_mentioned_users_as_participants(session, conversation, mentioned_user_ids, room)
                for user_id in mentioned_user_ids:
                    if str(user_id) in notified_user_ids:
                        continue
                    try:
                        notify_user_mentioned_in_conversation(
                            project_id=parsed.project_id,
                            user_id=user_id,
                            conversation=conversation,
                            initiator_id=current_user['id'],
                            message_id=parsed.question_id
                        )
                    except Exception as e:
                        log.warning(f'Failed to notify mentioned user {user_id}: {e}')

            if msg_group.sent_to_id:
                # here we need to generate payload
                if rpc_func := CHAT_PREDICT_MAPPER.get(msg_group.sent_to.entity_name):
                    try:
                        payload: dict = generate_payload(
                            session, msg_group=msg_group, predict_payload=parsed, strict_skill_mentions=True,
                            run_user_id=current_user['id'],
                        )
                    except PayloadGenerationError as e:
                        # raise SioValidationError(
                        #     sio=self.context.sio,
                        #     sid=sid,
                        #     event=SioEvents.chat_predict.value,
                        #     error=str(e),
                        #     stream_id=parsed.conversation_uuid,
                        #     message_id=parsed.question_id,
                        # )
                        log.error(e)
                        response_msg.is_streaming = False
                        session.commit()
                        emit_refusal(
                            self.context.sio, sid, room, SioEvents.chat_predict.value, e.content,
                            parsed.conversation_uuid, parsed.question_id,
                        )
                        return {"error": str(e)}

                    if eligible_for_autoapproval:
                        payload['auto_approve_sensitive_actions'] = True
                        log.debug('[SENSITIVE] Auto-approve sensitive actions enabled for SIO request (eligible_for_autoapproval)')

                    # Pass pipeline attachment filepaths so the indexer can inject them into graph state
                    if pipeline_attachment_filepaths:
                        payload['input_attachments'] = pipeline_attachment_filepaths

                    chat_history_groups, summaries, preserve_instructions = prepare_conversation_history(
                        session, self.context.sio,
                        conversation, msg_group
                    )
                    if not preserve_instructions:
                        payload['instructions'] = None

                    payload['chat_history'], history_group_ids = generate_payload_chat_history(
                        session, payload, chat_history_groups, summaries,
                        is_pipeline=is_pipeline, config=this.descriptor.config,
                    )
                    payload[INSPECTED_PAYLOAD_KEY] = accepted_history_hashes(chat_history_groups)
                    log.debug('chat payload["chat_history"] has %d messages', len(payload["chat_history"]))

                    context_meta = {
                        'context': {
                            'token_count': None,  # Will be calculated when stream ends
                            'weight': 1.0,
                            'included': True,
                            'priority': 1.0,
                            'created_at': datetime.now(tz=timezone.utc).isoformat()
                        }
                    }
                    if context_management_enabled:
                        context_meta['chat_history_group_ids'] = history_group_ids
                    execution_generation = str(uuid4())
                    context_meta = begin_execution_generation(
                        context_meta if context_management_enabled else {},
                        execution_generation,
                    )
                    response_msg.meta = context_meta
                    session.commit()

                    payload['message_id'] = str(response_msg.uuid)
                    payload[EXECUTION_GENERATION_KEY] = execution_generation

                    skill_rpc_kwargs, start_event_content = pop_skill_dispatch(payload, {
                        'participant_id': msg_group.sent_to_id,
                        'question_id': str(msg_group.uuid),
                    })
                    record_skill_run(session, response_msg, start_event_content)
                    # returns result only for applications
                    try:
                        result = getattr(self.context.rpc_manager.call, rpc_func)(
                            sid, payload, SioEvents.chat_predict.value,
                            start_event_content=start_event_content,
                            chat_project_id=parsed.project_id,
                            await_task_timeout=await_task_timeout,
                            user_id=current_user['id'],
                            return_chat_history=return_chat_history,
                            eligible_for_autoapproval=eligible_for_autoapproval,
                            routing_projection=payload.pop('_routing_projection', None),
                            **pop_chat_skills(payload),
                            **pop_project_capabilities(payload),
                            **skill_rpc_kwargs,
                            **authoring_kwargs(conversation, msg_group.sent_to, parsed.project_id, rpc_func),
                            **_chat_trigger_kwargs(rpc_func),

                        )
                    except (PoolSaturationError, SioValidationError) as refused:
                        # Mark the response placeholder as not streaming to avoid stuck chat entry
                        response_msg.is_streaming = False
                        session.commit()
                        # a refusal also stays on the reply, so a reload and Run History show the run as not started (#7228 follow-up)
                        if isinstance(refused, SioValidationError):
                            try:
                                if kept := storable_refusal(refused.error):
                                    persist_run_refusal(session, response_msg, *kept)
                                elif refused.code == RUN_NOT_STARTED_CODE:
                                    persist_run_failure(session, response_msg, GENERIC_MESSAGE)
                            except Exception:  # pylint: disable=W0703
                                log.exception('Failed to keep the refusal on the reply')
                                session.rollback()
                        raise

                    self.finalize_timed_out_response(
                        session, response_msg, result, await_task_timeout, project_id=parsed.project_id,
                    )

                    if return_message_ids:
                        session.refresh(msg_group)
                        session.refresh(response_msg)
                        return {
                            "request_message_group_id": msg_group.id,
                            "response_message_group_id": response_msg.id,
                        }
                    return result

    @web.method()
    def add_mentioned_users_as_participants(self, session, conversation, user_ids, room) -> bool:
        """Add the mentioned people missing from the chat in one commit; False when a duplicate participant mapping rolled it back."""
        present_user_ids = {
            str((p.entity_meta or {}).get('id'))
            for p in conversation.participants
            if p.entity_name == ParticipantTypes.user.value
        }
        missing_user_ids = [uid for uid in user_ids if str(uid) not in present_user_ids]
        if not missing_user_ids:
            return True
        known_participants = {
            str(participant.entity_meta.get('id')): participant
            for participant in session.query(Participant).filter(
                Participant.entity_name == ParticipantTypes.user.value,
                Participant.entity_meta['id'].astext.cast(Integer).in_(missing_user_ids),
            ).all()
        }
        authors = {author['id']: author for author in get_authors_data(missing_user_ids)}
        new_participants = []
        for user_id in missing_user_ids:
            author = authors.get(user_id) or {}
            user_meta = {'user_name': author.get('name'), 'user_avatar': author.get('avatar')}
            participant = known_participants.get(str(user_id))
            if participant is None:
                participant = Participant(
                    entity_name=ParticipantTypes.user.value,
                    entity_meta=ParticipantEntityUser(id=user_id).dict(),
                    meta=user_meta,
                )
                session.add(participant)
            elif not participant.meta:
                participant.meta = user_meta
            new_participants.append(participant)
        conversation.participants.extend(new_participants)
        try:
            session.commit()
        except IntegrityError:
            session.rollback()
            log.warning("Mentioned users %s were added to conversation %s concurrently", missing_user_ids, conversation.id)
            return False
        for participant in new_participants:
            self.context.sio.emit(
                event=SioEvents.chat_participant_update,
                data=ParticipantBase.from_orm(participant).dict(),
                room=room,
            )
        return True

    @web.method()
    def _store_blocked_turn(self, session, conversation, author_participant, parsed, blocked, room, sid):
        """Store a turn checkpoint A refused: the input redacted, the refusal as its answer.

        Plan D5: a reload shows the same card, and the stored copy never holds the value.
        Never raises; on failure the refusal still reaches the sender, unstored.

        Returns the stored ids the sender's placeholders need (``response_message_id``,
        ``question_item_uuid``), or None when nothing was stored.
        """
        verdict = blocked.verdict()
        stored_ids = {}
        try:
            stored_input = redacted_input(parsed.user_input)
            msg_group = ConversationMessageGroup(
                uuid=parsed.question_id,
                conversation=conversation,
                author_participant=author_participant,
                sent_to_id=parsed.participant_id,
                meta={'input_guardrail': verdict},
            )
            question_item = TextMessageItem(
                message_group=msg_group,
                item_type=TextMessageItem.__mapper_args__['polymorphic_identity'],
                content=stored_input,
                order_index=0,
            )
            session.add(msg_group)
            session.add(question_item)
            session.flush()
            stored_ids['question_item_uuid'] = str(question_item.uuid)
            if msg_group.sent_to_id:
                response_msg = ConversationMessageGroup(
                    conversation=conversation,
                    author_participant_id=msg_group.sent_to_id,
                    is_streaming=False,
                    reply_to_id=msg_group.id,
                    created_at=datetime.now(tz=timezone.utc) + timedelta(seconds=1),
                    meta={'is_error': True, 'error': blocked.message, 'input_guardrail': verdict},
                )
                session.add(response_msg)
                session.flush()
                stored_ids['response_message_id'] = str(response_msg.uuid)
                session.add(TextMessageItem(
                    message_group=response_msg,
                    item_type=TextMessageItem.__mapper_args__['polymorphic_identity'],
                    content=blocked.message,
                    order_index=0,
                ))
            session.commit()
            session.refresh(msg_group)
            self.context.sio.emit(
                event=SioEvents.chat_predict.value,
                data={'type': 'chat_user_message', **serialize(MessageGroupDetail.model_validate(msg_group))},
                room=room,
                skip_sid=sid,
            )
            if isinstance(stored_input, str):
                # The sender's optimistic copy holds what they typed; match the stored copy
                self.context.sio.emit(
                    event=SioEvents.chat_predict.value,
                    data={
                        'type': 'input_guardrail_notice',
                        'stream_id': parsed.conversation_uuid,
                        'message_id': parsed.question_id,
                        'question_id': parsed.question_id,
                        'content': stored_input,
                        'response_metadata': {'input_guardrail': verdict},
                    },
                    to=sid,
                )
        except Exception:  # pylint: disable=W0703
            log.exception('[INPUT_GUARDRAIL] Failed to store the blocked turn')
            session.rollback()
            return None
        # The first turn still names the conversation, or its "naming" spinner never clears
        text = stored_input if isinstance(stored_input, str) else ' '.join(
            b.get('text') or '' for b in stored_input or [] if isinstance(b, dict) and b.get('type') == 'text'
        )
        self.check_and_generate_conversation_name(parsed.project_id, text or 'New Chat', room, conversation)
        return stored_ids

    @web.method()
    def _wait_parallel_hitl_ack(self, message_id, decision_id, phase, timeout=0.75):
        """Bounded wait for the active worker's offer/commit acknowledgement."""
        key = decision_ack_key(message_id, decision_id, phase)
        deadline = time.monotonic() + timeout
        client = self.get_redis_client()
        while time.monotonic() < deadline:
            value = client.get(key)
            if value is not None:
                client.delete(key)
                if isinstance(value, bytes):
                    value = value.decode('utf-8', errors='replace')
                return value == '1'
            time.sleep(0.025)
        return None

    @web.method()
    def _supervised_decision(self, parsed, pending_hitl, pending_auth, generation):
        """Return one exact live decision when the selected card is supervised."""
        decisions = [
            dict(item) for item in (
                parsed.mcp_auth_decisions
                if parsed.mcp_auth_resume else parsed.hitl_decisions
            ) or []
            if isinstance(item, dict)
        ]
        if decisions:
            candidate = decisions[0]
        elif parsed.mcp_auth_resume:
            request_id = parsed.authorization_request_id
            if not request_id and len(pending_auth) == 1:
                request_id = authorization_identity(pending_auth[0])
            candidate = {
                'interrupt_id': request_id,
                'action': parsed.mcp_auth_action,
            }
        elif parsed.hitl_resume and len(pending_hitl) == 1:
            candidate = {
                'interrupt_id': interrupt_identity(pending_hitl[0]),
                'action': parsed.hitl_action,
                'value': parsed.hitl_value,
            }
        else:
            return None

        interrupt_id = str(candidate.get('interrupt_id') or '')
        all_pending = pending_hitl + pending_auth
        selected = next(
            (
                item for item in all_pending
                if interrupt_identity(item) == interrupt_id
                and item.get('resume_strategy') == 'supervised_child'
            ),
            None,
        )
        if selected is None:
            return None
        return {
            **candidate,
            'decision_id': str(uuid4()),
            'interrupt_id': interrupt_id,
            'tool_call_id': selected.get('tool_call_id'),
            'guardrail_type': selected.get('guardrail_type'),
            'root_thread_id': selected.get('root_thread_id'),
            'execution_generation': generation,
            'pending_interrupt': dict(selected),
        }

    @web.method()
    def _explicit_resume_interrupt_ids(self, parsed):
        """Return stable ids explicitly selected by one continuation request."""
        decisions = (
            parsed.mcp_auth_decisions
            if parsed.mcp_auth_resume
            else parsed.hitl_decisions
        ) or []
        identities = [
            str(item.get('interrupt_id') or '')
            for item in decisions if isinstance(item, dict)
        ]
        if parsed.mcp_auth_resume and parsed.authorization_request_id:
            identities.append(str(parsed.authorization_request_id))
        return {identity for identity in identities if identity}

    @web.method()
    def _resolved_resume_result(self, response_msg, parsed):
        """A repeated exact decision is an idempotent no-op, never a root replay.

        A supervised child can finish between a browser's local click handling
        and a delayed/retried socket emission.  Once Core has tombstoned that
        interrupt, falling through to the ordinary root continuation would
        reconstruct the orchestrator with the original user prompt.  Besides
        duplicating work, that loses the real nested caller which already
        consumed the structured guard result.
        """
        requested = self._explicit_resume_interrupt_ids(parsed)
        if not requested:
            return None
        meta = response_msg.meta or {}
        resolved = {
            str(value) for value in (
                list(meta.get('resolved_hitl_interrupt_ids') or [])
                + list(meta.get('resolved_authorization_request_ids') or [])
            ) if value
        }
        if not requested.issubset(resolved):
            return None
        log.info(
            '[PARALLEL] ignoring repeated resolved HITL decision(s) count=%d '
            'message_id=%s',
            len(requested), response_msg.uuid,
        )
        result = {
            'queued': False,
            'live_resume': False,
            'already_resolved': True,
        }
        pipeline_resolution = meta.get('pipeline_hitl_resolution')
        if (
            isinstance(pipeline_resolution, dict)
            and str(pipeline_resolution.get('interrupt_id') or '') in requested
        ):
            result.update({
                'decision_message_id': pipeline_resolution.get(
                    'decision_message_id'
                ),
                'continuation_message_id': pipeline_resolution.get(
                    'continuation_message_id'
                ),
            })
        return result

    @web.method()
    def _claim_stopped_supervisor_fallback(
        self, session, response_msg, decision,
    ):
        """Claim root recovery when the live owner is already terminal."""
        task_id = response_msg.task_id
        try:
            task_status = self.task_node.get_task_status(task_id)
        except Exception:  # pylint: disable=W0703
            return False
        if task_status != 'stopped':
            return False
        response_msg = session.query(ConversationMessageGroup).where(
            ConversationMessageGroup.uuid == response_msg.uuid
        ).with_for_update(of=ConversationMessageGroup).execution_options(
            populate_existing=True,
        ).first()
        if response_msg is None:
            return False
        response_msg.meta, claimed = claim_supervisor_decision_phase(
            response_msg.meta,
            decision['decision_id'],
            {'fallback_pending'},
            'fallback_starting',
        )
        if claimed:
            flag_modified(response_msg, 'meta')
            session.commit()
        return claimed

    @web.method()
    def _offer_supervised_decision(self, session, response_msg, parsed):
        """Offer an exact decision to the live one-process supervisor.

        Returns a response only after both offer and commit are acknowledged.
        Otherwise the caller continues through the normal durable root resume.
        """
        pending_hitl = pending_interrupts(response_msg.meta)
        pending_auth = pending_authorization_requests(response_msg.meta)
        generation = (response_msg.meta or {}).get(EXECUTION_GENERATION_KEY)
        decision = self._supervised_decision(
            parsed, pending_hitl, pending_auth, generation,
        )
        if decision is None:
            return self._resolved_resume_result(response_msg, parsed)
        root_thread_id = decision.get('root_thread_id') or (
            (response_msg.meta or {}).get('thread_id')
        )
        if not root_thread_id:
            return None

        response_msg.meta = persist_supervisor_decision(
            response_msg.meta, decision, phase='queued',
        )
        flag_modified(response_msg, 'meta')
        session.add(response_msg)
        session.commit()

        # A live parallel supervisor keeps the original worker and SDK
        # Application objects alive while the browser completes OAuth. Those
        # objects hold the pre-auth token snapshot, so transport the fresh token
        # context with the in-memory decision. Keep it out of ``decision``
        # above: message metadata is durable UI state and must never persist
        # credentials. ``persist_supervisor_decision`` also strips this private
        # key defensively.
        transport_decision = dict(decision)
        if parsed.mcp_auth_resume and parsed.mcp_tokens:
            transport_decision['_mcp_tokens'] = dict(parsed.mcp_tokens)
        event_base = {
            'root_thread_id': root_thread_id,
            'thread_id': root_thread_id,
            'decision': transport_decision,
        }
        this.module.event_node.emit('predict_events', {
            'type': 'parallel_hitl_decision_offer', **event_base,
        })
        if self._wait_parallel_hitl_ack(
            str(response_msg.uuid), decision['decision_id'], 'offered',
        ) is not True:
            session.refresh(response_msg)
            response_msg.meta = update_supervisor_decision_phase(
                response_msg.meta, decision['decision_id'], 'fallback_pending',
            )
            flag_modified(response_msg, 'meta')
            session.commit()
            # The aggregate fallback may have checkpointed and stopped before
            # the user clicked.  In that case no future terminal callback exists
            # to consume ``fallback_pending``.  Claim the already-stopped task
            # under the message-row lock and let this request continue through
            # the ordinary durable root-resume path.  If the task is still
            # running, its terminal callback owns recovery instead, avoiding a
            # competing executor while live siblings settle.
            if self._claim_stopped_supervisor_fallback(
                session, response_msg, decision,
            ):
                return None
            return {
                'queued': True,
                'live_resume': False,
                'decision_id': decision['decision_id'],
                'interrupt_id': decision['interrupt_id'],
            }

        this.module.event_node.emit('predict_events', {
            'type': 'parallel_hitl_decision_commit', **event_base,
        })
        commit_ack = self._wait_parallel_hitl_ack(
            str(response_msg.uuid), decision['decision_id'], 'committed',
        )
        if commit_ack is False:
            session.refresh(response_msg)
            response_msg.meta = update_supervisor_decision_phase(
                response_msg.meta, decision['decision_id'], 'fallback_pending',
            )
            flag_modified(response_msg, 'meta')
            session.commit()
            if self._claim_stopped_supervisor_fallback(
                session, response_msg, decision,
            ):
                return None
            return {
                'queued': True,
                'live_resume': False,
                'decision_id': decision['decision_id'],
                'interrupt_id': decision['interrupt_id'],
            }
        if commit_ack is None:
            # The offer already transferred ownership to this worker. Never
            # start a competing root continuation merely because the commit
            # acknowledgement was lost; the durable queued decision remains
            # available to crash/aggregate recovery.
            return {
                'queued': True,
                'live_resume': False,
                'decision_id': decision['decision_id'],
                'interrupt_id': decision['interrupt_id'],
            }
        session.refresh(response_msg)
        if parsed.mcp_auth_resume:
            response_msg.meta = retire_authorization_requests(
                response_msg.meta, [decision['interrupt_id']],
            )
        else:
            response_msg.meta = retire_interrupts(
                response_msg.meta, [decision['interrupt_id']],
            )
        response_msg.meta = update_supervisor_decision_phase(
            response_msg.meta, decision['decision_id'], 'committed',
        )
        response_msg.is_streaming = True
        flag_modified(response_msg, 'meta')
        session.add(response_msg)
        session.commit()
        return {
            'queued': True,
            'live_resume': True,
            'decision_id': decision['decision_id'],
            'interrupt_id': decision['interrupt_id'],
        }

    @web.rpc("chat_continue_predict_sio", "chat_continue_predict_sio")
    def continue_predict_sio(
        self, sid: str | None, data: dict, await_task_timeout: int = -1,
        _internal_token=None, _internal_user_id=None,
    ) -> Optional[str | dict]:
        """
        Continue execution of a paused chat prediction (e.g., after MCP OAuth interruption).
        
        This is a separate endpoint from chat_predict_sio because the "Continue" flow:
        - Uses existing messages instead of creating new ones
        - Has different validation requirements (message_id required, user_input not needed)
        - Shares minimal logic with the normal predict flow
        """
        log.debug(
            "Continue predict: message_id=%s conversation_uuid=%s sid=%s "
            "hitl_resume=%s mcp_auth_resume=%s authorization_request_id=%s "
            "hitl_decisions=%d mcp_auth_decisions=%d "
            "token_limit_continuation=%s user_input_chars=%d",
            data.get("message_id"), data.get("conversation_uuid"), sid,
            bool(data.get("hitl_resume")), bool(data.get("mcp_auth_resume")),
            data.get("authorization_request_id"),
            len(data.get("hitl_decisions") or []),
            len(data.get("mcp_auth_decisions") or []),
            bool(data.get("token_limit_continuation")),
            len(data.get("user_input") or ""),
        )
        try:
            parsed = SioContinuePredictModel.model_validate(data)
        except ValidationError as e:
            raise SioValidationError(
                sio=self.context.sio,
                sid=sid,
                event=SioEvents.chat_predict.value,
                error=e.errors(),
                stream_id=data.get("conversation_uuid"),
                message_id=data.get("message_id"),
            )

        if _internal_token is INTERNAL_CONTINUE_TOKEN and _internal_user_id:
            current_user = {'id': _internal_user_id}
        elif sid:
            current_user = auth.current_user(auth_data=auth.sio_users[sid])
        else:
            current_user = auth.current_user()

        # Owner check of a scheduled run before any resume; an internal replay was checked already
        schedule_decision = None
        if _internal_token is not INTERNAL_CONTINUE_TOKEN:
            schedule_decision, denied = _check_schedule_decision(parsed, current_user['id'])
            if denied:
                return self._refuse_schedule_decision(sid, parsed, denied)
            # #7808: the caller must be allowed to continue this chat, and a run without a schedule record is
            # continued only by the user who started it. A decided schedule run was checked above: its owner may
            # answer a run someone else started, without being in that chat.
            if schedule_decision is None:
                denied = self._continue_access_refusal(parsed, current_user['id'])
                if denied:
                    return self._refuse_schedule_decision(sid, parsed, denied)
        # The owner decides, but the run resumes as the user it started as; the run log keeps who decided
        resume_user_id = _resume_user_id(parsed.project_id, schedule_decision, current_user['id'])
        if resume_user_id != current_user['id']:
            denied = _bare_decision_refusal(parsed)
            if denied:
                return self._refuse_schedule_decision(sid, parsed, denied)
            _drop_caller_inputs(parsed)

        # Stopped-run guard (#4993 Track 2): the chat stop button freezes the
        # run. A stale HITL approval card left in the UI must NOT resume anything
        # — without this, a fan-out child whose stash was cleared on stop falls
        # through to the parent continue flow below and re-fans-out EVERY child,
        # including ones that had already completed. Refuse the resume cleanly.
        if self.is_chat_run_stopped(parsed.message_id):
            log.info("[PARALLEL] continue refused — run stopped (message_id=%s)", parsed.message_id)
            return {"stopped": True}

        # (#7228) a credential form is answered with `created` (its value replaced by the server's own
        # record of the credential the form made) or `cancel`; anything else is refused before any resume
        # (an internal replay carries a decision checked already)
        if parsed.hitl_resume and _internal_token is not INTERNAL_CONTINUE_TOKEN:
            from ..utils.credential_form import FormRefused, check_resume  # pylint: disable=C0415
            try:
                parsed.hitl_value, parsed.hitl_decisions = check_resume(
                    self, parsed.project_id, parsed.message_id, parsed.hitl_action, parsed.hitl_value,
                    parsed.hitl_decisions, current_user['id'])
            except FormRefused as refused:
                raise SioValidationError(
                    sio=self.context.sio, sid=sid, event=SioEvents.chat_predict.value,
                    error=f"{refused.code}: {refused.message}",
                    stream_id=str(parsed.conversation_uuid), message_id=parsed.message_id,
                ) from None

        # Checkpoint A (#6886) for a resume: the replacement input and HITL edit or
        # answer text, before a decision message is stored or any resume dispatches
        resume_question_id = None
        try:
            with db.get_session(parsed.project_id) as session:
                resumed_group = session.query(ConversationMessageGroup).filter(
                    ConversationMessageGroup.uuid == parsed.message_id
                ).first()
                resume_entity = participant_entity(resumed_group.author_participant if resumed_group else None)
                # Explicit FK: ``reply_to`` has no remote_side and loads the reply, not the question
                resumed_question = session.get(
                    ConversationMessageGroup, resumed_group.reply_to_id
                ) if resumed_group and resumed_group.reply_to_id else None
                resume_question_id = str(resumed_question.uuid) if resumed_question else None
            check_resume_input(parsed, parsed.project_id, current_user['id'], entity=resume_entity)
        except InputGuardrailBlockedError as blocked:
            if not sid:
                raise
            self.context.sio.emit(
                event=SioEvents.chat_predict.value,
                data={
                    'type': 'input_guardrail_blocked',
                    'stream_id': str(parsed.conversation_uuid),
                    'message_id': parsed.message_id,
                    **({'question_id': resume_question_id} if resume_question_id else {}),
                    'content': blocked.message,
                    'response_metadata': {
                        'human_readable': blocked.message,
                        'input_guardrail': blocked.verdict(),
                    },
                },
                to=sid,
            )
            return {"error": blocked.type, **blocked.body()}

        # Parallel sub-agent HITL (#4993 Track 2): if this resume targets a
        # parked-fan-out child thread, replay that child directly (with
        # hitl_resume) instead of regenerating the parent message's payload —
        # the approval belongs to the child's own agent identity + checkpoint.
        # The child resumes on its own thread; on completion it fires `stopped`
        # and the reconcile gate wakes the parent.
        child_resume = self._continue_child_resume(sid, parsed, current_user, decided=schedule_decision is not None)
        if child_resume is not None:
            # lean: the write follows the child start, so a decision that came too late is only logged;
            # move it into _continue_child_resume when a schedule run must refuse a parked child
            if _apply_schedule_decision(parsed.project_id, schedule_decision):
                log.warning("Schedule run decision came too late for the resumed child (message_id=%s)",
                            parsed.message_id)
            return child_resume

        # A durable child approval must never degrade into the ordinary parent
        # continue path. Its Redis launch stash can expire while the approval
        # card remains persisted in PostgreSQL; resuming the parent in that
        # situation re-fans out already-completed siblings. Fail closed and let
        # the UI present an expired-run recovery action instead.
        if parsed.thread_id:
            with db.get_session(parsed.project_id) as session:
                persisted = session.query(ConversationMessageGroup).where(
                    ConversationMessageGroup.uuid == parsed.message_id
                ).first()
                expired_child = any(
                    item.get('resume_strategy') == 'aggregate_child'
                    and (item.get('child_thread_id') or item.get('thread_id'))
                    == parsed.thread_id
                    for item in pending_interrupts(
                        persisted.meta if persisted else None
                    )
                ) or any(
                    item.get('resume_strategy') == 'aggregate_child'
                    and (item.get('child_thread_id') or item.get('thread_id'))
                    == parsed.thread_id
                    for item in pending_authorization_requests(
                        persisted.meta if persisted else None
                    )
                )
            if expired_child:
                raise SioValidationError(
                    sio=self.context.sio, sid=sid,
                    event=SioEvents.chat_predict.value,
                    error=(
                        'This sub-orchestrator approval expired and cannot be '
                        'resumed safely. Regenerate the response.'
                    ),
                    stream_id=str(parsed.conversation_uuid),
                    message_id=parsed.message_id,
                )

        # The decision changes the schedule run only now: a guard above that refused left it waiting (EL-7011)
        denied = _apply_schedule_decision(parsed.project_id, schedule_decision)
        if denied:
            return self._refuse_schedule_decision(sid, parsed, denied)

        with db.get_session(parsed.project_id) as session:
            conversation: Conversation = session.query(Conversation).where(
                Conversation.uuid == parsed.conversation_uuid
            ).first()
            
            if not conversation:
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=SioEvents.chat_predict.value,
                    error=f"Conversation {parsed.conversation_uuid} not found",
                    stream_id=str(parsed.conversation_uuid),
                    message_id=parsed.message_id,
                )

            # Find the existing response message that was paused
            response_msg: ConversationMessageGroup = session.query(ConversationMessageGroup).options(
                joinedload(ConversationMessageGroup.author_participant),
                selectinload(ConversationMessageGroup.message_items),
            ).filter(
                ConversationMessageGroup.uuid == parsed.message_id
            ).with_for_update(of=ConversationMessageGroup).populate_existing().first()

            if not response_msg:
                log.warning(f'Continue: No message found with id {parsed.message_id}')
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=SioEvents.chat_predict.value,
                    error=f"No message found with id {parsed.message_id}",
                    stream_id=str(parsed.conversation_uuid),
                    message_id=parsed.message_id,
                )

            # Get the question message (reply_to)
            msg_group = None
            if response_msg.reply_to_id:
                msg_group = session.query(ConversationMessageGroup).filter(
                    ConversationMessageGroup.id == response_msg.reply_to_id
                ).first()

            if not msg_group:
                # If no reply_to, this might be the question message - try to find the response
                log.warning(f'Continue: Message {parsed.message_id} has no reply_to, checking if it is a question message')
                actual_response = session.query(ConversationMessageGroup).options(
                    joinedload(ConversationMessageGroup.author_participant)
                ).filter(
                    ConversationMessageGroup.reply_to_id == response_msg.id
                ).with_for_update(of=ConversationMessageGroup).populate_existing().first()

                if actual_response:
                    msg_group = response_msg  # The "response_msg" is actually the question
                    response_msg = actual_response
                else:
                    log.warning(f'Continue: Message {parsed.message_id} has no reply_to and no responses found')
                    raise SioValidationError(
                        sio=self.context.sio,
                        sid=sid,
                        event=SioEvents.chat_predict.value,
                        error=f"Message {parsed.message_id} has no associated question message",
                        stream_id=str(parsed.conversation_uuid),
                        message_id=parsed.message_id,
                    )

            # Captured before any branch below swaps response_msg or mints a generation
            resumed_run_id = resume_run_id(response_msg.meta, str(response_msg.uuid))

            # Independent in-process fan-out (#6264): first offer the exact
            # invocation-scoped decision to the active root worker. The worker
            # resumes only that child while siblings continue. If no live
            # supervisor accepts the offer, fall through unchanged to the
            # existing durable root-checkpoint continuation below.
            if parsed.hitl_resume or parsed.mcp_auth_resume:
                live_result = self._offer_supervised_decision(
                    session, response_msg, parsed,
                )
                if live_result is not None:
                    return live_result
                session.refresh(response_msg)

            # Retire the exact Track-1/root cards accepted by this resume before
            # the resumed worker can emit its next pause.  Previously the live UI
            # advanced, but the old cards remained in JSONB and all reappeared on
            # refresh.  Tombstones also reject a queued late copy of a resolved
            # pause.  Durable Track-2 children are handled by
            # ``_continue_child_resume`` above.
            if parsed.hitl_resume:
                pending = pending_interrupts(response_msg.meta)
                pending_auth = pending_authorization_requests(response_msg.meta)
                pipeline_history_resume = None
                decisions = [
                    dict(item) for item in (parsed.hitl_decisions or [])
                    if isinstance(item, dict)
                ]
                if decisions:
                    try:
                        # Track-1/in-process aggregates share one root worker
                        # checkpoint. Resume only the selected leaf; the SDK
                        # preserves and re-emits unresolved sibling interrupts.
                        # True parked worker children keep the exact-all rule in
                        # ``_continue_child_resume`` below.
                        resolved_ids, resolved_auth_ids = (
                            partition_root_hitl_decisions(
                                pending, pending_auth, decisions,
                            )
                        )
                    except ValueError as exc:
                        raise SioValidationError(
                            sio=self.context.sio, sid=sid,
                            event=SioEvents.chat_predict.value,
                            error=str(exc),
                            stream_id=str(parsed.conversation_uuid),
                            message_id=parsed.message_id,
                        ) from exc
                    if len(decisions) == 1:
                        decision = decisions[0]
                        selected_interrupt = next((
                            item for item in pending
                            if interrupt_identity(item) == str(
                                decision.get('interrupt_id') or ''
                            )
                        ), None)
                        durable_interrupt = get_direct_pipeline_hitl_interrupt(
                            response_msg,
                            response_msg.meta,
                            selected_interrupt,
                        ) if selected_interrupt else None
                        if durable_interrupt:
                            pipeline_history_resume = (
                                durable_interrupt,
                                decision.get('action'),
                                decision.get('value', ''),
                            )
                else:
                    if len(pending) != 1:
                        raise SioValidationError(
                            sio=self.context.sio, sid=sid,
                            event=SioEvents.chat_predict.value,
                            error=(
                                'A scalar HITL resume requires exactly one '
                                'pending interrupt'
                            ),
                            stream_id=str(parsed.conversation_uuid),
                            message_id=parsed.message_id,
                        )
                    action = parsed.hitl_action
                    available = pending[0].get('available_actions')
                    if (
                        isinstance(available, list) and available
                        and action not in available
                    ):
                        raise SioValidationError(
                            sio=self.context.sio, sid=sid,
                            event=SioEvents.chat_predict.value,
                            error=(
                                f"Action '{action}' is not available for the "
                                'pending interrupt'
                            ),
                            stream_id=str(parsed.conversation_uuid),
                            message_id=parsed.message_id,
                        )
                    resolved_ids = [interrupt_identity(pending[0])]
                    resolved_auth_ids = []
                    durable_interrupt = get_direct_pipeline_hitl_interrupt(
                        response_msg,
                        response_msg.meta,
                        pending[0],
                    )
                    if durable_interrupt:
                        pipeline_history_resume = (
                            durable_interrupt,
                            parsed.hitl_action,
                            parsed.hitl_value,
                        )
                # Elitea Builder (#7383): an Apply click is the only thing that confirms a destructive changeset
                if not _confirm_builder_changesets(
                    pending, decisions, parsed, current_user['id'], resume_user_id,
                ):
                    raise SioValidationError(
                        sio=self.context.sio, sid=sid,
                        event=SioEvents.chat_predict.value,
                        error='This change can no longer be applied; ask for it again.',
                        stream_id=str(parsed.conversation_uuid),
                        message_id=parsed.message_id,
                    )
                response_msg.meta = retire_interrupts(
                    response_msg.meta, resolved_ids,
                )
                response_msg.meta = retire_authorization_requests(
                    response_msg.meta, resolved_auth_ids,
                )
                flag_modified(response_msg, 'meta')

                if pipeline_history_resume:
                    paused_response = response_msg
                    durable_interrupt, decision_action, decision_value = (
                        pipeline_history_resume
                    )
                    author_participant, _ = get_or_create_one(
                        session=session,
                        entity_name=ParticipantTypes.user,
                        entity_meta=ParticipantEntityUser(id=current_user['id']),
                    )
                    msg_group, response_msg = create_pipeline_hitl_resume_segments(
                        session,
                        conversation=conversation,
                        paused_response=paused_response,
                        author_participant=author_participant,
                        interrupt=durable_interrupt,
                        action=decision_action,
                        value=decision_value,
                        execution_generation=str(uuid4()),
                    )
                    if msg_group is None or response_msg is None:
                        return {
                            'queued': False,
                            'already_resolved': True,
                        }
                    session.commit()
                    room = get_chat_room(conversation.uuid)
                    self.context.sio.emit(
                        event=SioEvents.chat_message_sync,
                        data=serialize(
                            MessageGroupDetail.model_validate(paused_response)
                        ),
                        room=room,
                    )
                    self.context.sio.emit(
                        event=SioEvents.chat_predict.value,
                        data={
                            'type': 'chat_user_message',
                            **serialize(
                                MessageGroupDetail.model_validate(msg_group)
                            ),
                        },
                        room=room,
                    )

            if parsed.mcp_auth_resume:
                pending_auth = pending_authorization_requests(response_msg.meta)
                requested_id = parsed.authorization_request_id
                if not requested_id and len(pending_auth) == 1:
                    requested_id = authorization_identity(pending_auth[0])
                selected = [
                    item for item in pending_auth
                    if authorization_identity(item) == str(requested_id or '')
                ]
                if len(selected) != 1:
                    raise SioValidationError(
                        sio=self.context.sio, sid=sid,
                        event=SioEvents.chat_predict.value,
                        error='The toolkit authorization request is missing or already resolved',
                        stream_id=str(parsed.conversation_uuid),
                        message_id=parsed.message_id,
                    )
                if parsed.mcp_auth_action not in {'authorize', 'skip'}:
                    raise SioValidationError(
                        sio=self.context.sio, sid=sid,
                        event=SioEvents.chat_predict.value,
                        error='Toolkit authorization action must be authorize or skip',
                        stream_id=str(parsed.conversation_uuid),
                        message_id=parsed.message_id,
                    )
                response_msg.meta = retire_authorization_requests(
                    response_msg.meta, [requested_id],
                )
                flag_modified(response_msg, 'meta')

            execution_generation = (response_msg.meta or {}).get(
                EXECUTION_GENERATION_KEY,
            )
            if not execution_generation:
                execution_generation = str(uuid4())
                response_msg.meta = begin_execution_generation(
                    response_msg.meta, execution_generation,
                )
                flag_modified(response_msg, 'meta')

            # A block verdict stored by an earlier refused run must not outlive this resume:
            # the meta writer keeps keys a run does not report, so the card would return on reload
            stored_guardrail = (response_msg.meta or {}).get('input_guardrail')
            if isinstance(stored_guardrail, dict) and stored_guardrail.get('action') == 'block':
                response_msg.meta = {k: v for k, v in response_msg.meta.items() if k != 'input_guardrail'}
                flag_modified(response_msg, 'meta')

            # Set streaming back to true
            response_msg.is_streaming = True
            session.commit()

            rpc_func = CHAT_PREDICT_MAPPER.get(response_msg.author_participant.entity_name)
            if not rpc_func:
                # Reset streaming flag since we're erroring out
                response_msg.is_streaming = False
                session.commit()
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=SioEvents.chat_predict.value,
                    error=f"No RPC function found for participant type: {response_msg.author_participant.entity_name}",
                    stream_id=str(parsed.conversation_uuid),
                    message_id=parsed.message_id,
                )

            try:
                payload: dict = generate_payload(session, msg_group=msg_group, predict_payload=parsed,
                                                 run_user_id=resume_user_id)
            except PayloadGenerationError as e:
                log.error(e)
                # Reset streaming flag since we're erroring out
                response_msg.is_streaming = False
                session.commit()
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=SioEvents.chat_predict.value,
                    error=e.content,
                    stream_id=str(parsed.conversation_uuid),
                    message_id=parsed.message_id,
                )

            # Pass any already-generated partial content so the indexer can use it
            # as context when the LangGraph run has no paused checkpoint to resume
            # from (token-limit truncation case: finish_reason == 'length').
            # Strip trailing empty-block artifacts (e.g. '{}') that some reasoning
            # models emit as the last content block when they hit the token limit.
            _EMPTY_BLOCK_ARTIFACTS = ('{}', '{ }')
            sorted_items = sorted(
                (response_msg.message_items or []),
                key=lambda msg_item: (msg_item.order_index or 0),
            )

            def _is_clean_text_item(item) -> bool:
                if item.item_type != 'text_message':
                    return False
                if not isinstance(item.content, str):
                    return False
                stripped = item.content.strip()
                if not stripped:
                    return False
                if stripped in _EMPTY_BLOCK_ARTIFACTS:
                    return False
                # Filter out injected system/context blocks that leaked into a
                # previous response (e.g. from a broken continuation run).
                if stripped.startswith('[ATTACHMENTS]'):
                    return False
                if stripped.startswith('<runtime_context>'):
                    return False
                return True

            truncated_content = ''.join(
                item.content
                for item in sorted_items
                if _is_clean_text_item(item)
            )

            # The UI explicitly identifies a token-limit Continue. Visible
            # partial content remains a legacy signal for older UI versions.
            # HITL and MCP actions always resume their exact checkpoints.
            is_token_limit_continuation_request = is_token_limit_continuation(
                explicitly_requested=parsed.token_limit_continuation,
                truncated_content=truncated_content,
                hitl_resume=parsed.hitl_resume,
                mcp_auth_resume=parsed.mcp_auth_resume,
                has_pending_interrupts=bool(
                    pending_interrupts(response_msg.meta)
                    or pending_authorization_requests(response_msg.meta)
                ),
            )

            # For token-limit continuations: purge dirty items from the DB so
            # they don't appear in the UI. "Dirty" means non-text items, empty
            # artifact blocks, or system messages that leaked in from a prior
            # broken continuation run (e.g. [ATTACHMENTS] / <runtime_context>).
            # Also trim trailing newlines from the last clean item so there is
            # no blank gap between the truncated text and the appended continuation.
            if is_token_limit_continuation_request:
                dirty_items = [item for item in sorted_items if not _is_clean_text_item(item)]
                for dirty_item in dirty_items:
                    session.delete(dirty_item)
                if dirty_items:
                    session.commit()
                    # Rebuild sorted_items without the deleted ones
                    sorted_items = [item for item in sorted_items if item not in dirty_items]

                last_text_item = next(
                    (item for item in reversed(sorted_items) if _is_clean_text_item(item)),
                    None,
                )
                if last_text_item and last_text_item.content != last_text_item.content.rstrip('\n\r'):
                    last_text_item.content = last_text_item.content.rstrip('\n\r')
                    session.add(last_text_item)
                    session.flush()

            try:
                # Use thread_id from payload or fall back to existing message meta
                if not payload.get('thread_id') and response_msg.meta:
                    payload['thread_id'] = response_msg.meta.get('thread_id')
                
                # Override with explicit thread_id from request if provided
                if parsed.thread_id:
                    payload['thread_id'] = parsed.thread_id

                chat_history_groups, summaries, preserve_instructions = prepare_conversation_history(
                    session, self.context.sio, conversation, msg_group
                )
                if not preserve_instructions:
                    payload['instructions'] = None

                continues_pipeline = (
                    (payload.get('version_details') or {}).get('agent_type') == AgentTypes.pipeline.value
                )
                payload['chat_history'], history_group_ids = generate_payload_chat_history(
                    session, payload, chat_history_groups, summaries,
                    is_pipeline=continues_pipeline, config=this.descriptor.config,
                )
                payload[INSPECTED_PAYLOAD_KEY] = accepted_history_hashes(chat_history_groups)
                if is_token_limit_continuation_request:
                    prepare_token_limit_payload(payload, truncated_content)
                payload['message_id'] = str(response_msg.uuid)
                payload[EXECUTION_GENERATION_KEY] = execution_generation

                context_management_enabled = get_context_manager_feature_flag(parsed.project_id)
                if context_management_enabled and response_msg.meta is not None:
                    response_msg.meta['chat_history_group_ids'] = history_group_ids
                    flag_modified(response_msg, 'meta')
                    session.add(response_msg)
                    session.commit()

                skill_rpc_kwargs, start_event_content = pop_skill_dispatch(payload, {
                    'participant_id': response_msg.author_participant_id,
                    'question_id': str(msg_group.uuid),
                })
                record_skill_run(session, response_msg, start_event_content)
                # With a socket the predict RPC takes the user and the stream room of that socket, over `user_id`: a run
                # that resumes as another user gets neither the decider's socket nor the decider as its user
                result = getattr(self.context.rpc_manager.call, rpc_func)(
                    sid if resume_user_id == current_user['id'] else None, payload, SioEvents.chat_predict.value,
                    start_event_content=start_event_content,
                    chat_project_id=parsed.project_id,
                    await_task_timeout=await_task_timeout,
                    user_id=resume_user_id,
                    routing_projection=payload.pop('_routing_projection', None),
                    **pop_chat_skills(payload),
                    **pop_project_capabilities(payload),
                    **skill_rpc_kwargs,
                    **authoring_kwargs(conversation, response_msg.author_participant, parsed.project_id, rpc_func),
                    **_chat_trigger_kwargs(rpc_func),
                    **_approve_all_kwargs(session, conversation, rpc_func, parsed.project_id),
                    **_owner_absent_kwargs(session, conversation, rpc_func),
                    **_resumed_run_kwargs(resumed_run_id, rpc_func),
                )
                self.finalize_timed_out_response(
                    session, response_msg, result, await_task_timeout, project_id=parsed.project_id,
                )
                return result
            except Exception as e:
                # Reset streaming flag on any unexpected error
                log.error(f"Error during continue predict: {e}")
                response_msg.is_streaming = False
                session.commit()
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=SioEvents.chat_predict.value,
                    error=f"Continue execution failed: {str(e)}",
                    stream_id=str(parsed.conversation_uuid),
                    message_id=parsed.message_id,
                )

    @web.method()
    def finalize_timed_out_response(self, session, response_msg, result, await_task_timeout, project_id=None):
        """Close out a response message group whose task was cancelled on blocking timeout.

        Mirrors the stop button (api/v2/task.py) minus the salvage/delete branches: the
        worker is gone, so the row must not stay is_streaming forever.
        """
        # A timeout is the only case returning a bare task_id: a completed run has
        # 'result', maintenance mode has 'error'.
        if await_task_timeout <= 0 or not isinstance(result, dict):
            return
        if 'result' in result or not result.get('task_id'):
            return
        if not this.descriptor.config.get("cancel_on_timeout", True):
            return

        # Refuse a later HITL resume on a run whose worker was killed
        self.mark_chat_run_stopped(str(response_msg.uuid))

        response_msg.is_streaming = False
        if response_msg.meta:
            response_msg.meta = retire_all_interrupts(response_msg.meta)
            response_msg.meta = retire_all_authorization_requests(response_msg.meta)
            flag_modified(response_msg, 'meta')
        timed_out_without_answer = not response_msg.message_items
        if timed_out_without_answer:
            session.add(TextMessageItem(
                message_group=response_msg,
                item_type=TextMessageItem.__mapper_args__['polymorphic_identity'],
                content=TIMEOUT_CANCEL_TEXT,
                order_index=0,
            ))
            response_msg.meta = dict(response_msg.meta or {})
            response_msg.meta['is_error'] = True
            response_msg.meta['error'] = 'the run timed out without a final answer'
            flag_modified(response_msg, 'meta')
        schedule_run_id = (response_msg.conversation.meta or {}).get('schedule_run_id')
        session.commit()

        session.refresh(response_msg)
        self.context.sio.emit(
            event=SioEvents.chat_message_sync,
            data=serialize(MessageGroupDetail.model_validate(response_msg)),
            room=get_chat_room(response_msg.conversation.uuid),
        )
        self._end_chat_run(session, project_id, response_msg, RunStatus.stopped)
        if schedule_run_id:
            finish_schedule_run(
                project_id,
                schedule_run_id,
                'failed' if timed_out_without_answer else 'success',
                'the run timed out without a final answer' if timed_out_without_answer else None,
                response_msg.conversation.id,
                author_id=response_msg.conversation.author_id,
            )

    @web.method()
    def _end_chat_run(self, session, project_id, msg_group, status) -> None:
        """Tell its users' lists a run ended outside the stream-end path (EL-7385)."""
        send_notice(self.context.sio, build_notice(session, project_id, msg_group, status))

    @web.method()
    def _continue_access_refusal(self, parsed, caller_id) -> dict | None:
        """The refusal dict when the caller may not continue the paused answer (#7808), else None."""
        with db.get_session(parsed.project_id) as session:
            conversation = session.query(Conversation).options(
                selectinload(Conversation.participants),
            ).where(Conversation.uuid == parsed.conversation_uuid).first()
            paused = session.query(ConversationMessageGroup.id, ConversationMessageGroup.conversation_id).where(
                ConversationMessageGroup.uuid == parsed.message_id).first()
        # Outside the session: a refusal can wait on the admin RPC, which must not hold a pooled connection
        denied = check_continue_access(parsed.project_id, conversation, paused, caller_id)
        if denied is None:
            return None
        body, status = denied
        log.warning('Continue refused (%s) for user %s on conversation %s', status, caller_id, parsed.conversation_uuid)
        return {**body, 'status': status}

    @web.method()
    def _refuse_schedule_decision(self, sid, parsed, denied: dict) -> dict:
        """The error dict of a refused schedule decision for REST; the socket path raises it (EL-7011)."""
        if sid:
            raise SioValidationError(
                sio=self.context.sio, sid=sid, event=SioEvents.chat_predict.value, error=denied['error'],
                stream_id=str(parsed.conversation_uuid), message_id=parsed.message_id,
            )
        return denied

    @web.method()
    def _continue_child_resume(self, sid, parsed, current_user, decided=False):
        """Resume a parked-fan-out child on its own thread, or None if N/A.

        A parallel sub-agent child pauses for HITL on its OWN thread_id and emits
        its own approval card. When the user approves, the continue request
        carries that child thread_id — we replay the child's stashed launch
        payload with hitl_resume set, on the agents pool, keeping the reconcile
        linkage meta so the child's eventual completion wakes the parent gate.
        Returns the start_task result dict, or None when thread_id is not a known
        child (caller then falls through to the normal parent continue flow).

        `decided`: the schedule decision check passed for this caller, so the schedule owner may answer the card of
        a run an admin started, though the owner is neither the author nor a participant of that chat.
        """
        thread_id = getattr(parsed, 'thread_id', None)
        if not thread_id:
            return None
        stash = self.parallel_dispatch_lookup_child(thread_id)
        if not stash:
            return None

        child_payload = dict(stash.get('child_payload') or {})
        child_meta = dict(stash.get('child_meta') or {})
        if not child_payload:
            return None

        stream_id = stash.get('parent_stream_id')
        message_id = stash.get('parent_message_id')
        if (
            str(message_id) != str(parsed.message_id)
            or str(stream_id) != str(parsed.conversation_uuid)
            or child_meta.get('chat_project_id') != parsed.project_id
        ):
            raise SioValidationError(
                sio=self.context.sio, sid=sid, event=SioEvents.chat_predict.value,
                error='This child interrupt does not belong to the requested chat run',
                stream_id=str(parsed.conversation_uuid), message_id=parsed.message_id,
            )

        # A Redis child-thread id is routing metadata, not authority. Confirm the tenant,
        # conversation, message, and requesting user before replaying the stashed token/payload.
        with db.get_session(parsed.project_id) as session:
            conversation = session.query(Conversation).where(
                Conversation.uuid == parsed.conversation_uuid
            ).first()
            response_msg = session.query(ConversationMessageGroup).where(
                ConversationMessageGroup.uuid == parsed.message_id
            ).first()
            user_is_participant = conversation and any(
                p.entity_name == ParticipantTypes.user.value
                and (p.entity_meta or {}).get('id') == current_user['id']
                for p in conversation.participants
            )
            if (
                not conversation
                or not response_msg
                or response_msg.conversation_id != conversation.id
                or (
                    conversation.author_id != current_user['id']
                    and not user_is_participant
                    and not decided
                )
            ):
                raise SioValidationError(
                    sio=self.context.sio, sid=sid, event=SioEvents.chat_predict.value,
                    error='Child interrupt ownership validation failed',
                    stream_id=str(parsed.conversation_uuid), message_id=parsed.message_id,
                )
            persisted_meta = dict(response_msg.meta or {})

        # Forward the COMPLETE aggregate decision list. Scalar action/value remain only as the
        # single-interrupt compatibility path.
        is_mcp_auth = bool(getattr(parsed, 'mcp_auth_resume', False))
        action = (
            getattr(parsed, 'mcp_auth_action', None)
            if is_mcp_auth else getattr(parsed, 'hitl_action', None)
        )
        value = getattr(parsed, 'hitl_value', None)
        child_decisions = decisions_for_child(
            (
                getattr(parsed, 'mcp_auth_decisions', None)
                if is_mcp_auth else getattr(parsed, 'hitl_decisions', None)
            ),
            thread_id,
            child_meta.get('tool_call_id'),
        )
        pending_for_child = [
            item for item in (
                pending_authorization_requests(persisted_meta)
                if is_mcp_auth else pending_interrupts(persisted_meta)
            )
            if (item.get('child_thread_id') or item.get('thread_id')) == thread_id
        ]
        if is_mcp_auth and getattr(parsed, 'authorization_request_id', None):
            pending_for_child = [
                item for item in pending_for_child
                if authorization_identity(item) == parsed.authorization_request_id
            ]
        if not pending_for_child:
            raise SioValidationError(
                sio=self.context.sio, sid=sid, event=SioEvents.chat_predict.value,
                error='This sub-orchestrator interrupt was already resolved',
                stream_id=str(parsed.conversation_uuid), message_id=parsed.message_id,
            )
        if child_decisions:
            try:
                validate_child_decisions(pending_for_child, child_decisions)
            except ValueError as exc:
                raise SioValidationError(
                    sio=self.context.sio, sid=sid,
                    event=SioEvents.chat_predict.value,
                    error=str(exc),
                    stream_id=str(parsed.conversation_uuid),
                    message_id=parsed.message_id,
                ) from exc
        elif len(pending_for_child) > 1:
            raise SioValidationError(
                sio=self.context.sio, sid=sid,
                event=SioEvents.chat_predict.value,
                error='All pending decisions for this sub-orchestrator must be submitted together',
                stream_id=str(parsed.conversation_uuid),
                message_id=parsed.message_id,
            )
        if child_decisions:
            first_decision = child_decisions[0]
            action = first_decision.get('action', action)
            value = first_decision.get('value', value)

        if is_mcp_auth and action not in {'authorize', 'skip'}:
            raise SioValidationError(
                sio=self.context.sio, sid=sid,
                event=SioEvents.chat_predict.value,
                error='Toolkit authorization action must be authorize or skip',
                stream_id=str(parsed.conversation_uuid),
                message_id=parsed.message_id,
            )

        resume_interrupt_ids = [
            (
                authorization_identity(item)
                if is_mcp_auth else interrupt_identity(item)
            )
            for item in pending_for_child
        ]
        if not self.parallel_dispatch_claim_child_resume(
            thread_id, resume_interrupt_ids,
        ):
            raise SioValidationError(
                sio=self.context.sio, sid=sid, event=SioEvents.chat_predict.value,
                error='This sub-orchestrator interrupt is already resuming',
                stream_id=str(parsed.conversation_uuid), message_id=parsed.message_id,
            )

        if is_mcp_auth:
            child_payload['mcp_auth_resume'] = True
            child_payload['mcp_auth_action'] = action or 'skip'
            if child_decisions:
                child_payload['mcp_auth_decisions'] = child_decisions
        else:
            child_payload['hitl_resume'] = True
            child_payload['hitl_action'] = action or 'approve'
            child_payload['hitl_value'] = value or ''
            if child_decisions:
                child_payload['hitl_decisions'] = child_decisions
        child_payload['should_continue'] = False
        execution_generation = persisted_meta.get(EXECUTION_GENERATION_KEY)
        if execution_generation:
            child_payload[EXECUTION_GENERATION_KEY] = execution_generation
        child_payload.setdefault('thread_id', thread_id)
        child_payload.update({
            'mcp_tokens': getattr(parsed, 'mcp_tokens', None) or child_payload.get('mcp_tokens') or {},
            'ignored_mcp_servers': getattr(parsed, 'ignored_mcp_servers', None)
            or child_payload.get('ignored_mcp_servers') or [],
        })

        # The person's decision is use of the run: the child's context and its root slide (#7229), within their cap and
        # only while live, so a long pause resumes; a run that ended stays ended
        child_context = child_meta.get('context_ref') or (child_payload.get('envelope') or {}).get('context_ref')
        if child_context:
            from ..utils.admission import slide_for_resume  # pylint: disable=C0415
            try:
                slide_for_resume(self, child_meta.get('project_id') or parsed.project_id, child_context)
            except Exception as exc:  # pylint: disable=W0703
                log.warning("[PARALLEL] child resume could not extend its run (%s)", type(exc).__name__)
        try:
            from ..utils.stored_login_grant import inheriting  # pylint: disable=C0415
            with inheriting():   # #7916: the resumed child gets a fresh grant for the run's logins
                task_id = self.task_node.start_task(
                    "indexer_agent",
                    args=[stream_id, message_id],
                    kwargs=child_payload,
                    pool="agents",
                    meta=child_meta,
                )
        except Exception:
            self.parallel_dispatch_release_child_resume(
                thread_id, resume_interrupt_ids,
            )
            raise
        if task_id is None:
            self.parallel_dispatch_release_child_resume(
                thread_id, resume_interrupt_ids,
            )
            log.warning("[PARALLEL] child resume saturated for thread_id=%s", thread_id)
            raise PoolSaturationError(pool="agents", retry_after=5)

        # The new task supersedes the stopped pre-HITL task for stop fan-out. Retire only this
        # child's cards; sibling interrupts remain persisted and actionable.
        self._parallel_set_child_task_ids(
            child_meta.get('parent_thread_id'), child_meta.get('reconcile_epoch'),
            {thread_id: task_id},
        )
        resolved_ids = [
            item.get('interrupt_id') for item in (child_decisions or [])
        ]
        with db.get_session(parsed.project_id) as session:
            response_msg = session.query(ConversationMessageGroup).where(
                ConversationMessageGroup.uuid == parsed.message_id
            ).with_for_update(of=ConversationMessageGroup).first()
            if response_msg:
                response_msg.task_id = task_id
                response_msg.is_streaming = True
                if is_mcp_auth:
                    response_msg.meta = retire_authorization_requests(
                        response_msg.meta, resume_interrupt_ids,
                    )
                else:
                    response_msg.meta = retire_child_interrupts(
                        response_msg.meta, thread_id, resolved_ids,
                    )
                flag_modified(response_msg, 'meta')
                session.add(response_msg)
                session.commit()
        log.info("[PARALLEL] resumed child thread_id=%s task_id=%s", thread_id, task_id)
        return {"task_id": task_id}

    @web.rpc(f'chat_predict_summary_content', "predict_summary_content")
    def predict_summary_content(
            self,
            project_id: int,
            message_groups: list[ConversationMessageGroup],
            llm_settings: dict | None = None,
            summary_instructions: str | None = None,
            conversation_uuid: str | None = None,
            user_id: int | None = None,
            prompt: str | None = None,
            is_system_user: bool = False,
    ) -> dict:
        """
        Predict summary content based on message groups using LLM

        Args:
            project_id: The project ID
            message_groups: List of ConversationMessageGroup ORM objects
            llm_settings: LLM configuration settings
            summary_instructions: Custom instructions for summary generation
            conversation_uuid: The conversation UUID for socket room
            user_id: The user ID
            prompt: Ready summary prompt; when set, message_groups is not used
            is_system_user: Run with the project system token (callers without a user session)
        Returns:
            Dict containing the prediction result
        """
        try:
            # Generate the payload for LLM prediction
            payload = generate_summary_payload(
                project_id=project_id,
                message_groups=message_groups,
                llm_settings=llm_settings,
                summary_instructions=summary_instructions,
                prompt=prompt,
            )

            if not message_groups and not prompt:
                raise Exception(f"No message groups found for summary generation")

            # Make the LLM prediction call
            log.debug("chat generate_summary_payload payload=%s", payload)

            try:
                client = self.get_redis_client()

                conversation_locked_key: str = get_conversation_locked_key(project_id, conversation_uuid)

                client.set(conversation_locked_key, 'true')
                client.expire(conversation_locked_key, timedelta(seconds=SUMMARIZATION_LOCKING_TTL))

                try:
                    result = getattr(self.context.rpc_manager.call, CHAT_PREDICT_MAPPER[ParticipantTypes.llm])(
                        None, payload, SioEvents.chat_predict.value,
                        start_event_content={},
                        chat_project_id=project_id,
                        await_task_timeout=SUMMARIZATION_LOCKING_TTL,
                        user_id=user_id,
                        is_system_user=is_system_user,
                        skip_expansion=True,
                    )
                except Exception:
                    log.exception("Error during RPC call to LLM model in predict_summary_content")
                    raise
                finally:
                    client.set(conversation_locked_key, 'false')

            except redis.exceptions.ConnectionError as e:
                log.error(f"Redis connection error: {e}")
                return

            log.debug(f"Summary prediction completed for project {project_id}")
            return result

        except Exception as e:
            log.error(f"Error in predict_summary_content: {str(e)}")
            raise Exception(f"Failed to generate summary: {str(e)}")


    @web.rpc(f'chat_get_conversation_count', "get_conversation_count")
    def chat_get_conversation_count(self, project_id: int, **kwargs) -> int:
        with db.with_project_schema_session(project_id) as session:
            return session.query(Conversation).count()

    @web.rpc(f'chat_delete_entity_in_all_conversations', 'delete_entity_in_all_conversations')
    def chat_delete_entity_in_all_conversations(self, project_id: int, entity_name: str, entity_meta: dict):
        entity_name = ParticipantTypes(entity_name)
        entity_meta = entity_meta_mapping[entity_name](**entity_meta)
        delete_entity_from_all_conversations(
            project_id, entity_name, entity_meta)

    @web.rpc("chat_get_stats", "chat_get_stats")
    def get_stats(self, project_id: int, author_id: int):
        result = {}
        with db.with_project_schema_session(project_id) as session:
            query = session.query(Conversation).filter(
                Conversation.author_id == author_id
            )
            result['total_conversations'] = query.count()
            query = query.filter(
                Conversation.is_private == False
            )
            result['public_conversations'] = query.count()
        return result

    @web.rpc("chat_get_message_group_model")
    def get_conversation_message_group_model(self):
        return ConversationMessageGroup

    @web.rpc("chat_stop_task", "chat_stop_task")
    def chat_stop_task(
            self,
            project_id: int,
            message_group_uuid: str,
            user_id: int,
            only_unfinished: bool = False,
    ) -> dict:
        """
        Stop a running chat task for a message group.

        This is the single source of truth for stopping chat tasks.
        Called by:
        - elitea_core DELETE /api/v2/task endpoint (EliteaUI)
        - support_assistant support_stop Socket.IO event (Support Widget)

        Performs all 5 steps:
        1. Stop task via Arbiter (stop_task RPC)
        2. Mark chat run as stopped in Redis (prevents late event processing)
        3. Set is_streaming = False in database
        4. Retire all HITL interrupts
        5. Emit chat_message_sync or chat_message_delete event

        Args:
            project_id: The project ID where the conversation exists
            message_group_uuid: The UUID of the message group to stop
            user_id: The user ID requesting the stop (for ownership verification)
            only_unfinished: Refuse a run that has already ended instead of changing its saved answer

        Returns:
            dict with 'success' or 'error' key
        """
        with db.get_session(project_id) as session:
            msg_group = session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.uuid == message_group_uuid
            ).with_for_update(of=ConversationMessageGroup).first()

            if not msg_group:
                return {"error": "Message group not found", "code": "NOT_FOUND"}

            # Verify ownership: user must be conversation author or message author
            if user_id != msg_group.conversation.author_id:
                author = msg_group.author_participant
                if author.entity_name != ParticipantTypes.user or \
                        user_id != author.entity_meta.get('id'):
                    return {
                        "error": "Message can be stopped only by message or conversation author",
                        "code": "FORBIDDEN"
                    }

            task_id = msg_group.task_id
            if not task_id:
                return {"error": "No active task for this message", "code": "NO_TASK"}
            # The row keeps its task id after the run. A run paused for a person has ended its task but can be stopped.
            if only_unfinished and not (
                msg_group.is_streaming
                or pending_interrupts(msg_group.meta)
                or pending_authorization_requests(msg_group.meta)
            ):
                return {"error": "The run has already ended", "code": "NO_TASK"}
            schedule_run_id = (msg_group.conversation.meta or {}).get('schedule_run_id')
            stopped_conversation_id = msg_group.conversation.id
            stopped_author_id = msg_group.conversation.author_id
            stopped_without_answer = not msg_group.message_items

            # Step 1: Stop task via Arbiter
            self.stop_task(task_id)

            # Step 2: Mark chat run as stopped in Redis
            self.mark_chat_run_stopped(message_group_uuid)

            # Step 3: Set is_streaming = False in database
            msg_group.is_streaming = False

            # Step 4: Retire all HITL interrupts
            if msg_group.meta:
                msg_group.meta = retire_all_interrupts(msg_group.meta)
                msg_group.meta = retire_all_authorization_requests(msg_group.meta)
                flag_modified(msg_group, 'meta')
            msg_group_deleted = False
            room = get_chat_room(msg_group.conversation.uuid)
            # Read now: the delete branch below removes the row (EL-7385)
            run_notice = build_notice(session, project_id, msg_group, RunStatus.stopped)

            # Handle empty message case: salvage thinking text or delete
            if not msg_group.message_items:
                # Salvage the latest non-empty thinking text as the reply
                latest_text = (
                    session.query(MessageTraceStep.text)
                    .filter(
                        MessageTraceStep.message_group_id == msg_group.id,
                        MessageTraceStep.kind == 'thinking_step',
                        MessageTraceStep.text.isnot(None),
                        func.trim(MessageTraceStep.text) != '',
                    )
                    .order_by(MessageTraceStep.finished_at.desc(), MessageTraceStep.id.desc())
                    .limit(1)
                    .scalar()
                )

                if latest_text:
                    msg: TextMessageItem = TextMessageItem(
                        content=str(latest_text),
                        message_group=msg_group,
                        order_index=0,
                    )
                    session.add(msg)
                    stopped_without_answer = False
                else:
                    # No content at all - delete both message groups
                    reply_to_record = session.query(ConversationMessageGroup).filter(
                        ConversationMessageGroup.id == msg_group.reply_to_id
                    ).first()
                    session.delete(reply_to_record)
                    session.delete(msg_group)
                    msg_group_deleted = True

                    # Step 5a: Emit delete events
                    self.context.sio.emit(
                        event=SioEvents.chat_message_delete,
                        data={
                            'message_group_id': msg_group.id,
                            'message_group_uid': str(msg_group.uuid),
                        },
                        room=room,
                    )
                    self.context.sio.emit(
                        event=SioEvents.chat_message_delete,
                        data={
                            'message_group_id': reply_to_record.id,
                            'message_group_uid': str(reply_to_record.uuid),
                        },
                        room=room,
                    )

            if stopped_without_answer and msg_group_deleted:
                conversation = msg_group.conversation
                conversation.meta = dict(conversation.meta or {})
                conversation.meta['run_history_status'] = RunStatus.failed
                flag_modified(conversation, 'meta')

            if stopped_without_answer and not msg_group_deleted:
                msg_group.meta = dict(msg_group.meta or {})
                msg_group.meta['is_error'] = True
                msg_group.meta['error'] = 'the run was stopped without a final answer'
                flag_modified(msg_group, 'meta')

            session.commit()

            # Step 5b: Emit sync event for non-deleted message
            if not msg_group_deleted:
                session.refresh(msg_group)
                msg_group_detail = MessageGroupDetail.model_validate(msg_group)

                self.context.sio.emit(
                    event=SioEvents.chat_message_sync,
                    data=serialize(msg_group_detail),
                    room=room,
                )

        if stopped_without_answer and schedule_run_id:
            finish_schedule_run(
                project_id,
                schedule_run_id,
                'failed',
                'the run was stopped without a final answer',
                stopped_conversation_id,
                author_id=stopped_author_id,
            )
        send_notice(self.context.sio, run_notice)
        return {"success": True}
