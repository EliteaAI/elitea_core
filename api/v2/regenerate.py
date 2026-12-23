from flask import request
from uuid import uuid4
from sqlalchemy.orm import joinedload
from pydantic import ValidationError
from pylon.core.tools import log

from tools import api_tools, auth, db, config as c, serialize, register_openapi, this

from ...models.message_group import ConversationMessageGroup
from ...models.message_trace_step import MessageTraceStep
from ...models.message_items.attachment import AttachmentMessageItem
from ...models.message_items.text import TextMessageItem
from ...models.pd.message import MessageGroupDetail
from ...models.pd.predict import RegenerateMcpModel, SioRegenerateModel, SioPredictModel
from ...rpc.chat_all import CHAT_PREDICT_MAPPER, prepare_conversation_history, generate_payload, PayloadGenerationError, process_attachment_message_items, \
    resolve_attachment_llm_settings, _chat_trigger_kwargs
from ...utils.run_id import PLATFORM_RUN_ID_META_KEY
from ...utils.chat_history import generate_payload_chat_history
from ...utils.chat_feature_flags import get_context_manager_feature_flag
from ...models.enums.all import ChatHistoryRole, AgentTypes
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.exceptions import BudgetDoorClosedError, InputGuardrailBlockedError, PoolSaturationError
from ...utils.input_guardrail import check_chat_input, participant_entity
from ...utils.parallel_hitl import (
    EXECUTION_GENERATION_KEY, begin_execution_generation, retire_all_interrupts,
)
from ...utils.predict_utils import PredictPayloadError
from ...utils.sio_utils import SioEvents, SioValidationError
from ...utils.project_capabilities import pop_project_capabilities
from ...utils.skill_participant_utils import pop_chat_skills, pop_skill_dispatch, record_skill_run
from ...utils.conversation_access import check_mentions, check_post_access, newly_mentioned_user_ids
from ...utils.participant_utils import (
    add_message_mentioned_participants, notify_message_mentions, notify_user_added_to_conversation,
)
from ...utils.sio_utils import get_chat_room


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        mcp_tool=True,
        name="Regenerate Message",
        description="Regenerate assistant response for a message group.",
        tags=["elitea_core/chat"],
        request_body=SioRegenerateModel,
        mcp_request_body=RegenerateMcpModel,
        mcp_description="""
        USE to run the assistant's answer again. message_group_uuid is the uuid of the ANSWER to replace, not of the
        question. The old answer is deleted. Returns at once with the message group, is_streaming true: poll
        get_elitea_core_message with the same uuid until is_streaming is false to read the new answer.""",
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.conversations.regenerate"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        },
    })
    @api_tools.endpoint_metrics
    def post(self, project_id: int, message_group_uuid: str, **kwargs):
        raw = dict(request.json)
        try:
            parsed = SioRegenerateModel.model_validate(raw)
        except ValidationError as e:
            return {'error': 'Invalid request payload', 'details': e.errors()}, 400

        with db.get_session(project_id) as session:
            msg_group = session.query(ConversationMessageGroup).options(
                joinedload(ConversationMessageGroup.reply_to)
            ).filter(
                ConversationMessageGroup.uuid == message_group_uuid
            ).first()

            if not msg_group or not msg_group.author_participant:
                return {'error': f'No such message group with id {message_group_uuid}'}, 400
            reply_msg = session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.id == msg_group.reply_to_id
            ).first()
            if not reply_msg or not reply_msg.author_participant:
                return {'error': f'You can not regenerate message group with uuid {message_group_uuid}'}, 400

            user_id = auth.current_user().get('id')
            conversation = reply_msg.conversation
            if (
                reply_msg.author_participant.entity_name != ChatHistoryRole.user
                or user_id not in (conversation.author_id, reply_msg.author_participant.entity_meta.get('id'))
            ):
                return {'error': f'You can not regenerate message group with uuid {message_group_uuid}'}, 400

            mentioned_user_ids = None
            newly_mentioned_ids = []
            if parsed.mentioned_user_ids is not None:
                if not parsed.updated_items:
                    return {'error': 'Mention updates require an edited text message'}, 400
                denied = check_post_access(project_id, conversation, user_id)
                if denied:
                    return denied[0], 400
                mentioned_user_ids, refusal = check_mentions(
                    project_id, conversation, user_id, parsed.mentioned_user_ids,
                )
                if refusal:
                    return refusal, 400
                newly_mentioned_ids = newly_mentioned_user_ids(
                    (reply_msg.meta or {}).get('mentioned_user_ids'), mentioned_user_ids,
                )

            msg_entity_meta = msg_group.author_participant.entity_meta

            guardrail_notice = None
            if parsed.updated_items:
                # Checkpoint A (#6886): an edited turn is checked before it replaces the stored copy
                checked = []
                for update in parsed.updated_items:
                    item = next(
                        (i for i in reply_msg.message_items if str(i.uuid) == str(update.uuid)),
                        None,
                    )
                    if item and isinstance(item, TextMessageItem):
                        try:
                            content, verdict = check_chat_input(
                                update.content, project_id, auth.current_user().get('id'),
                                entity=participant_entity(msg_group.author_participant),
                            )
                        except InputGuardrailBlockedError as e:
                            session.rollback()
                            return e.body(), 422
                        checked.append((item, content, verdict))
                if mentioned_user_ids is not None and not checked:
                    return {'error': 'Text message item was not found'}, 400
                for item, content, verdict in checked:
                    item.content = content
                    if verdict:
                        reply_msg.meta = {**(reply_msg.meta or {}), 'input_guardrail': verdict}
                        if guardrail_notice is None:
                            guardrail_notice = {'verdict': verdict, 'content': content}
                    # canvas and other item types: reserved for future support
                if checked and guardrail_notice is None and (reply_msg.meta or {}).get('input_guardrail'):
                    # The edit is clean: the old notice no longer describes the stored text
                    reply_msg.meta = {k: v for k, v in reply_msg.meta.items() if k != 'input_guardrail'}
                try:
                    added_participants = []
                    if mentioned_user_ids is not None:
                        added_participants = add_message_mentioned_participants(
                            session, conversation, project_id, user_id, mentioned_user_ids, commit=False,
                        )
                        reply_msg.meta = {**(reply_msg.meta or {}), 'mentioned_user_ids': mentioned_user_ids}
                    session.commit()
                except Exception:
                    session.rollback()
                    log.exception("Failed to save edited message and mentioned participants")
                    return {'error': 'Failed to save edited message and mentioned participants'}, 500
                session.refresh(reply_msg)
                if mentioned_user_ids is not None:
                    for participant in added_participants:
                        try:
                            notify_user_added_to_conversation(project_id, participant, conversation, user_id)
                        except Exception:
                            log.exception("Failed to notify added participant")
                    notify_message_mentions(project_id, conversation, user_id, reply_msg.uuid, newly_mentioned_ids)
                    self.module.context.sio.emit(
                        event=SioEvents.chat_message_sync,
                        data=serialize(MessageGroupDetail.model_validate(reply_msg)),
                        room=get_chat_room(conversation.uuid),
                    )

            raw_predict_payload = {
                **parsed.model_dump(exclude={'mentioned_user_ids'}), **parsed.payload, 'project_id': project_id,
            }
            # An MCP or API client names only the message
            raw_predict_payload['conversation_uuid'] = (
                raw_predict_payload.get('conversation_uuid') or str(conversation.uuid))
            raw_predict_payload['question_id'] = raw_predict_payload.get('question_id') or str(reply_msg.uuid)
            if not raw_predict_payload.get('user_input') and not raw_predict_payload.get('tool_call_input'):
                raw_predict_payload['user_input'] = next(
                    (item.content for item in reply_msg.message_items if isinstance(item, TextMessageItem)), None)
            try:
                predict_payload = SioPredictModel.model_validate(raw_predict_payload)
            except ValidationError as e:
                return {'error': 'Invalid prediction payload', 'details': e.errors(include_context=False)}, 400

            if predict_payload.attachments_info:
                existing_filepaths = {
                    item.filepath
                    for item in reply_msg.message_items
                    if isinstance(item, AttachmentMessageItem)
                }
                new_attachments = [
                    a for a in predict_payload.attachments_info
                    if a.filepath not in existing_filepaths
                ]
                if new_attachments:
                    try:
                        reply_msg = process_attachment_message_items(
                            session,
                            predict_payload.project_id,
                            reply_msg,
                            new_attachments,
                            llm_settings=resolve_attachment_llm_settings(
                                session, predict_payload, reply_msg.conversation_id, msg_group.author_participant,
                            ),
                        )
                        session.commit()
                        session.refresh(reply_msg)
                    except Exception as e:
                        return {'error': f'Failed to process attachments: {str(e)}'}, 400

            try:
                regenerate_payload: dict = generate_payload(
                    session, msg_group=reply_msg, predict_payload=predict_payload,
                    run_user_id=auth.current_user().get('id'),
                )
            except PayloadGenerationError as e:
                return {'error': str(e)}, 400

            regenerate_payload['is_regenerate'] = True

            chat_history_groups, summaries, preserve_instructions = prepare_conversation_history(
                session, self.module.context.sio,
                reply_msg.conversation, reply_msg,
            )

            regenerates_pipeline = (
                (regenerate_payload.get('version_details') or {}).get('agent_type') == AgentTypes.pipeline.value
            )
            regenerate_payload['chat_history'], history_group_ids = generate_payload_chat_history(
                session, regenerate_payload, chat_history_groups, summaries,
                is_pipeline=regenerates_pipeline, config=this.descriptor.config,
            )
            if not preserve_instructions:
                regenerate_payload['instructions'] = None

            regenerate_payload['message_id'] = str(msg_group.uuid)
            regenerate_payload['project_id'] = msg_entity_meta.get('project_id') or project_id

            # Fence late partial/pause callbacks from the superseded execution
            # before mutating the reused response row. OF avoids PostgreSQL
            # attempting to lock eagerly joined nullable relationships.
            msg_group = session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.uuid == message_group_uuid
            ).with_for_update(of=ConversationMessageGroup).populate_existing().first()

            # Regenerate is a legitimate fresh run on the same response UUID. A stopped-run flag
            # must block stale Continue actions, but must not poison this new execution for six
            # hours. Clear it only after ownership validation (never from Continue itself).
            self.module.clear_chat_run_stopped(str(msg_group.uuid))

            # remove outdated message items
            for message_item in msg_group.message_items:
                session.delete(message_item)

            execution_generation = str(uuid4())
            fresh_meta = begin_execution_generation(
                retire_all_interrupts(msg_group.meta), execution_generation,
            )
            # The meta writer preserves the stored list whenever a run reports none, so a
            # regeneration that applies no skill would inherit the discarded answer's.
            # Not in begin_execution_generation: that also runs on HITL resume, which keeps them.
            fresh_meta.pop('invoked_skills', None)
            # The refusal belonged to the discarded answer; the question keeps its own verdict
            # on reply_msg. The meta writer keeps keys a run does not report, so a stale block
            # card would survive a successful retry on reload (#6886).
            fresh_meta.pop('input_guardrail', None)
            # A retry is a new run and must not keep the discarded run's id (#7961)
            fresh_meta.pop(PLATFORM_RUN_ID_META_KEY, None)
            # The stream writer maps a summarization boundary through this, as on predict/continue
            if get_context_manager_feature_flag(regenerate_payload['project_id']):
                fresh_meta['chat_history_group_ids'] = history_group_ids
            else:
                fresh_meta.pop('chat_history_group_ids', None)
            msg_group.meta = fresh_meta
            # Clear the group's trace steps (rows are the accumulator; regenerate starts fresh).
            session.query(MessageTraceStep).filter(
                MessageTraceStep.message_group_id == msg_group.id
            ).delete(synchronize_session=False)
            msg_group.is_streaming = True
            session.commit()
            session.refresh(msg_group)

            if guardrail_notice and parsed.sid:
                # The editor's bubble still shows what they typed; replace it with the stored
                # (redacted) text and show the notice, as a new turn does (#6886). Never the value.
                verdict = guardrail_notice['verdict']
                self.module.context.sio.emit(
                    event=SioEvents.chat_predict.value,
                    data={
                        'type': 'input_guardrail_notice',
                        'stream_id': str(parsed.conversation_uuid or reply_msg.conversation.uuid),
                        'message_id': str(reply_msg.uuid),
                        'question_id': str(reply_msg.uuid),
                        'content': guardrail_notice['content'] if verdict.get('action') == 'redact' else None,
                        'response_metadata': {'input_guardrail': verdict},
                    },
                    to=parsed.sid,
                )

            rpc_func = CHAT_PREDICT_MAPPER.get(msg_group.author_participant.entity_name)
            if rpc_func:
                regenerate_payload[EXECUTION_GENERATION_KEY] = execution_generation
                skill_rpc_kwargs, start_event_content = pop_skill_dispatch(regenerate_payload, {
                    'participant_id': msg_group.author_participant_id,
                    'question_id': parsed.question_id or str(reply_msg.uuid),
                })
                record_skill_run(session, msg_group, start_event_content)
                try:
                    result = getattr(self.module.context.rpc_manager.call, rpc_func)(
                        parsed.sid, regenerate_payload, SioEvents.chat_predict.value,
                        routing_projection=regenerate_payload.pop('_routing_projection', None),
                        **pop_chat_skills(regenerate_payload),
                        **pop_project_capabilities(regenerate_payload),
                        start_event_content=start_event_content,
                        chat_project_id=project_id,
                        user_id=user_id,
                        **_chat_trigger_kwargs(rpc_func),
                        **skill_rpc_kwargs,
                    )
                except InputGuardrailBlockedError as e:
                    msg_group.is_streaming = False
                    session.commit()
                    return e.body(), 422
                except SioValidationError as e:
                    # A refusal at dispatch (budget, input guardrail) was already streamed to
                    # the sid and stored on the group; the response must not turn it into a 500
                    session.refresh(msg_group)
                    if msg_group.is_streaming:
                        msg_group.is_streaming = False
                        session.commit()
                        session.refresh(msg_group)
                    if parsed.sid:
                        return serialize(MessageGroupDetail.model_validate(msg_group)), 200
                    return {'error': str(e.error)}, 400
                except Exception as e:
                    # No run started: a client polling is_streaming must not wait forever
                    msg_group.is_streaming = False
                    session.commit()
                    if isinstance(e, BudgetDoorClosedError):
                        return e.body(), 429
                    if isinstance(e, PoolSaturationError):
                        return {
                            'error': 'temporarily_unavailable',
                            'message': 'The service is busy processing other requests. Please try again in a few seconds.',
                            'retry_after': e.retry_after,
                        }, 503
                    if isinstance(e, PredictPayloadError):
                        return {'error': str(e)}, 400
                    raise
                if isinstance(result, dict) and result.get('error'):
                    # Without a sid a governance or maintenance refusal is returned, not raised
                    msg_group.is_streaming = False
                    session.commit()
                    return result, 503 if result['error'] == 'maintenance_in_progress' else 403
                # load new regenerated message items
                session.refresh(msg_group)
                return serialize(MessageGroupDetail.model_validate(msg_group)), 200
            return None


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<string:message_group_uuid>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
