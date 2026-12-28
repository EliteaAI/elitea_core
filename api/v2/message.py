from flask import request
from sqlalchemy import or_
from sqlalchemy.orm import selectinload

from tools import api_tools, auth, db, config as c, MinioClient, serialize, register_openapi
from pylon.core.tools import log

from ...models.enums.all import ParticipantTypes
from ...models.conversation import Conversation
from ...models.message_group import ConversationMessageGroup
from ...models.participants import Participant
from ...models.pd.message import MessageGroupDetail, MessageGroupMetaPatch, MessageGroupEditPatch
from ...models.message_items.text import TextMessageItem
from ...utils.conversation_utils import _message_group_columns, fetch_guarded_message_groups
from ...utils.context_analytics import update_context_analytics_after_message_delete
from ...utils.sio_utils import get_chat_room
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.sio_utils import SioEvents
from ...models.message_items.attachment import AttachmentMessageItem
from ...rpc.chat_all import process_attachment_message_items
from ...utils.conversation_access import (
    check_mentions, check_post_access, check_read_access, newly_mentioned_user_ids,
)
from ...utils.exceptions import InputGuardrailBlockedError
from ...utils.input_guardrail import check_chat_input, participant_entity
from ...utils.participant_utils import (
    add_message_mentioned_participants, notify_message_mentions, notify_user_added_to_conversation,
)


def update_message_attachments(session, project_id, message_group, attachments_info, user_id, llm_settings):
    desired = {item.filepath for item in attachments_info}
    existing = {
        item.filepath: item
        for item in message_group.message_items
        if isinstance(item, AttachmentMessageItem)
    }
    new_attachments = [item for item in attachments_info if item.filepath not in existing]
    if new_attachments:
        process_attachment_message_items(
            session, project_id, message_group, new_attachments, user_id=user_id, llm_settings=llm_settings,
        )
        session.flush()
        stored = {
            item.filepath for item in message_group.message_items
            if isinstance(item, AttachmentMessageItem)
        }
        if not desired.issubset(stored):
            raise RuntimeError("Failed to process all attachments")
    for filepath, item in existing.items():
        if filepath not in desired:
            session.delete(item)


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        mcp_tool=True,
        name="Get Message",
        description="Retrieve the full details of a single message group by its string UUID — includes all message items (text, canvases, attachments)",
        mcp_description="""
        USE when you have a specific message uuid and need its full content and metadata — e.g., to check if
        streaming is complete or to read message items.

        DO NOT USE to list all messages in a conversation → use get_elitea_core_messages.
        DO NOT USE with a numeric ID — this endpoint requires the string UUID of the message group.

        Key field: is_streaming: true means the AI response is still being generated. Poll this endpoint until
        is_streaming: false for complete content.

        Examples:
        1. Get message by UUID: GET .../message/prompt_lib/42/550e8400-e29b-41d4-a716-446655440000
        2. Check streaming status: if response.is_streaming == true → wait and retry.
        """,
        tags=["elitea_core/chat"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.messages.details"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": True},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }
    })
    @api_tools.endpoint_metrics
    def get(self, project_id: int, message_group_uid: str, **kwargs):
        with db.get_session(project_id) as session:
            try:
                # Select safe (server-side stripped) meta columns so an oversized blob never crosses
                # the wire / hits the gevent hub (same pattern as get_conversation_details).
                rows = session.query(*_message_group_columns()).filter(
                    ConversationMessageGroup.uuid == message_group_uid,
                ).all()
                if not rows:
                    return {"error": "Message group was not found"}, 400
                # The group's chat decides who may read it; a private chat answers 404 to everyone else (#8044)
                conversation = session.query(Conversation).options(
                    selectinload(Conversation.participants)
                ).join(
                    ConversationMessageGroup, ConversationMessageGroup.conversation_id == Conversation.id
                ).filter(ConversationMessageGroup.id == rows[0].id).first()
                denied = check_read_access(project_id, conversation, auth.current_user().get('id'))
                if denied:
                    return denied
                group_dicts = fetch_guarded_message_groups(
                    session, rows, log_label=f'message_group {message_group_uid}')
                result = serialize(MessageGroupDetail.model_validate(group_dicts[0]))
            except Exception as ex:
                log.debug(ex)
                return {
                    "error": f"Can not get details for {message_group_uid=}",
                }, 400
            return result, 200

    @register_openapi(
        mcp_tool=True,
        name="Update Message",
        description=(
            "Edit a user message with no later AI answer, or patch its `created_entities` metadata. "
            "Edited text is limited to 200,000 characters."
        ),
        tags=["elitea_core/chat"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.messages.details"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }
    })
    @api_tools.endpoint_metrics
    def patch(self, project_id: int, message_group_uid: str, **kwargs):
        from pydantic import ValidationError
        raw = request.get_json(silent=True) or {}
        if not raw:
            return {"error": "No data provided"}, 400

        if 'created_entities' in raw:
            try:
                validated = MessageGroupMetaPatch.model_validate(raw)
            except ValidationError as e:
                return e.errors(include_url=False), 400
            with db.get_session(project_id) as session:
                message_group: ConversationMessageGroup = session.query(ConversationMessageGroup).filter(
                    ConversationMessageGroup.uuid == message_group_uid,
                ).first()
                if message_group is None:
                    return {"error": "Message group was not found"}, 400
                current_meta = dict(message_group.meta or {})
                current_meta["created_entities"] = [e.model_dump() for e in validated.created_entities]
                message_group.meta = current_meta
                session.commit()
            return None, 204

        try:
            validated = MessageGroupEditPatch.model_validate(raw)
        except ValidationError as e:
            return e.errors(include_url=False), 400
        with db.get_session(project_id) as session:
            message_group: ConversationMessageGroup = session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.uuid == message_group_uid,
            ).with_for_update(of=ConversationMessageGroup).first()
            if message_group is None:
                return {"error": "Message group was not found"}, 404
            if message_group.is_streaming:
                return {"error": "Streaming message can not be edited"}, 400

            conversation = message_group.conversation
            current_user = auth.current_user()
            user_id = current_user.get('id')
            denied = check_post_access(project_id, conversation, user_id)
            if denied:
                return denied[0], 400
            author = message_group.author_participant
            if not author or author.entity_name != ParticipantTypes.user:
                return {"error": "Only user messages can be edited"}, 400
            if user_id != conversation.author_id and not (
                (author.entity_meta or {}).get('id') == user_id
            ):
                return {"error": "Message can be edited only by the message or conversation author"}, 400

            if (message_group.meta or {}).get('context', {}).get('included') is False:
                return {"error": "Summarized message can not be edited"}, 400
            later_answer = session.query(ConversationMessageGroup.id).outerjoin(
                Participant, Participant.id == ConversationMessageGroup.author_participant_id,
            ).filter(
                ConversationMessageGroup.conversation_id == message_group.conversation_id,
                or_(
                    ConversationMessageGroup.reply_to_id == message_group.id,
                    ConversationMessageGroup.id > message_group.id,
                ),
                or_(Participant.id.is_(None), Participant.entity_name != ParticipantTypes.user),
            ).first()
            if later_answer:
                return {"error": "Message with a later AI answer must be edited by regenerating"}, 400

            mentioned_user_ids, mention_refusal = check_mentions(
                project_id, conversation, user_id, validated.mentioned_user_ids,
            )
            if mention_refusal:
                return mention_refusal, 400

            previous_meta = dict(message_group.meta or {})
            newly_mentioned_ids = newly_mentioned_user_ids(
                previous_meta.get('mentioned_user_ids'),
                mentioned_user_ids,
            )

            updates = []
            if validated.updated_items:
                contents = {
                    str(item.uuid): item.content
                    for item in validated.updated_items
                }
                for item in message_group.message_items:
                    if isinstance(item, TextMessageItem) and str(item.uuid) in contents:
                        updates.append((item, contents[str(item.uuid)]))
            elif validated.content is not None:
                text_item = next(
                    (item for item in message_group.message_items if isinstance(item, TextMessageItem)),
                    None,
                )
                if text_item is not None:
                    updates.append((text_item, validated.content))

            if not updates:
                return {"error": "Text message item was not found"}, 400

            checked = []
            try:
                for item, content in updates:
                    safe_content, verdict = check_chat_input(
                        content, project_id, user_id, entity=participant_entity(message_group.sent_to),
                    )
                    checked.append((item, safe_content, verdict))
            except InputGuardrailBlockedError as ex:
                session.rollback()
                return ex.body(), 422
            verdict = next((verdict for _, _, verdict in checked if verdict), None)
            for item, content, _ in checked:
                item.content = content
            if verdict:
                previous_meta['input_guardrail'] = verdict
            else:
                previous_meta.pop('input_guardrail', None)

            if validated.attachments_info is not None:
                try:
                    update_message_attachments(
                        session, project_id, message_group, validated.attachments_info, user_id,
                        validated.llm_settings.model_dump() if validated.llm_settings else None,
                    )
                except RuntimeError as ex:
                    session.rollback()
                    log.warning("Failed to update message attachments: %s", ex)
                    return {"error": "Failed to update message attachments"}, 400

            previous_meta['mentioned_user_ids'] = mentioned_user_ids
            message_group.meta = previous_meta
            try:
                added_participants = add_message_mentioned_participants(
                    session, conversation, project_id, user_id, mentioned_user_ids, commit=False,
                )
                session.commit()
            except Exception:
                session.rollback()
                log.exception("Failed to save edited message and mentioned participants")
                return {"error": "Failed to save edited message and mentioned participants"}, 500
            session.refresh(message_group)
            for participant in added_participants:
                try:
                    notify_user_added_to_conversation(project_id, participant, conversation, user_id)
                except Exception:
                    log.exception("Failed to notify added participant")
            notify_message_mentions(project_id, conversation, user_id, message_group.uuid, newly_mentioned_ids)
            room = get_chat_room(conversation.uuid)
            result = serialize(MessageGroupDetail.model_validate(message_group))
        self.module.context.sio.emit(
            event=SioEvents.chat_message_sync,
            data=result,
            room=room,
        )
        return result, 200

    @register_openapi(
        mcp_tool=True,
        name="Delete Message",
        description="Delete a single message by UUID.",
        tags=["elitea_core/chat"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.messages.delete"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }
    })
    @api_tools.endpoint_metrics
    def delete(self, project_id: int, message_group_uid: str, **kwargs):
        with db.get_session(project_id) as session:
            message_group: ConversationMessageGroup = session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.uuid == message_group_uid,
            ).first()
            if message_group is None:
                return {"error": "Message group was not found"}, 400

            # message.is_streaming ? stop streaming task

            current_user = auth.current_user()
            # logging.info(f'{current_user=}')

            user_id = current_user.get('id')
            if user_id != message_group.conversation.author_id:
                author = message_group.author_participant
                if author.entity_name != ParticipantTypes.user or \
                        user_id != author.entity_meta.get('id'):
                    return {
                        "error": "Message can be deleted only by "
                                 "message or conversation author"
                    }, 400

            if 'delete_attachment' in request.args:
                for message_item in message_group.message_items:
                    if message_item.item_type == AttachmentMessageItem.__mapper_args__['polymorphic_identity']:
                        mc = MinioClient.from_project_id(project_id)
                        mc.remove_file(message_item.bucket, message_item.name)

            if message_group.meta and message_group.meta.get('context', {}).get('included') is False:
                return {
                    "error": "Summarized message can not be deleted"
                }, 400

            # Check if this is the last message in the conversation
            last_message = session.query(ConversationMessageGroup).filter(
                ConversationMessageGroup.conversation_id == message_group.conversation_id
            ).order_by(ConversationMessageGroup.created_at.desc()).first()

            if last_message and last_message.id != message_group.id:
                return {
                    "error": "Only the last message in the conversation can be deleted"
                }, 400

            conversation_id = message_group.conversation_id
            conversation_uuid = message_group.conversation.uuid
            response_id = message_group.id
            response_uid = str(message_group.uuid)

            user_input = (
                session.query(ConversationMessageGroup)
                .filter(ConversationMessageGroup.id == message_group.reply_to_id)
                .first()
            ) if message_group.reply_to_id else None

            if user_input is not None and user_input.meta and \
                    user_input.meta.get('context', {}).get('included') is False:
                return {
                    "error": "Summarized message can not be deleted"
                }, 400

            user_input_id = user_input.id if user_input is not None else None
            user_input_uid = str(user_input.uuid) if user_input is not None else None

            session.delete(message_group)
            if user_input is not None:
                session.delete(user_input)
            session.commit()

            try:
                update_context_analytics_after_message_delete(project_id, conversation_id, session)
            except Exception as e:
                log.error(f"Failed to update context analytics after message deletion: {e}")

            room = get_chat_room(conversation_uuid)

            self.module.context.sio.emit(
                event=SioEvents.chat_message_delete,
                data={
                    'message_group_id': response_id,
                    'message_group_uid': response_uid,
                },
                room=room,
            )
            if user_input_uid is not None:
                self.module.context.sio.emit(
                    event=SioEvents.chat_message_delete,
                    data={
                        'message_group_id': user_input_id,
                        'message_group_uid': user_input_uid,
                    },
                    room=room,
                )
            return None, 204


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<string:message_group_uid>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
