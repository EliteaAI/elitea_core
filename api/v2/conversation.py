from flask import request, current_app
from tools import api_tools, auth, db, config as c, rpc_tools, register_openapi
from pylon.core.tools import log


from ...models.conversation import Conversation
from ...models.pd.conversation import ConversationUpdate
from ...utils.conversation_access import (
    check_conversation_access, is_privileged_update, is_own_folder, moves_folder, check_owner, changes_privacy,
)
from ...utils.chat_access_notifications import notify_team_access_change, snapshot_conversation
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.chat_usage import strip_server_owned_meta
from ...utils.context_window import keep_server_owned_strategy
from ...utils.support_utils import get_support_config


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Get Conversation",
        description="Retrieve full details of a specific conversation including participants and message history",
        mcp_description="""
        USE to retrieve the full conversation record including its participants and recent messages in a single call.

        DO NOT USE when you only need the message list without conversation metadata → use get_elitea_core_messages.
        DO NOT USE to list all conversations → use get_elitea_core_conversations.

        Key distinction: this returns both the conversation record AND messages. get_elitea_core_messages returns only the
        message list with richer filtering.

        Examples:
        1. Get conversation 42 with last 20 messages: GET .../conversation/prompt_lib/1/42?messages_limit=20&sort_order=desc
        2. Get conversation with messages in chronological order: ?sort_order=acs (default).
        """,
        parameters=[
            {"name": "messages_limit", "in": "query", "required": False,
             "schema": {"type": "integer", "default": 100},
             "description": "Maximum number of messages to include in the response."},
            {"name": "messages_offset", "in": "query", "required": False,
             "schema": {"type": "integer", "default": 0},
             "description": "Offset for message pagination."},
            {"name": "sort_order", "in": "query", "required": False,
             "schema": {"type": "string", "default": "acs"},
             "description": "Message sort order: 'acs' (chronological) or 'desc' (newest first)."},
        ],
        mcp_tool=True,
        tags=["elitea_core/chat"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.conversation.details"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, conversation_id: int = None, **kwargs):
        user_id = auth.current_user().get("id")
        rpc = rpc_tools.RpcMixin().rpc

        messages_limit = request.args.get('messages_limit', 100, type=int)
        messages_offset = request.args.get('messages_offset', 0, type=int)

        sort_order = request.args.get('sort_order', 'acs')

        support_config = get_support_config()
        is_support_project = support_config.get('project_id') == project_id

        result = rpc.timeout(5).chat_get_conversation_details(
            project_id=project_id,
            conversation_id=conversation_id,
            user_id=user_id,
            check_ownership=not is_support_project,
            messages_limit=messages_limit,
            messages_offset=messages_offset,
            sort_order=sort_order,
            return_json=True,
        )

        if not result:
            return {'error': f'No such conversation with id {conversation_id}'}, 400

        # result is a pre-encoded JSON string; return a bare Response so flask_restful
        # passes it through verbatim instead of re-serializing it.
        return current_app.response_class(result, status=200, mimetype='application/json')

    @register_openapi(
        name="Update Conversation",
        description="Update a conversation's name, instructions, privacy, folder assignment, or metadata",
        mcp_description="""
        USE to rename a conversation, add/change its system instructions, move it into a folder, or change its
        privacy setting.

        DO NOT USE to send messages → use post_elitea_core_messages.
        DO NOT USE to change participant-level LLM settings → use patch_elitea_core_entity_settings.

        Folder movement: to move a conversation into folder 5: { 'folder_id': 5 }. To remove from folder:
        { 'folder_id': null }.

        Examples:
        1. Rename: { 'name': 'Sprint 12 Review' }
        2. Set system instructions: { 'instructions': 'Always respond in bullet points.' }
        3. Make public: { 'is_private': false } (not allowed in public project).
        4. Move to folder: { 'folder_id': 3 }
        5. Step limit of a reply in this chat: { 'meta': { 'steps_limit': 50 } } (25 when never set; other metadata is kept).
        """,
        request_body=ConversationUpdate,
        mcp_tool=True,
        tags=["elitea_core/chat"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.conversation.update"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def put(self, project_id: int, conversation_id: int):
        data = dict(request.json) if request.json else {}
        log.debug(f"Update conversation {conversation_id} with data: {data}")
        rpc = rpc_tools.RpcMixin().rpc
        user_id = auth.current_user().get('id')

        with db.get_session(project_id) as session:
            conversation = session.query(Conversation).filter(Conversation.id == conversation_id).first()
            if not conversation:
                return {'error': 'Conversation not found'}, 404
            denied = check_conversation_access(
                project_id, conversation, user_id,
                needs_privilege=is_privileged_update(conversation, data),
            )
            if not denied and moves_folder(conversation, data):
                # A chat has one folder, and folders are personal: only the owner files it (#7757)
                denied = check_owner(conversation, user_id, project_id)
            if denied:
                return denied
            if data.get('folder_id') is not None and not is_own_folder(session, data['folder_id'], user_id):
                return {'error': 'Folder not found'}, 404
            # Whole team switched on or off changes access for the members who are not in the chat (#7757)
            privacy_snapshot = snapshot_conversation(conversation) if changes_privacy(conversation, data) else None
            # Usage, budget and analytics are server-owned; the window mode and the summarization
            # triggers are validated and set via context_strategy PUT only
            strip_server_owned_meta(data.get('meta'), conversation.meta)
            keep_server_owned_strategy(
                (data.get('meta') or {}).get('context_strategy'),
                (conversation.meta or {}).get('context_strategy'),
            )

        kwargs = {
            'project_id': project_id,
            'conversation_id': conversation_id,
            'name': data.get('name'),
            'instructions': data.get('instructions'),
            'is_private': data.get('is_private'),
            'is_hidden': data.get('is_hidden'),
            'meta': data.get('meta'),
            'attachment_participant_id': data.get('attachment_participant_id'),
            'caller_id': user_id,
            # The access check above refused anyone else's privileged change
            'can_manage': True,
        }

        if 'folder_id' in data:
            kwargs['folder_id'] = data['folder_id']
            kwargs['update_folder'] = True

        result = rpc.timeout(5).chat_update_conversation_rpc(**kwargs)

        if not result.get('success'):
            error = result.get('error', 'Failed to update conversation')
            return {"error": error}, 400

        if privacy_snapshot is not None:
            notify_team_access_change(
                project_id, privacy_snapshot, made_public=not data['is_private'], initiator_id=user_id,
            )

        return result.get('conversation'), 200

    @register_openapi(
        mcp_tool=True,
        name="Delete Conversation",
        description="Delete a conversation by ID.",
        tags=["elitea_core/chat"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.conversations.delete"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def delete(self, project_id: int, conversation_id: int):
        rpc = rpc_tools.RpcMixin().rpc

        with db.get_session(project_id) as session:
            conversation = session.query(Conversation).filter(Conversation.id == conversation_id).first()
            if not conversation:
                return {'error': 'Conversation not found'}, 404
            user_id = auth.current_user().get('id')
            # Only the owner deletes; anyone else learns no more than the chat's existence
            denied = check_conversation_access(project_id, conversation, user_id) \
                or check_owner(conversation, user_id, project_id)
            if denied:
                return denied

        result = rpc.timeout(5).chat_delete_conversation_rpc(
            project_id=project_id,
            conversation_id=conversation_id,
        )

        if not result.get('success'):
            return {"error": result.get('error', 'Conversation not found')}, 404

        return {}, 204


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>',
        '<int:project_id>/<int:conversation_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
