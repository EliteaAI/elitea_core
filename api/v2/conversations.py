from flask import request
from tools import api_tools, auth, db, config as c, MinioClient, rpc_tools, register_openapi
from tools import serialize

from typing import get_args

from pydantic import ValidationError

from ...models.pd.conversation import ConversationCreate, ConversationDetails
from ...models.pd.schedule_list import (
    MAX_FILTER_VALUES, ConversationListFilters, ExecutionType, RunStatus, RunTrigger,
)
from ...utils.conversation_utils import create_conversation, get_conversation_details
from ...utils.skill_participant_utils import SkillParticipantError, validate_skill_participants
from ...utils.constants import PROMPT_LIB_MODE

# Admins and editors only; viewers hold the Analytics permission but not this one (#7784)
COMPLEXITY_VIEW_PERMISSION = 'models.monitoring.complexity.view'


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="List Conversations",
        description="List conversations in a project with filtering by source, participant, entity name, and free-text search — paginated",
        mcp_description="""
        USE to browse or search conversations in a project, and to find a conversation_id or conversation_uuid
        before calling other endpoints.

        DO NOT USE for folder-organized conversation browsing → use get_elitea_core_folder instead.
        DO NOT USE to get a single conversation with its messages → use get_elitea_core_conversation.

        Examples:
        1. List user's recent conversations: GET .../conversations/prompt_lib/42?limit=20
        2. Search by name: GET ...?query=sprint+review
        3. Filter by participant (agent): GET ...?participant_id=15
        4. Support conversations: GET ...?source=support

        Each row has has_running_task: true while an answer in it is still being generated.
        """,
        mcp_tool=True,
        tags=["elitea_core/chat"],
        parameters=[
            {"name": "source", "in": "query", "required": False, "schema": {"type": "string", "default": "elitea"},
             "description": "Filter by conversation source (e.g. 'elitea', 'support')."},
            {"name": "query", "in": "query", "required": False, "schema": {"type": "string"},
             "description": "Free-text search filter on conversation name."},
            {"name": "limit", "in": "query", "required": False, "schema": {"type": "integer", "default": 10},
             "description": "Maximum number of results to return."},
            {"name": "offset", "in": "query", "required": False, "schema": {"type": "integer", "default": 0},
             "description": "Pagination offset."},
            {"name": "sort_by", "in": "query", "required": False, "schema": {"type": "string", "default": "created_at"},
             "description": "Field to sort by."},
            {"name": "sort_order", "in": "query", "required": False, "schema": {"type": "string", "default": "desc"},
             "description": "Sort order (asc or desc)."},
            {"name": "participant_id", "in": "query", "required": False, "schema": {"type": "integer"},
             "description": "Filter by participant entity meta ID (agent/toolkit ID)."},
            {"name": "entity_name", "in": "query", "required": False, "schema": {"type": "string"},
             "description": "Filter by participant entity name (e.g. 'application', 'llm')."},
            {"name": "entity_meta_project_id", "in": "query", "required": False, "schema": {"type": "integer"},
             "description": "Owner project of a 'skill' participant; separates own skills from Catalog skills."},
            {"name": "schedule_id", "in": "query", "required": False, "schema": {"type": "integer"},
             "description": "Only conversations started by this schedule (meta.schedule_id); a comma list matches any of "
                            "them. Not an integer: 400."},
            {"name": "status", "in": "query", "required": False,
             "schema": {"type": "string", "enum": list(get_args(RunStatus))},
             "description": "Only conversations of a schedule run with this status. Unknown value: 400."},
            {"name": "trigger", "in": "query", "required": False,
             "schema": {"type": "string", "enum": list(get_args(RunTrigger))},
             "description": "Only conversations of a schedule run with this trigger: cron (scheduled), manual, webhook or test. "
                            "webhook also lists the runs shown as Webhook that have another trigger or no run record "
                            "(a sample run, an old pipeline webhook run). Used together with execution_type, a run "
                            "matching either one is listed. Unknown value: 400."},
            {"name": "version_id", "in": "query", "required": False, "schema": {"type": "integer", "minimum": 1},
             "description": "Only conversations of a schedule run of this version. Not an id: 400."},
            {"name": "execution_type", "in": "query", "required": False,
             "schema": {"type": "string", "enum": list(get_args(ExecutionType))},
             "description": "Only conversations of this execution type: chat, api or mcp (runs without a schedule "
                            "run record). Used together with trigger, a run matching either one is listed. "
                            "Unknown value: 400."},
        ],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.conversations.list"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        },
    })
    @api_tools.endpoint_metrics
    def get(self, project_id: int, **kwargs):
        user_id = auth.current_user().get("id")
        rpc = rpc_tools.RpcMixin().rpc

        user_is_admin: bool = rpc.timeout(3).admin_check_user_is_admin(project_id, user_id)

        entity_meta_id = request.args.get('entity_meta_id', type=int) or request.args.get('participant_id', type=int)

        schedule_id = request.args.get('schedule_id')
        if schedule_id is not None:
            # A comma list (OR within the filter) like the other run filters; each item must be a whole number
            items = schedule_id.split(',')
            if len(items) > MAX_FILTER_VALUES or not all(item.isascii() and item.isdecimal() for item in items):
                return {'error': 'schedule_id must be an integer or a comma list of integers',
                        'field': 'schedule_id'}, 400
            schedule_id = int(items[0]) if len(items) == 1 else [int(item) for item in items]

        try:  # an unknown value is a 400, never ignored: an ignored filter would show every run as the match
            run_filters = ConversationListFilters.model_validate({
                name: request.args[name] for name in ConversationListFilters.model_fields if name in request.args})
        except ValidationError as e:
            first = e.errors()[0]
            return {'code': 'invalid_input', 'error': f"{first['loc'][0]} is not a valid value", 'field': first['loc'][0]}, 400

        if run_filters.complexity and COMPLEXITY_VIEW_PERMISSION not in auth.resolve_permissions(
                mode=c.DEFAULT_MODE, project_id=project_id):
            # Which runs are High or Extreme is complexity data (#7784): denied like the usage analytics, never
            # ignored, because an ignored filter would answer every run as a match
            return {'error': 'Permission denied.'}, 403

        entity_project_id = request.args.get('entity_meta_project_id', type=int)
        if run_filters.complexity and (entity_meta_id is None or entity_project_id is None):
            # The labels are read per entity: without one the list could only answer "no run matches"
            return {'code': 'invalid_input', 'field': 'complexity',
                    'error': 'complexity needs entity_meta_id and entity_meta_project_id'}, 400

        result = rpc.timeout(10).chat_list_conversations_rpc(
            project_id=project_id,
            user_id=user_id,
            source=request.args.get('source', default='elitea'),
            query=request.args.get('query'),
            limit=request.args.get('limit', default=10, type=int),
            offset=request.args.get('offset', default=0, type=int),
            sort_by=request.args.get('sort_by', default='created_at'),
            sort_order=request.args.get('sort_order', default='desc'),
            include_hidden=False,
            is_admin=user_is_admin,
            participant_id=entity_meta_id,
            entity_name=request.args.get('entity_name'),
            entity_project_id=entity_project_id,
            schedule_id=schedule_id,
            run_status=run_filters.status,
            run_trigger=run_filters.trigger,
            run_version_id=run_filters.version_id,
            execution_type=run_filters.execution_type,
            run_outcome=run_filters.run_outcome,
            tool_name=run_filters.tool_name,
            complexity=run_filters.complexity,
        )

        if isinstance(result, dict) and result.get('unknown_tool_names'):
            # AC-47a: a value that is not a tool of this MCP, never an empty page that reads as "no runs"
            return {'code': 'invalid_input', 'error': 'tool_name is not a valid value', 'field': 'tool_name'}, 400

        if isinstance(result, dict) and result.get('complexity_unavailable'):
            # Not an empty page: "no run matches" and "the labels cannot be read" must look different
            return {'code': 'complexity_unavailable', 'error': 'Complexity labels are not available right now'}, 503

        return result, 200

    @register_openapi(
        name="Create Conversation",
        description="Create a new chat conversation with optional initial participants, instructions, and metadata",
        mcp_description="""
        USE to start a new chat session — either a blank conversation or one pre-configured with specific agents,
        toolkits, or LLMs.

        DO NOT USE if a conversation already exists and you want to add a participant → use post_elitea_core_participants.
        DO NOT USE to send a message → use post_elitea_core_messages after creating the conversation.

        Participant types you can add:
        - Agent/pipeline: { 'entity_name': 'application', 'entity_meta': { 'id': 7, 'project_id': 42 } }
        - LLM: { 'entity_name': 'llm', 'entity_meta': { 'model_name': 'gpt-4o' } }
        - Toolkit: { 'entity_name': 'toolkit', 'entity_meta': { 'id': 5, 'project_id': 42 } }

        Examples:
        1. Blank conversation: { 'name': 'My Chat', 'is_private': true }
        2. With agent pre-added: { 'name': 'Agent Chat', 'is_private': true, 'participants': [{ 'entity_name': 'application', 'entity_meta': { 'id': 7, 'project_id': 42 } }] }
        """,
        request_body=ConversationCreate,
        mcp_tool=True,
        tags=["elitea_core/chat"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.conversations.create"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        },
    })
    @api_tools.endpoint_metrics
    def post(self, project_id: int, **kwargs):
        raw = dict(request.json)
        user_id = auth.current_user().get("id")
        raw['author_id'] = user_id

        try:
            parsed = ConversationCreate.model_validate(raw)
        except ValidationError as e:
            return e.errors(), 400

        from ...utils.utils import get_public_project_id  # pylint: disable=C0415
        public_project_id = get_public_project_id()
        if not parsed.is_private and public_project_id == project_id:
            return {"error": "Public conversation can not exist in public project"}, 400

        try:
            validate_skill_participants(parsed.participants, project_id)
        except SkillParticipantError as e:
            return {'error': str(e)}, 400

        # A new chat may be shared with members of its project only (#7757)
        from ...utils.conversation_access import (  # pylint: disable=C0415
            check_run_people, outside_project_error, users_outside_project,
        )
        denied = check_run_people(parsed.meta, parsed.participants, user_id)
        if denied:
            return denied
        outsiders = users_outside_project(project_id, parsed.participants, user_id)
        if outsiders:
            return outside_project_error(outsiders)

        with db.get_session(project_id) as session:
            try:
                new_conversation, context_strategy = create_conversation(session, project_id, user_id, parsed)
            except SkillParticipantError as e:
                session.rollback()
                return {'error': str(e)}, 400

            session.commit()
            # Expire all cached objects to ensure we get fresh data from DB
            session.expire_all()
            conversation: ConversationDetails = get_conversation_details(
                session, new_conversation.id, project_id, user_id
            )
            serialized = serialize(conversation)
            # A chat opened to the whole team at once gives every member access (#7757)
            if not parsed.is_private:
                from ...utils.chat_access_notifications import (  # pylint: disable=C0415
                    notify_team_access_change, snapshot_conversation,
                )
                notify_team_access_change(
                    project_id, snapshot_conversation(new_conversation), made_public=True, initiator_id=user_id,
                )
            # Ensure context_strategy is included in response (may have been set by RPC after session cache)
            if context_strategy and 'meta' in serialized:
                serialized['meta']['context_strategy'] = context_strategy

            # room = get_chat_room(new_conversation.uuid)
            # self.module.context.sio.emit(
            #     event=SioEvents.chat_conversation_create,
            #     data=serialized,
            #     room=room,
            # )
            return serialized, 201

class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
