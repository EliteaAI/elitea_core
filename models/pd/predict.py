import mimetypes
import uuid
from pathlib import Path
from typing import Optional, Dict, Any, List, Literal
from uuid import UUID
from pydantic import BaseModel, Field, field_validator, model_validator, ValidationInfo, ConfigDict
from tools import db, VaultClient

from ...models.participants import Participant
from ...utils.tool_call_format import format_tool_call_as_user_input
from .attachment import AttachmentMessageItemPredict
from .participant_settings import EntitySettingsLlm


class ApplicationPredictMcpRequest(BaseModel):
    """What a model may send."""
    async_mode: Optional[bool] = False
    user_input: Optional[str] = None
    return_chat_history: bool = False


class ApplicationPredictRequest(ApplicationPredictMcpRequest):
    project_id: Optional[int] = None
    callback_url: Optional[str] = None
    callback_headers: Optional[Dict[str, str]] = None

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "project_id": 1,
                "user_input": "Hello world!",
                "callback_url": "https://example.com/callback",
                "callback_headers": {"Authorization": "Bearer <token>"},
                "async_mode": False,
            }
        }
    )


class PredictPayload(BaseModel):
    stream_id: str


class PromptPredictPayload(PredictPayload):
    model_config = ConfigDict(populate_by_name=True)

    project_id: int
    prompt_id: Optional[int] = None
    prompt_version_id: Optional[int] = None
    user_input: Optional[str] = Field(default=None, alias='input')


class ToolkitToolCallPayload(BaseModel):
    """Payload for calling a toolkit tool."""
    tool_name: str = Field(..., description="Name of the tool to call in the toolkit")
    tool_params: Dict[str, Any] = Field(default_factory=dict, description="Parameters to pass to the tool")


class SioPredictModel(BaseModel):
    project_id: int
    participant_id: Optional[int] = None
    user_ids: Optional[list] = []
    mentioned_user_ids: List[int] = Field(default_factory=list)
    conversation_uuid: UUID | str
    user_input: Optional[str] = None
    tool_call_input: Optional[ToolkitToolCallPayload] = None
    question_id: Optional[str] = Field(default_factory=lambda: str(uuid.uuid4()))
    interaction_uuid: str | uuid.UUID | None = None
    attachments_info: Optional[List[AttachmentMessageItemPredict]] = None
    llm_settings: Optional[EntitySettingsLlm] = {}
    mcp_tokens: Optional[Dict[str, str | Dict[str, Any]]] = Field(default_factory=dict, description="MCP OAuth tokens by server URL (string for legacy, dict with access_token/session_id for new format)")
    ignored_mcp_servers: Optional[List[str]] = Field(default_factory=list, description="List of MCP server URLs to ignore (user chose to continue without auth)")
    # Keep for backwards compatibility - not used in normal flow, always False
    should_continue: Optional[bool] = Field(default=False, description="Deprecated: Use chat_continue_predict event instead")
    runtime_context: Optional[Dict[str, Any]] = None
    thread_id: Optional[str] = Field(default=None, description="Thread ID for execution")
    persona: Optional[str] = Field(
        default="generic",
        description=(
            "Default persona for chat. Accepted values: 'generic', 'qa', 'nerdy', "
            "'quirky', 'cynical', 'none', 'bare'. Use 'bare' to bypass all "
            "Elitea-injected identity/persona content and send only the user's own "
            "instructions (plus tool-required guidance) to the model."
        ),
    )

    @model_validator(mode='after')
    def user_input_from_tool_call_input(self):
        """Generate user_input string from tool_call_input if present."""
        if self.tool_call_input:
            # Always override user_input when tool_call_input is provided
            self.user_input = format_tool_call_as_user_input(
                self.tool_call_input.tool_name,
                self.tool_call_input.tool_params
            )
        
        return self

    @model_validator(mode='after')
    def validate_user_input_or_tool_call(self):
        """Ensure at least one of user_input or tool_call_input is provided."""
        if not self.user_input and not self.tool_call_input:
            raise ValueError('At least one of user_input or tool_call_input must be provided')
        
        return self

    @model_validator(mode='after')
    def validate_attachments(self):
        """Enforce total and image attachment count limits from vault config."""
        if not self.attachments_info:
            return self

        vault_client = VaultClient(self.project_id)
        secrets = vault_client.get_all_secrets()
        chat_max_upload_count = int(secrets.get('chat_max_upload_count', 10))
        chat_max_image_upload_count = int(secrets.get('chat_max_image_upload_count', 10))

        total_count = len(self.attachments_info)
        if total_count > chat_max_upload_count:
            raise ValueError(
                f"Number of attachments ({total_count}) exceeds the limit of {chat_max_upload_count}"
            )

        image_count = sum(
            1 for a in self.attachments_info
            if (mimetypes.guess_type(Path(a.filepath).name)[0] or '').startswith('image')
            and not a.filepath.lower().endswith('.svg')
        )

        if image_count > chat_max_image_upload_count:
            raise ValueError(
                f"Number of image attachments ({image_count}) exceeds the limit of {chat_max_image_upload_count}"
            )

        return self

    @field_validator('participant_id')
    def check_participant(cls, value, info: ValidationInfo):
        if value:
            project_id: Optional[int] = info.data.get('project_id')
            if project_id is not None:
                with db.get_session(project_id) as session:
                    participant = session.query(Participant).where(
                        Participant.id == value
                    ).first()
                    assert participant, f'The participant with id {value} does not exist'
                    session.expunge(participant)
                    info.data['participant'] = participant
        return value

    # todo: remove this when we move to correct payload from ui
    @model_validator(mode='before')
    def set_from_payload(cls, values: Dict[str, Any]) -> Dict[str, Any]:
        if values.get('user_input') is None:
            old_payload = values.get('payload', {})
            values['user_input'] = old_payload.get('user_input', old_payload.get('input'))
        return values


class SioContinuePredictModel(BaseModel):
    """
    Simplified payload model for continuing execution after MCP auth or other interruptions.
    Only contains fields actually needed for the "Continue" flow.
    """
    project_id: int
    conversation_uuid: UUID | str
    message_id: str = Field(..., description="Message ID of the response message to continue")
    thread_id: Optional[str] = Field(default=None, description="Thread ID for continuing execution (optional, falls back to message meta)")
    mcp_tokens: Optional[Dict[str, str | Dict[str, Any]]] = Field(default_factory=dict, description="MCP OAuth tokens by server URL")
    ignored_mcp_servers: Optional[List[str]] = Field(default_factory=list, description="List of MCP server URLs to ignore")
    user_declined_mcp_servers: Optional[List[dict]] = Field(default=None, description="MCP servers the user explicitly declined this session, with full OAuth metadata for LLM context and re-auth")
    # Always True for Continue flow - used by generate_payload to signal resume from checkpoint
    should_continue: bool = Field(default=True, description="Always True for Continue flow")
    token_limit_continuation: bool = Field(
        default=False,
        description="Continue output truncated by the model token limit, not a paused checkpoint",
    )
    # User input for continue flow - if provided, uses this instead of 'continue'
    user_input: Optional[str] = Field(default=None, description="User input to use instead of 'continue'")
    hitl_resume: bool = Field(default=False, description="Whether this continue request resumes a HITL interrupt")
    hitl_action: Optional[str] = Field(default=None, description="HITL action: approve, reject, edit, block_with_comment, or answer")
    hitl_value: Optional[str | Dict[str, Any]] = Field(default=None, description="Edited text for HITL edit resumes, the user's note for block_with_comment, or the answers object for a clarifying-question 'answer'")
    # Parallel sub-agent fan-out (#4993): one decision per paused child, each
    # keyed by the parent Application tool_call_id. {tool_call_id, action, value}.
    hitl_decisions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Per-child HITL decisions for a parallel sub-agent resume",
    )
    approve_all: bool = Field(
        default=False,
        description="Only for a scheduled run: with hitl_action approve, the run asks no more sensitive-tool approvals until it ends")
    mcp_auth_resume: bool = Field(default=False, description="Resume a durable toolkit authorization interrupt")
    mcp_auth_action: Optional[str] = Field(default=None, description="Toolkit authorization action: authorize or skip")
    mcp_auth_decisions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Per-request toolkit authorization decisions")
    authorization_request_id: Optional[str] = Field(default=None, description="Exact durable authorization request being resolved")
    # Fields needed for compatibility with generate_payload
    interaction_uuid: str | uuid.UUID | None = None
    llm_settings: Optional[EntitySettingsLlm] = None
    attachments_info: Optional[List[AttachmentMessageItemPredict]] = None
    question_id: Optional[str] = None

    @model_validator(mode='after')
    def approve_all_needs_an_approve(self):
        if self.approve_all and not (self.hitl_resume and self.hitl_action == 'approve'):
            raise ValueError('approve_all is valid only with hitl_resume and hitl_action approve')
        return self


MAX_EDIT_MESSAGE_CHARS = 200_000


class EditedTextMessageItem(BaseModel):
    uuid: UUID
    item_type: Literal['text_message'] = 'text_message'
    content: str = Field(max_length=MAX_EDIT_MESSAGE_CHARS)


class RegenerateMcpModel(BaseModel):
    """What a model may send: the socket and the ids around the message are the server's."""
    updated_items: Optional[List[EditedTextMessageItem]] = Field(
        default=None, description="Edited text of the question, by message item uuid. Omit to retry it unchanged.")


class SioRegenerateModel(RegenerateMcpModel):
    payload: dict = Field(default_factory=dict)
    sid: Optional[str] = None
    question_id: Optional[str] = None
    conversation_uuid: Optional[str] = None
    mentioned_user_ids: Optional[List[int]] = None


class SioPredictContinueModel(BaseModel):
    payload: dict
    sid: str
