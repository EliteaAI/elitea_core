from typing import Any, Dict, List, Literal, Optional
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    conint,
    field_validator,
    model_validator,
)


class ContinuePredictPayload(BaseModel):
    """REST/MCP analog of SioContinuePredictModel for the HITL resume / continue flow.

    Resumes a conversation paused at a HITL node. Keyed by ``message_id`` (the paused
    response message), mirroring the SIO ``chat_continue_predict`` event.
    """
    conversation_uuid: UUID
    message_id: str = Field(
        ..., description="UUID of the paused response message to resume (from the HITL interrupt).")
    hitl_resume: bool = Field(
        True, description="Whether this request resumes a HITL interrupt.")
    hitl_action: Optional[Literal["approve", "reject", "edit", "block_with_comment", "answer", "apply", "cancel",
                                  "created"]] = Field(
        None, description="HITL decision. Required when hitl_resume is true. apply / cancel answer an Elitea Builder "
                          "Changes card (#7383); created / cancel answer a credential form (#7228).")
    hitl_value: Optional[str | Dict[str, Any]] = Field(
        None, validate_default=True,
        description="Edited text for 'edit', the user's note for 'block_with_comment', the answers object for a clarifying-question 'answer', or {reference_id} for a credential form's 'created'.")
    hitl_decisions: Optional[List[Dict[str, Any]]] = Field(
        None, description="Per-child HITL decisions for a parallel sub-agent resume.")
    approve_all: bool = Field(
        False, description="Only for a scheduled run: with hitl_action approve, the run asks no more "
                           "sensitive-tool approvals until it ends. Only the person who started the run may send it, "
                           "and only while the project allows Run without asking.")
    mcp_auth_resume: bool = Field(
        False, description="Whether this request resumes a durable Toolkit authorization interrupt.")
    mcp_auth_action: Optional[Literal["authorize", "skip"]] = Field(
        None, description="Toolkit authorization decision. Required when mcp_auth_resume is true.")
    mcp_auth_decisions: Optional[List[Dict[str, Any]]] = Field(
        None, description="Per-request Toolkit authorization decisions for a durable child resume.")
    authorization_request_id: Optional[str] = Field(
        None, description="Exact durable Toolkit authorization request being resolved.")
    user_input: Optional[str] = Field(
        None, description="Optional input to use instead of the default 'continue'.")
    thread_id: Optional[str] = Field(
        None, description="Explicit thread id; falls back to the paused message's meta when omitted.")
    await_task_timeout: conint(ge=-1, le=300) = 30  # type: ignore

    @model_validator(mode='before')
    @classmethod
    def select_resume_protocol(cls, values):
        if (
            isinstance(values, dict)
            and values.get('mcp_auth_resume')
            and 'hitl_resume' not in values
        ):
            values = dict(values)
            values['hitl_resume'] = False
        return values

    @model_validator(mode='after')
    def require_hitl_action_when_resuming(self):
        if self.hitl_resume and self.hitl_action is None:
            raise ValueError("hitl_action is required when hitl_resume is true")
        if self.mcp_auth_resume and self.mcp_auth_action is None:
            raise ValueError("mcp_auth_action is required when mcp_auth_resume is true")
        if self.hitl_resume and self.mcp_auth_resume:
            raise ValueError("hitl_resume and mcp_auth_resume are mutually exclusive")
        return self

    @model_validator(mode='after')
    def approve_all_needs_an_approve(self):
        if self.approve_all and not (self.hitl_resume and self.hitl_action == "approve"):
            raise ValueError("approve_all is valid only with hitl_resume and hitl_action approve")
        return self

    @field_validator('hitl_value')
    @classmethod
    def require_hitl_value_for_text_actions(cls, value, info):
        # 'edit' needs the replacement text; 'block_with_comment' needs the note.
        # Without this the resume proceeds silently on a downstream fallback.
        # A field validator puts "hitl_value" in the error `loc`.
        # `hitl_action` is declared first, so `info.data` holds it.
        # An invalid action is absent from `info.data`, so only its own error shows.
        action = info.data.get("hitl_action")
        if action in ("edit", "block_with_comment") and not value:
            raise ValueError(f"hitl_value is required when hitl_action is '{action}'")
        return value


class CredentialFormValue(BaseModel):
    """(#7228) The only answer a credential form's ``created`` takes: the reference the form's endpoint made. Main then
    replaces it with its own record before anything is dispatched, so the model sees only what the server says."""
    model_config = ConfigDict(extra="forbid")
    reference_id: UUID
