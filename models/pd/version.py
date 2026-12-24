from datetime import datetime
from typing import List, Optional, Literal
import uuid

from .tool import (
    ToolDetails,
    ToolValidatedDetails,
    ToolBase,
    ToolCreateModel,
    ToolCopyModel,
    ToolApplicationExportDetails
)
from ..enums.all import AgentTypes
from ...models.enums.all import PublishStatus
from ...models.pd.llm import LLMSettingsModel, LLMSettingsWriteModel, validate_model_selection_surface
from ...models.pd.collection_base import TagBaseModel, AuthorBaseModel, PromptTagUpdateModel, VersionAuthorMixin
from ...models.pd.tag import TagDetailModel
from ...utils.pipeline_utils import validate_yaml_from_str
from ...utils.trigger_write_rule import strip_trigger_secrets
from ...utils.conversation_starters_utils import ABSOLUTE_MAX_CONVERSATION_STARTERS

# todo: switch to rpc call
from ...utils.authors import get_authors_data

from pydantic import (
    BaseModel, field_validator, Field, model_validator, ConfigDict, ValidationInfo
)


DEFAULT_STEP_LIMIT = 25


def agent_root_pipeline_validator(values: dict):
    if values.get('agent_type') == AgentTypes.pipeline.value:
        yaml_data = values.get('instructions')
        if not yaml_data:
            return values
            # raise ValueError("YAML data is missing")
        validate_yaml_from_str(yaml_data)
    return values


def conversation_starters_validator(value):
    # Structural checks and the absolute cap only. The admin limit depends on what the version
    # already holds, so authoring writes enforce it where the saved row is known.
    if value is None:
        return None
    if not isinstance(value, list):
        raise ValueError('conversation_starters must be a list')

    if len(value) > ABSOLUTE_MAX_CONVERSATION_STARTERS:
        raise ValueError(
            f'conversation_starters cannot exceed {ABSOLUTE_MAX_CONVERSATION_STARTERS} items, got {len(value)}'
        )

    validated = []
    for i, item in enumerate(value):
        if item is None:
            continue
        if not isinstance(item, str):
            raise ValueError(
                f'conversation_starters[{i}] must be a string, got {type(item).__name__}'
            )
        item = item.strip()
        if not item:
            raise ValueError(
                f'conversation_starters[{i}] cannot be empty or whitespace-only'
            )
        validated.append(item)

    return validated or None


class TagListModel(TagBaseModel):
    id: int


class ApplicationVariableModel(BaseModel):
    name: str
    value: str

    model_config = ConfigDict(from_attributes=True)


class ApplicationVariableDetailedModel(ApplicationVariableModel):
    id: Optional[int] = None


class ApplicationVersionArgsForwardingModel(BaseModel):
    project_id: int = Field(..., exclude=True)
    user_id: int = Field(..., exclude=True)

    @model_validator(mode='before')
    @classmethod
    def args_forwarding(cls, values):
        for tool in values.get('tools', []):
            tool['project_id'] = values.get('project_id')
            tool['user_id'] = values.get('user_id')
        return values


class ApplicationVersionBaseModel(BaseModel):
    name: str = Field(min_length=1)
    author_id: int
    tags: Optional[List[TagBaseModel]] = None
    instructions: Optional[str] = ''
    application_id: Optional[int] = None
    shared_id: Optional[int] = None
    shared_owner_id: Optional[int] = None
    llm_settings: Optional[LLMSettingsModel] = None
    variables: Optional[List[ApplicationVariableModel]] = None
    tools: Optional[List[ToolBase]] = None
    conversation_starters: Optional[List] = None
    agent_type: AgentTypes = AgentTypes.openai.value
    welcome_message: Optional[str] = None
    pipeline_settings: Optional[dict] = Field(default_factory=dict)
    notes: Optional[str] = Field(default=None, max_length=1000)

    model_config = ConfigDict(from_attributes=True)

    @model_validator(mode='after')
    def validate_model_selection_scope(self):
        validate_model_selection_surface(self.llm_settings, agent_type=self.agent_type)
        return self

    @field_validator('instructions', mode='after')
    @classmethod
    def ensure_instructions_not_null(cls, v):
        return v if v is not None else ''


class ApplicationVersionCreateModel(ApplicationVersionBaseModel, ApplicationVersionArgsForwardingModel):
    model_config = ConfigDict(
        from_attributes=True,
        json_schema_extra={
            "examples": [
                {
                    "summary": "New agent version",
                    "value": {
                        "name": "v2-strict",
                        "agent_type": "openai",
                        "llm_settings": {"model_name": "gpt-5-mini", "temperature": 0.0},
                        "instructions": "Strict mode: respond with bullet points only."
                    }
                },
                {
                    "summary": "New pipeline version",
                    "value": {
                        "name": "v2-parallel",
                        "agent_type": "pipeline",
                        "llm_settings": {"model_name": "gpt-5-mini"},
                        "instructions": "nodes:\n  - id: fetch\n    type: llm\n  - id: analyze\n    type: llm\nedges:\n  - from: fetch\n    to: analyze"
                    }
                }
            ]
        }
    )

    tools: Optional[List[ToolCreateModel]] = None
    meta: Optional[dict] = {}
    llm_settings: Optional[LLMSettingsWriteModel] = None

    @field_validator('conversation_starters', mode='before')
    @classmethod
    def validate_conversation_starters(cls, value):
        return conversation_starters_validator(value)

    @model_validator(mode='before')
    @classmethod
    def validate_diagram_yaml(cls, values: dict):
        return agent_root_pipeline_validator(values)

    @field_validator('name')
    @classmethod
    def check_base(cls, value: str) -> str:
        assert value != 'base', "Name of created application cannot be 'base'"
        return value

    @model_validator(mode='before')
    @classmethod
    def author_id_forwarding(cls, values: dict):
        author_id = values.get('author_id')
        for tool in values.get('tools', []):
            tool['author_id'] = author_id
        return values

    @model_validator(mode='after')
    def set_default_meta(self):
        self.meta = self.meta or {}
        if 'step_limit' not in self.meta:
            self.meta['step_limit'] = DEFAULT_STEP_LIMIT
        return self


class ApplicationVersionCloneModel(ApplicationVersionCreateModel):
    # FIXME: publishing should drop toolkits before cloning. They are stripped from the
    # published copy anyway, so carrying them through the clone only re-validates rows
    # that are re-linked, never rewritten.
    tools: Optional[List[ToolCopyModel]] = None


class ApplicationVersionForkCreateModel(ApplicationVersionBaseModel, ApplicationVersionArgsForwardingModel):
    tools: Optional[List[ToolCreateModel]] = None
    meta: Optional[dict] = {}

    @field_validator('conversation_starters', mode='before')
    @classmethod
    def validate_conversation_starters(cls, value):
        return conversation_starters_validator(value)


class ApplicationVersionBaseCreateModel(ApplicationVersionBaseModel, ApplicationVersionArgsForwardingModel):
    name: Literal['base'] = 'base'
    llm_settings: LLMSettingsWriteModel
    tools: Optional[List[ToolCreateModel]] = None
    meta: Optional[dict] = {}

    @field_validator('conversation_starters', mode='before')
    @classmethod
    def validate_conversation_starters(cls, value):
        return conversation_starters_validator(value)

    @model_validator(mode='before')
    @classmethod
    def validate_diagram_yaml(cls, values: dict):
        return agent_root_pipeline_validator(values)

    @model_validator(mode='before')
    @classmethod
    def author_id_forwarding(cls, values: dict):
        author_id = values.get('author_id')
        for tool in values.get('tools', []):
            tool['author_id'] = author_id
        return values

    @model_validator(mode='after')
    def set_default_meta(self):
        self.meta = self.meta or {}
        if 'step_limit' not in self.meta:
            self.meta['step_limit'] = DEFAULT_STEP_LIMIT
        return self


class ApplicationVersionDetailModel(ApplicationVersionBaseModel):
    id: int
    status: PublishStatus
    created_at: datetime
    author: Optional[AuthorBaseModel] = None
    tags: Optional[List[TagDetailModel]] = None
    tools: Optional[List[ToolDetails]] = None
    variables: Optional[List[ApplicationVariableDetailedModel]] = None
    meta: Optional[dict] = {}
    is_forked: bool = False
    icon_meta: Optional[dict] = {}

    model_config = ConfigDict(from_attributes=True)

    @model_validator(mode='wrap')
    @classmethod
    def apply_selected_tools(cls, values, handler, info):
        """Override model validation to apply selected_tools intersection from tool_mappings"""
        from ...utils.application_utils import apply_selected_tools_intersection
        
        # Let Pydantic do its normal validation
        if info.mode == 'python' and hasattr(values, '__dict__'):
            # This is from_orm case - values is the ORM object
            obj = values
            instance = handler(values)
            
            # Apply selected_tools intersection if tool_mappings exists and was loaded
            if hasattr(obj, 'tool_mappings') and instance.tools:
                apply_selected_tools_intersection(instance.tools, obj.tool_mappings)
            
            return instance
        else:
            # Normal dict/model validation
            return handler(values)

    @model_validator(mode='after')
    def add_author_data(self, info: ValidationInfo):
        # Populate author from author_id if not already set
        if self.author is None and self.author_id:
            # Check for pre-fetched authors in validation context (batch optimization)
            authors_map = info.context.get('authors_map') if info.context else None
            if authors_map and self.author_id in authors_map:
                self.author = AuthorBaseModel(**authors_map[self.author_id])
            else:
                # Fallback to individual fetch for single-item cases
                authors_data: list = get_authors_data(author_ids=[self.author_id])
                if authors_data:
                    self.author = AuthorBaseModel(**authors_data[0])
        return self

    @model_validator(mode='after')
    def set_is_forked(self):
        meta = self.meta or {}
        if 'parent_entity_id' in meta and 'parent_project_id' in meta:
            self.is_forked = True
        return self

    @model_validator(mode='after')
    def set_icon_meta(self):
        meta = self.meta or {}

        if 'icon_meta' in meta:
            self.icon_meta = meta['icon_meta'] or {}

        return self

    @model_validator(mode='after')
    def hydrate_notes_from_meta(self):
        # Notes live inside the `meta` JSONB column (issue #5410: chosen over a dedicated column
        # to avoid a per-tenant schema migration). Surface as a top-level field for the UI and
        # remove from the meta copy so downstream consumers (predict payload, indexer) never
        # receive it. The original ORM MutableDict is left untouched — we replace self.meta with
        # a plain copy here.
        if isinstance(self.meta, dict) and 'notes' in self.meta:
            if self.notes is None:
                self.notes = self.meta.get('notes')
            self.meta = {k: v for k, v in self.meta.items() if k != 'notes'}
        return self


class AttachedSkillModel(BaseModel):
    """Selected-version body of an attached skill carried in the runtime payload."""
    skill_id: int
    skill_version_id: Optional[int] = None
    name: Optional[str] = None
    description: Optional[str] = None
    version_name: Optional[str] = None
    icon_meta: Optional[dict] = None
    instructions: Optional[str] = None

    model_config = ConfigDict(from_attributes=True, extra='allow')


class ApplicationVersionDetailToolValidatedModel(ApplicationVersionDetailModel, ApplicationVersionArgsForwardingModel):
    tools: Optional[List[ToolValidatedDetails]] = []
    skills: Optional[List[AttachedSkillModel]] = []


class ApplicationExportVersionDetailModel(ApplicationVersionDetailModel, ApplicationVersionArgsForwardingModel):
    import_version_uuid: str = None
    tools: Optional[List[ToolApplicationExportDetails]] = None
    author_id: int = Field(..., exclude=True)
    shared_id: Optional[int] = Field(None, exclude=True)
    shared_owner_id: Optional[int] = Field(None, exclude=True)
    application_id: Optional[int] = Field(None, exclude=True)
    status: PublishStatus = Field(..., exclude=True)
    author: Optional[AuthorBaseModel] = Field(None, exclude=True)

    @model_validator(mode='after')
    def exclude_icon_meta(self):
        if self.meta:
            self.meta['icon_meta'] = {}
        return self

    @model_validator(mode='after')
    def exclude_trigger_secrets(self):
        if self.pipeline_settings:
            self.pipeline_settings = strip_trigger_secrets(self.pipeline_settings)
        return self

    @model_validator(mode='after')
    def validate_repeatable_uuid(self):
        hash_ = hash((self.__class__.__name__, self.id, self.author_id, self.name))
        self.import_version_uuid = str(uuid.UUID(int=abs(hash_)))
        return self

    model_config = ConfigDict(from_attributes=False)


class ApplicationVersionListModel(VersionAuthorMixin):
    id: int
    name: str
    status: PublishStatus
    created_at: datetime  # probably delete this
    author_id: int = Field(..., exclude=True)
    author_name: Optional[str] = None
    author_email: Optional[str] = None
    meta: Optional[dict] = Field(default_factory=dict)
    tags: List[TagListModel] = Field(..., exclude=True)
    agent_type: AgentTypes = Field(..., exclude=True)
    instructions: str

    model_config = ConfigDict(from_attributes=True)


class ApplicationVersionFullUpdateModel(ApplicationVersionBaseModel, ApplicationVersionArgsForwardingModel):
    id: int
    application_id: int
    name: Optional[str] = None
    author_id: int
    # The version PUT never writes `tools` (applications_update_version excludes them; toolkits are
    # changed through the toolkit endpoints). They are not validated here either: ToolUpdateModel
    # expands every credential as the signed-in user, so a user without access to the owner's private
    # credential (an editor of a shared chat) got a 400 that also named the credential (#7663).
    tools: Optional[List[ToolBase]] = None
    variables: Optional[List[ApplicationVariableDetailedModel]] = None
    pipeline_settings: Optional[dict] = Field(default_factory=dict)
    meta: Optional[dict] = Field(default_factory=dict)
    llm_settings: Optional[LLMSettingsWriteModel] = None

    project_id: int = Field(..., exclude=True)
    user_id: int = Field(..., exclude=True)

    @field_validator('conversation_starters', mode='before')
    @classmethod
    def validate_conversation_starters(cls, value):
        return conversation_starters_validator(value)

    @model_validator(mode='before')
    @classmethod
    def validate_diagram_yaml(cls, values: dict):
        return agent_root_pipeline_validator(values)

    @model_validator(mode='before')
    @classmethod
    def author_id_forwarding(cls, values: dict):
        author_id = values.get('author_id')
        for tool in values.get('tools', []):
            # author_ids can be different in each toolkits
            # so skip forwarding if already set by client
            if 'author_id' not in tool:
                tool['author_id'] = author_id

        return values

    @model_validator(mode='after')
    def validate_attachment_toolkit_id(self):
        meta = self.meta or {}
        attachment_toolkit_id = meta.get('attachment_toolkit_id')
        if attachment_toolkit_id is None:
            return self

        project_id = self.project_id

        from ...utils.application_utils import check_if_usable_attachment_toolkit

        check_if_usable_attachment_toolkit(
            project_id=project_id,
            attachment_toolkit_id=attachment_toolkit_id,
            application_id=self.application_id,
            version_id=self.id
        )

        return self


class ApplicationVersionUpdateModel(ApplicationVersionBaseModel):
    model_config = ConfigDict(
        from_attributes=True,
        json_schema_extra={
            "examples": [
                {
                    "summary": "Update agent model settings",
                    "value": {
                        "id": 101,
                        "application_id": 7,
                        "agent_type": "openai",
                        "llm_settings": {"model_name": "gpt-5-mini", "temperature": 0.1}
                    }
                },
                {
                    "summary": "Update pipeline welcome message",
                    "value": {
                        "id": 202,
                        "application_id": 15,
                        "agent_type": "pipeline",
                        "welcome_message": "Pipeline ready."
                    }
                }
            ]
        }
    )

    id: int
    application_id: int
    tags: Optional[List[PromptTagUpdateModel]] = None
    pipeline_settings: Optional[dict] = None
    meta: Optional[dict] = Field(default_factory=dict)
    llm_settings: Optional[LLMSettingsWriteModel] = None

    project_id: int = Field(..., exclude=True)

    @field_validator('conversation_starters', mode='before')
    @classmethod
    def validate_conversation_starters(cls, value):
        return conversation_starters_validator(value)

    @model_validator(mode='before')
    @classmethod
    def validate_diagram_yaml(cls, values: dict):
        return agent_root_pipeline_validator(values)

    @model_validator(mode='after')
    def validate_attachment_toolkit_id(self):
        meta = self.meta or {}
        attachment_toolkit_id = meta.get('attachment_toolkit_id')
        if attachment_toolkit_id is None:
            return self

        project_id = self.project_id

        from ...utils.application_utils import check_if_usable_attachment_toolkit

        check_if_usable_attachment_toolkit(
            project_id=project_id,
            attachment_toolkit_id=attachment_toolkit_id,
            application_id=self.application_id,
            version_id=self.id
        )

        return self


class ApplicationVersionMcpSettings(BaseModel):
    """Settings stored in ``meta`` that a model may change one at a time."""

    # langgraph refuses a limit of 0; 999 is the maximum of the agent form
    step_limit: Optional[int] = Field(
        default=None, ge=1, le=999, description="Maximum number of steps of one run. 25 when never set.")
    internal_tools: Optional[List[str]] = Field(
        default=None,
        description="Built-in tools that are switched on. Replaces the list, so send every one to keep. Names: "
                    "attachments, image_generation, data_analysis, elitea_builder, ask_user, planner, pyodide, swarm, "
                    "lazy_tools_mode, web_search, code_mode.")
    ignore_project_context: Optional[bool] = Field(
        default=None, description="True to run without the project context")


class ApplicationVersionMcpUpdateModel(ApplicationVersionMcpSettings):
    """Default-neutral fields a model may change without reading the system prompt.

    Keep this separate from ApplicationVersionUpdateModel: its inherited defaults and
    server-owned identity fields are valid for the HTTP API but become authored values when
    the SDK reconstructs an MCP schema as a Pydantic model.
    """

    name: Optional[str] = Field(default=None, min_length=1)
    tags: Optional[List[PromptTagUpdateModel]] = None
    llm_settings: Optional[LLMSettingsWriteModel] = None
    variables: Optional[List[ApplicationVariableModel]] = None
    tools: Optional[List[ToolBase]] = None
    conversation_starters: Optional[List[str]] = None
    agent_type: Optional[AgentTypes] = None
    welcome_message: Optional[str] = None
    pipeline_settings: Optional[dict] = None
    meta: Optional[dict] = Field(default=None, description="Other metadata. Merged into the stored one, key by key.")
    notes: Optional[str] = Field(default=None, max_length=1000)

    @field_validator('conversation_starters', mode='before')
    @classmethod
    def validate_conversation_starters(cls, value):
        return conversation_starters_validator(value)


class ApplicationVersionInstructionsPatchModel(BaseModel):
    """Small, optimistic-concurrency payload for internal-MCP prompt edits."""

    expected_instructions_sha256: str = Field(
        min_length=64,
        max_length=64,
        pattern=r'^[0-9a-fA-F]{64}$',
    )
    replacement: str
    old_text: Optional[str] = None
    replace_all: bool = False

    @model_validator(mode='after')
    def require_old_text_for_exact_replace(self):
        if not self.replace_all and not self.old_text:
            raise ValueError('old_text is required unless replace_all is true')
        return self


class ApplicationVersionModel(ApplicationVersionBaseModel):
    status: Optional[PublishStatus] = None
    tags: Optional[List[TagListModel]] = None

    model_config = ConfigDict(from_attributes=True)
