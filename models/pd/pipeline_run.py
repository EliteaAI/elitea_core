from typing import Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field

from .skill_predict import SkillRunLLMSettings


class PipelineRunVariable(BaseModel):
    name: str
    value: str = ""


class PipelineRunMcpRequest(BaseModel):
    """What a model may send. Published schema only: the handler reads the raw body."""
    model_config = ConfigDict(json_schema_extra={'example': {'yaml': 'entry_point: ...', 'user_input': 'Hello'}})

    yaml: str = Field(description="Pipeline definition as YAML text, up to 512 KB. Must have an `entry_point`.")
    user_input: str = Field(default="", description="User message the pipeline starts with")
    variables: List[PipelineRunVariable] = Field(default_factory=list, description="Values of the pipeline variables")
    chat_history: List[dict] = Field(default_factory=list, description="Prior turns, oldest first")
    llm_settings: Optional[SkillRunLLMSettings] = Field(
        default=None, description="Model settings. The project's default model is used when omitted.")
    async_mode: bool = Field(
        default=False, description="Return a task_id and run_id at once instead of waiting for the result")
    return_chat_history: bool = Field(default=False, description="Include the full chat history in the result")


class PipelineRunRequest(PipelineRunMcpRequest):
    tools: List[dict] = Field(default_factory=list, description="Toolkits the pipeline nodes use, with their settings")
    callback_url: Optional[str] = Field(
        default=None, description="URL that receives the result. Makes the run asynchronous.")
    callback_headers: Optional[Dict[str, str]] = Field(default=None, description="HTTP headers of the callback request")
