"""Request bodies of the monitoring endpoints: Run now and the selection writes."""

from typing import List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, StrictInt, model_validator

MAX_RUN_NOW_AGENTS = 500
MAX_PICKS_PER_SAVE = 500


class RunMonitoredNowRequest(BaseModel):
    """Omitted ``application_ids`` means every monitored agent; an empty list is refused, so a client
    that deselected everything does not run the whole project."""
    model_config = ConfigDict(extra='forbid')

    application_ids: Optional[List[StrictInt]] = Field(default=None, min_length=1, max_length=MAX_RUN_NOW_AGENTS)
    version_id: Optional[StrictInt] = Field(
        default=None, description="With exactly one application id: evaluate this version live.")

    @model_validator(mode='after')
    def _one_agent_for_a_version(self):
        if self.version_id is not None and (self.application_ids is None or len(self.application_ids) != 1):
            raise ValueError('version_id needs exactly one application id')
        return self


class MonitoredAgentSettings(BaseModel):
    model_config = ConfigDict(extra='forbid')

    mode: Optional[Literal['live', 'history', 'hybrid']] = None
    history_window_days: Optional[StrictInt] = None
    history_max_turns: Optional[StrictInt] = None


class MonitoredAgentPick(BaseModel):
    model_config = ConfigDict(extra='forbid')

    application_id: Optional[StrictInt] = None
    version_policy: Literal['default', 'tag'] = 'default'
    version_tag: Optional[str] = Field(default=None, max_length=128)
    settings: MonitoredAgentSettings = Field(default_factory=MonitoredAgentSettings)


class MonitoredAgentsAdd(BaseModel):
    model_config = ConfigDict(extra='forbid')

    agents: List[MonitoredAgentPick] = Field(min_length=1, max_length=MAX_PICKS_PER_SAVE)
