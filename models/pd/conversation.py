import re
from datetime import datetime
from typing import Annotated
from typing import List, Optional
from uuid import UUID

from pydantic import BaseModel, Field, constr, ConfigDict, field_validator, model_validator

from .message import MessageGroupDetail
from .participant import ParticipantBase, ParticipantCreate
from ...utils.chat_constants import CONVERSATION_NAME_MAX_LENGTH


class ConversationBase(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: Optional[int] = None
    uuid: Optional[str | UUID] = None
    name: str
    is_private: bool
    author_id: int
    created_at: datetime
    updated_at: Optional[datetime] = None
    meta: dict
    source: Optional[str] = 'elitea'
    attachment_participant_id: Optional[int] = None
    instructions: Optional[str] = None


class ConversationList(ConversationBase):
    id: int


# The database integer range. schedule_list holds the same type; the tests load this module without it
DbId = Annotated[int, Field(ge=1, le=2**31 - 1)]


class ScheduleRunRef(BaseModel):
    """The run record of a run history row: the schedule is read live, the status stays raw (CR-22, US-38 D6)."""
    id: int
    schedule_id: int | None  # null for a Test Run, which has no schedule row
    schedule_name: str | None
    status: str
    trigger: str
    # Who answers the pause of this run: a Test run's starter, or the owner of a running or waiting schedule run
    decider_id: DbId | None = None


class ConversationListExtended(ConversationList):
    participants_count: int
    message_groups_count: int
    users_count: int
    duration: float = 0.0
    is_chat_run: bool = False
    skill_version_id: Optional[int] = None
    run_started_at: Optional[datetime] = None
    execution_type: str = 'chat'  # no stored value: a plain chat (owner decision 2026-10-21, US-50 R3.1)
    schedule_run: ScheduleRunRef | None = None  # the run record of a run row (CR-22, US-16 R2.4)
    has_running_task: bool = False  # a message group still streaming: the list spinner (EL-7385)
    run_status: Optional[str] = None  # the status of the run row (AC-24), derived for every row
    tool_names: list[str] = Field(default_factory=list)  # tool calls of the run, in call order (AC-44)

    @model_validator(mode='after')
    def compute_execution_type(self):
        # Late import: that module loads the DB models
        from ...utils.pipeline_execution import TriggerType
        stored = self.meta.get('execution_type')
        if stored == 'schedule_test':
            # Old rows exist whose meta still holds the dropped test type; a test run reads schedule_manual now
            stored = TriggerType.SCHEDULE_MANUAL
        if stored in TriggerType.VALUES:
            self.execution_type = stored
        elif self.meta.get('scheduled_run') is True:
            self.execution_type = 'scheduled'
        return self

    @model_validator(mode='after')
    def strip_support_user_prefix(self):
        if self.source == 'support':
            self.name = re.sub(r'^User ID \d+ - ', '', self.name)
        return self


class ConversationDetailsOrm(ConversationBase):
    model_config = ConfigDict(from_attributes=True)

    participants: List[ParticipantBase]


class ConversationDetails(ConversationDetailsOrm):
    message_groups_count: int
    message_groups: List[MessageGroupDetail]

    class Config:
        orm_mode = True


RUN_KEYS = frozenset({'schedule_id', 'schedule_run_id', 'scheduled_run', 'execution_type'})


def drop_run_keys(meta: Optional[dict]) -> Optional[dict]:
    """Client meta without the keys that tie a chat to a schedule run; only the run starter writes them."""
    if meta is None:
        return None
    return {key: value for key, value in meta.items() if key not in RUN_KEYS}


class ConversationCreate(BaseModel):
    name: constr(min_length=3, max_length=CONVERSATION_NAME_MAX_LENGTH)
    is_private: bool = True
    participants: Optional[List[ParticipantCreate]] = Field(default_factory=list)
    author_id: int
    source: Optional[constr(to_lower=True, strip_whitespace=True)] = 'elitea'
    meta: Optional[dict] = Field(default_factory=dict)
    instructions: Optional[str] = ''

    strip_run_keys = field_validator('meta')(drop_run_keys)


class ConversationUpdate(BaseModel):
    name: Optional[constr(min_length=3, max_length=CONVERSATION_NAME_MAX_LENGTH)] = None
    is_private: Optional[bool] = None
    folder_id: Optional[int] = None
    attachment_participant_id: Optional[int] = None
    instructions: Optional[str] = None
    is_hidden: Optional[bool] = None
    meta: Optional[dict] = None

    strip_run_keys = field_validator('meta')(drop_run_keys)
