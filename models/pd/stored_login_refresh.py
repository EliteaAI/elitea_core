"""Worker-bus request of the mid-run stored-login refresh (#7916)."""

from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

_ID = r"^[A-Za-z0-9_.:-]{1,128}$"


class RefreshCaller(BaseModel):
    model_config = ConfigDict(extra="ignore")

    kind: Literal["indexer_worker"]
    task_name: str = Field(pattern=_ID)
    run_id: str = Field(pattern=_ID)


class StoredLoginRefreshRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    run_id: str = Field(pattern=_ID)
    grant: str = Field(pattern=r"^[A-Za-z0-9_-]{16,128}$")
    configuration_uuid: str = Field(pattern=r"^[0-9a-fA-F-]{32,36}$")
    rejected_token_fp: Optional[str] = Field(default=None, pattern=r"^[0-9a-f]{16}$")
    caller: RefreshCaller
