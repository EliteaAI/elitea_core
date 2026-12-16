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
    # #7918: a SharePoint REST token of this host (site navigation); the site lives on the toolkit, not the credential
    sharepoint_host: Optional[str] = Field(default=None, pattern=r"^[a-z0-9-]{1,63}\.sharepoint\.com$")
    caller: RefreshCaller


class StoredLoginCheckRequest(BaseModel):
    """RPC input of the saved-login access token for a connection check (#7918)."""
    model_config = ConfigDict(extra="ignore")

    project_id: int = Field(ge=1, le=2**31 - 1)
    user_id: int = Field(ge=1, le=2**31 - 1)
    configuration_uuid: str = Field(pattern=r"^[0-9a-fA-F-]{32,36}$")
    credential_type: str = Field(pattern=r"^[a-z0-9_]{1,64}$")
