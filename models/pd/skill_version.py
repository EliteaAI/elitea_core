from datetime import datetime
from typing import List, Optional

from pydantic import (
    BaseModel,
    Field,
    model_validator,
    ConfigDict,
    ValidationInfo,
)

from pydantic.json_schema import SkipJsonSchema

from .collection_base import TagBaseModel, AuthorBaseModel, PromptTagUpdateModel, VersionAuthorMixin
from .skill_run_settings import SkillRunSettingsModel, SkillRunSettingsWriteModel
from .tag import TagDetailModel
from ...utils.authors import get_authors_data


class SkillVersionCreateModel(BaseModel):
    name: str = Field(default='base', min_length=1, max_length=128)
    instructions: str = Field(min_length=1)
    author_id: SkipJsonSchema[Optional[int]] = Field(None, exclude=True)  # set by the server
    tags: Optional[List[TagBaseModel]] = None
    meta: Optional[dict] = None
    run_settings: Optional[SkillRunSettingsWriteModel] = None
    files_from_version_id: Optional[int] = Field(
        None, exclude=True,
        description="Version of the same skill whose bundled files the new version starts with (Save as version).",
    )

    model_config = ConfigDict(from_attributes=True)


class SkillVersionListModel(VersionAuthorMixin):
    id: int
    name: str
    status: Optional[str] = None
    created_at: datetime
    author_id: int = Field(..., exclude=True)
    author_name: Optional[str] = None
    author_email: Optional[str] = None
    tags: List[TagDetailModel] = Field(default_factory=list, exclude=True)
    meta: Optional[dict] = Field(None, exclude=True)

    model_config = ConfigDict(from_attributes=True)


class SkillVersionDetailModel(BaseModel):
    id: int
    name: str
    instructions: str
    status: Optional[str] = None
    author_id: int
    author: Optional[AuthorBaseModel] = None
    tags: List[TagDetailModel] = Field(default_factory=list)
    created_at: datetime
    meta: Optional[dict] = None
    run_settings: Optional[SkillRunSettingsModel] = None

    model_config = ConfigDict(from_attributes=True)

    @model_validator(mode='after')
    def add_author_data(self, info: ValidationInfo):
        if self.author is None and self.author_id:
            authors_map = info.context.get('authors_map') if info.context else None
            if authors_map and self.author_id in authors_map:
                self.author = AuthorBaseModel(**authors_map[self.author_id])
            else:
                authors_data: list = get_authors_data(author_ids=[self.author_id])
                if authors_data:
                    self.author = AuthorBaseModel(**authors_data[0])
        return self


# #6410: fields the server owns that a caller echoes back when it round-trips a
# fetched version_details into an update body (EliteaUI's compare-versions save
# spreads the whole object). They are dropped rather than rejected by extra="forbid"
# below - unless the model actually declares one, as the nested model does with `id`.
SERVER_OWNED_VERSION_FIELDS = frozenset({'id', 'status', 'author_id', 'author', 'created_at'})


class SkillVersionUpdateModel(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=128)
    instructions: Optional[str] = Field(None, min_length=1)
    tags: Optional[List[PromptTagUpdateModel]] = None
    meta: Optional[dict] = None
    run_settings: Optional[SkillRunSettingsWriteModel] = Field(
        None,
        description=(
            "Model, LLM settings and project-context toggle used when the skill runs on its own. "
            "Send null to clear them back to the running project's defaults; omit to keep them."
        ),
    )

    # #6410: every field here defaults to None, so a body shaped for the nested
    # SkillUpdateModel (e.g. {"version": {...}}) used to validate cleanly into an
    # all-None no-op instead of failing. forbid makes a shape mismatch a 400.
    model_config = ConfigDict(from_attributes=True, extra="forbid")

    @model_validator(mode='before')
    @classmethod
    def drop_server_owned_fields(cls, values):
        if not isinstance(values, dict):
            return values
        return {
            k: v for k, v in values.items()
            if k in cls.model_fields or k not in SERVER_OWNED_VERSION_FIELDS
        }


class SkillVersionNestedUpdateModel(SkillVersionUpdateModel):
    # Declared, so drop_server_owned_fields keeps it: it selects which existing
    # version the nested body targets (utils.skill_utils.update_skill).
    id: Optional[int] = None


class SkillVersionExportModel(BaseModel):
    name: str
    instructions: str
    tags: List[TagBaseModel] = Field(default_factory=list)
    meta: Optional[dict] = None
    run_settings: Optional[dict] = None

    model_config = ConfigDict(from_attributes=True)


class SkillVersionImportModel(BaseModel):
    name: str = Field(default='base', min_length=1, max_length=128)
    instructions: str = Field(min_length=1)
    tags: Optional[List[TagBaseModel]] = None
    meta: Optional[dict] = None
    run_settings: Optional[dict] = None

    model_config = ConfigDict(from_attributes=True)
