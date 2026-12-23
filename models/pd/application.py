from typing import Optional, List, Set
from ..enums.all import AgentTypes
from queue import Empty
from datetime import datetime
import uuid
import yaml
from pylon.core.tools import log
from tools import rpc_tools, SecretString
from pydantic import (
    BaseModel,
    Field,
    field_validator,
    model_validator,
    ConfigDict, ValidationError, ValidationInfo,
)

from ...utils.authors import get_authors_data
from ...models.enums.all import PublishStatus
from ...models.pd.collection_base import AuthorBaseModel, TagBaseModel
from ...utils.constants import ENTITY_DESCRIPTION_LEN_LIMITATION_4_LIST_API

from .version import (
    ApplicationVersionBaseModel,
    ApplicationVersionBaseCreateModel,
    ApplicationVersionDetailModel,
    ApplicationVersionListModel,
    ApplicationVersionFullUpdateModel,
    ApplicationExportVersionDetailModel,
    ApplicationVersionForkCreateModel,
)


def version_icon_meta(version) -> dict:
    icon_meta = (version.meta or {}).get('icon_meta')
    return icon_meta if isinstance(icon_meta, dict) else {}


class ApplicationArgsForwardingModel(BaseModel):
    project_id: int = Field(..., exclude=True)
    user_id: int = Field(..., exclude=True)

    @model_validator(mode='before')
    @classmethod
    def args_forwarding(cls, values):
        project_id = values.get('project_id')
        user_id = values.get('user_id')

        if version := values.get('version'):
            version['project_id'] = project_id
            version['user_id'] = user_id

        if version_details := values.get('version_details'):
            version_details['project_id'] = project_id
            version_details['user_id'] = user_id

        if versions := values.get('versions'):
            for version in versions:
                version['project_id'] = project_id
                version['user_id'] = user_id

        return values


class ApplicationBaseModel(BaseModel):
    name: str = Field(min_length=1)
    description: Optional[str] = None
    owner_id: int
    shared_id: Optional[int] = None
    shared_owner_id: Optional[int] = None
    versions: Optional[List[ApplicationVersionBaseModel]] = None
    webhook_secret: Optional[SecretString] = None
    meta: Optional[dict] = None

    model_config = ConfigDict(from_attributes=True)


class ApplicationDetailModel(ApplicationBaseModel):
    id: int
    versions: List[ApplicationVersionListModel]
    version_details: Optional[ApplicationVersionDetailModel] = None
    created_at: datetime
    is_pinned: bool = False

    def check_is_pinned(self, project_id: int):
        try:
            self.is_pinned = rpc_tools.RpcMixin().rpc.timeout(2).social_is_pinned(
                project_id=project_id, entity='application', entity_id=self.id
            )
        except Empty:
            self.is_pinned = False
        return self


class ApplicationExportModel(ApplicationBaseModel, ApplicationArgsForwardingModel):
    id: int
    import_uuid: str = None
    versions: List[ApplicationExportVersionDetailModel]
    created_at: datetime
    owner_id: int = Field(..., exclude=True)
    shared_id: Optional[int] = Field(None, exclude=True)
    shared_owner_id: Optional[int] = Field(None, exclude=True)
    webhook_secret: Optional[SecretString] = Field(None, exclude=True)

    @model_validator(mode='after')
    def validate_repeatable_uuid(self):
        hash_ = hash((self.__class__.__name__, self.id, self.owner_id, self.name))
        self.import_uuid = str(uuid.UUID(int=abs(hash_)))
        return self

    model_config = ConfigDict(from_attributes=False)


class ApplicationDetailLikesModel(ApplicationDetailModel):
    likes: int = 0
    is_liked: bool = False

    def get_likes(self, project_id: int) -> None:
        try:
            likes_data = rpc_tools.RpcMixin().rpc.timeout(2).social_get_likes(
                project_id=project_id, entity='application', entity_id=self.id
            )
            self.likes = likes_data['total']
        except Empty:
            self.likes = 0

    def check_is_liked(self, project_id: int) -> None:
        try:
            self.is_liked = rpc_tools.RpcMixin().rpc.timeout(2).social_is_liked(
                project_id=project_id, entity='application', entity_id=self.id
            )
        except Empty:
            self.is_liked = False


def determine_application_status(version_statuses: Set[PublishStatus]) -> PublishStatus:
    status_priority = (
        PublishStatus.rejected,
        PublishStatus.on_moderation,
        PublishStatus.published,
        PublishStatus.embedded,
        PublishStatus.draft,
    )

    for status in status_priority:
        if status in version_statuses:
            return status


class ApplicationListModel(BaseModel):
    id: int
    name: str
    description: Optional[str] = None
    owner_id: int
    created_at: datetime
    versions: List[ApplicationVersionListModel] = Field(..., exclude=True)
    author_ids: set[int] = Field(default_factory=set, exclude=True)
    authors: List[AuthorBaseModel] = Field(default_factory=list)
    tags: Optional[TagBaseModel] = None
    status: Optional[PublishStatus] = None
    is_forked: bool = False
    icon_meta: Optional[dict] = {}
    meta: Optional[dict] = {}
    agent_type: Optional[AgentTypes] = None
    has_interrupt: bool = False
    has_swarm: bool = False
    # Nesting depth of the default version; only filled when the list is asked for it
    # (`include_nesting_tiers`), so the UI can disable agents that are too deep to add.
    agent_subtree_tiers: Optional[int] = None
    max_agent_nesting_tiers: Optional[int] = None
    is_pinned: bool = False
    folder_id: Optional[int] = None
    folder_name: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)

    @model_validator(mode='after')
    def parse_versions_data(self):
        tags = dict()
        version_statuses = set()

        for version in self.versions:
            for tag in version.tags:
                tags[tag.name] = tag
            self.author_ids.add(version.author_id)
            version_statuses.add(version.status)

        self.tags = list(tags.values())
        self.status = determine_application_status(version_statuses)
        return self

    def set_authors(self, user_map: dict) -> None:
        self.authors = [
            AuthorBaseModel(**user_map[author_id]) for author_id in self.author_ids if author_id in user_map
        ]

    @field_validator('description')
    @classmethod
    def truncate_long_description(cls, value: Optional[str]) -> Optional[str]:
        if value:
            return value[:ENTITY_DESCRIPTION_LEN_LIMITATION_4_LIST_API]
        return value

    @model_validator(mode='after')
    def set_is_forked(self) -> 'ApplicationListModel':
        for v in self.versions:
            meta = v.meta or {}
            if 'parent_entity_id' in meta and 'parent_project_id' in meta:
                self.is_forked = True
                break
        return self

    @model_validator(mode='after')
    def set_meta(self) -> 'ApplicationListModel':
        # Merge the forked version's lineage keys into the application meta
        # instead of replacing it — replacing would drop application-level keys
        # like default_version_id, which consumers use to resolve the version.
        for v in self.versions:
            meta = v.meta or {}
            if 'parent_entity_id' in meta and 'parent_project_id' in meta:
                self.meta = {
                    **(self.meta or {}),
                    'parent_entity_id': meta['parent_entity_id'],
                    'parent_project_id': meta['parent_project_id'],
                    **({'parent_version_id': meta['parent_version_id']}
                       if meta.get('parent_version_id') is not None else {}),
                }
                return self
        return self

    @model_validator(mode='after')
    def check_has_interrupt(self) -> 'ApplicationListModel':
        """
        Check if the agent has interrupts or subgraphs in its instructions.
        Returns True if interrupts or subgraphs are found, False otherwise.
        """
        versions = self.versions
        if not versions:
            return self

        # Check the latest version first, then fallback to any version
        latest_version = None
        for version in versions:
            if version.name == 'latest':
                latest_version = version
                break

        selected_version = latest_version or versions[-1]

        # Only pipeline agents can have interrupts/subgraphs; skip the YAML parse
        # for every other agent type (the dominant case in list responses).
        if selected_version.agent_type != AgentTypes.pipeline.value:
            return self

        instructions = selected_version.instructions
        if not instructions:
            return self

        # Cheap pre-filter: if none of the keywords we look for appear anywhere
        # in the raw text, parsing the YAML cannot produce a positive match.
        if ('interrupt_' not in instructions
                and 'pipeline' not in instructions
                and 'subgraph' not in instructions):
            return self

        try:
            pipeline_yaml_object = yaml.safe_load(instructions)

            if not isinstance(pipeline_yaml_object, dict):
                return self

            # Check for interrupt keys
            if [yaml_node for key, yaml_node in pipeline_yaml_object.items() if 'interrupt_' in key and yaml_node]:
                self.has_interrupt = True
                return self

            # Check for subgraphs or pipelines in nodes
            nodes = pipeline_yaml_object.get('nodes', [])
            for yaml_node in nodes:
                if yaml_node.get('type') is None:
                    raise ValidationError(f'In pipeline with ID={self.id}, missing type in node: {yaml_node}')
                if yaml_node['type'] == 'pipeline' or yaml_node['type'] == 'subgraph':
                    self.has_interrupt = True
                    return self

        except (yaml.YAMLError, AttributeError, TypeError):
            # log.debug(f"Error parsing instructions for interrupt check: {e}")
            pass

        return self

    @model_validator(mode='after')
    def check_has_swarm(self) -> 'ApplicationListModel':
        """True only when EVERY version has swarm mode enabled in internal_tools (issue #7736).

        Swarm agents can't be used as tools, but an agent that still has a version without swarm
        mode can, so it stays selectable. Flag it only when no version is left to bind.
        """
        self.has_swarm = bool(self.versions) and all(
            'swarm' in ((v.meta or {}).get('internal_tools') or []) for v in self.versions
        )
        return self

    @model_validator(mode='after')
    def set_icon_meta(self) -> 'ApplicationListModel':
        versions = self.versions
        if not versions:
            return self

        default_version_id = (self.meta or {}).get('default_version_id')
        selected_version = (
            next((v for v in versions if v.id == default_version_id), None)
            or next((v for v in versions if v.status == PublishStatus.published), None)
            or min(versions, key=lambda version: version.created_at)
        )
        self.icon_meta = version_icon_meta(selected_version)

        return self

    @model_validator(mode='after')
    def set_agent_type(self) -> 'ApplicationListModel':
        # we expect that all versions have the same agent type
        versions = self.versions
        if versions:
            self.agent_type = versions[0].agent_type
        return self


class MultipleApplicationListModel(BaseModel):
    applications: List[ApplicationListModel]

    @model_validator(mode='after')
    def parse_authors_data(self):
        if not self.applications:
            return self

        all_authors = set()
        for i in self.applications:
            all_authors.update(i.author_ids)

        if not all_authors:
            return self

        users = get_authors_data(list(all_authors))

        user_map = {i['id']: i for i in users}

        for i in self.applications:
            i.set_authors(user_map)

        return self

        return self


class ApplicationUpdateModel(ApplicationArgsForwardingModel):
    name: Optional[str] = Field(None, min_length=1, max_length=32)
    description: Optional[str] = None
    version: Optional[ApplicationVersionFullUpdateModel] = None
    webhook_secret: Optional[SecretString] = None


class ApplicationMcpUpdateModel(BaseModel):
    """The agent's own fields. A version is not taken here: its full-replace defaults would blank what a model omits."""
    name: Optional[str] = Field(None, min_length=1, max_length=32)
    description: Optional[str] = None


class ApplicationCreateModel(ApplicationBaseModel, ApplicationArgsForwardingModel):
    model_config = ConfigDict(
        from_attributes=True,
        json_schema_extra={
            "examples": [
                {
                    "summary": "Create classic agent",
                    "value": {
                        "name": "Code Reviewer",
                        "owner_id": 42,
                        "versions": [{
                            "name": "base",
                            "agent_type": "openai",
                            "llm_settings": {"model_name": "gpt-5-mini", "temperature": 0.2},
                            "instructions": "You are a senior code review engineer."
                        }]
                    }
                },
                {
                    "summary": "Create pipeline",
                    "value": {
                        "name": "CI Pipeline",
                        "owner_id": 42,
                        "versions": [{
                            "name": "base",
                            "agent_type": "pipeline",
                            "llm_settings": {"model_name": "gpt-5-mini"},
                            "instructions": "nodes:\n  - id: start\n    type: llm\nedges:\n  - from: start\n    to: END"
                        }]
                    }
                }
            ]
        }
    )

    name: Optional[str] = Field(None, min_length=1, max_length=32)
    versions: List[ApplicationVersionBaseCreateModel]

    @field_validator('versions', mode='before')
    @classmethod
    def check_only_latest_version(cls, value: Optional[List[dict]], info):
        assert len(value) == 1, 'Only 1 version can be created'
        return value


class ApplicationImportModel(ApplicationBaseModel, ApplicationArgsForwardingModel):
    versions: Optional[List[ApplicationVersionForkCreateModel]] = None


class PublishedApplicationVersionListModel(ApplicationVersionListModel):
    author: Optional[AuthorBaseModel] = None

    @model_validator(mode='after')
    def add_author_data(self, info: ValidationInfo) -> 'PublishedApplicationVersionListModel':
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


class PublishedApplicationDetailModel(ApplicationDetailLikesModel):
    versions: List[PublishedApplicationVersionListModel]

    @field_validator('versions')
    @classmethod
    def check_versions(cls, value: list) -> list:
        return [version for version in value if version.status in (
            PublishStatus.published, PublishStatus.embedded,
        )]


class PublishedApplicationListModel(ApplicationListModel):
    likes: Optional[int] = None
    is_liked: Optional[bool] = None
    trending_likes: Optional[int] = None

    model_config = ConfigDict(from_attributes=True)

    @model_validator(mode='after')
    def set_icon_meta_from_published_version(self) -> 'PublishedApplicationListModel':
        published_version = next(
            (v for v in self.versions if v.status == PublishStatus.published), None
        )
        if published_version:
            self.icon_meta = version_icon_meta(published_version)
        return self

    @field_validator('is_liked')
    @classmethod
    def is_liked_field(cls, v):
        if v is None:
            return False
        return v

    @field_validator('likes')
    @classmethod
    def likes_field(cls, v):
        if v is None:
            return 0
        return v


class MultiplePublishedApplicationListModel(MultipleApplicationListModel):
    applications: List[PublishedApplicationListModel]


class ApplicationRelationModel(BaseModel):
    # Parent agent fields (the agent receiving the sub-agent)
    # Aliased as entity_* for MCP to avoid collision with path params (which are the child/sub-agent)
    application_id: int = Field(..., alias='entity_id', description=(
        'Parent agent id: the agent whose Tools receive the sub-agent or pipeline (not the one being added)'))
    version_id: int = Field(..., alias='entity_version_id', description=(
        'Version id of the parent agent (entity_id) whose Tools receive the sub-agent or pipeline'))
    has_relation: bool

    class Config:
        populate_by_name = True  # Allow both field name and alias
