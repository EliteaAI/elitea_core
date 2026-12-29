import re
import uuid
from contextlib import contextmanager
from datetime import datetime
from typing import Annotated, List, Optional, Tuple, Literal

from pydantic import ConfigDict, TypeAdapter, ValidationError

from sqlalchemy import func, or_, asc, desc, text
from sqlalchemy.orm import selectinload

from pylon.core.tools import log
from tools import db, auth, serialize, rpc_tools, this, context

from .authors import get_authors_data
from .utils import set_columns_as_attrs, get_public_project_id, parse_ids_filter
from .like_utils import add_likes, add_my_liked, add_trending_likes, get_like_model
from .folder_access import APPLICATION_ENTITY_TYPES, READ_ONLY_ERROR, folder_exclusion_clause, resolve_entities_access
from .skill_run_settings import portable_run_settings
from .skill_file_store import delete_contents
from .skill_frontmatter import (
    FRONTMATTER_META_KEY,
    argument_hint_payload,
    carried_invocation_flags,
    extract_non_elitea_frontmatter,
    invocation_flags,
)
from ..models.skill import Skill, SkillVersion, EntitySkillMapping, SkillVersionFile
from ..models.all import Tag, ApplicationVersion, Application
from ..models.enums.all import SkillEntityTypes, PublishStatus, AgentTypes
from ..models.enums.events import ApplicationEvents
from ..models.pd.skill import (
    SkillCreateModel,
    SkillDetailModel,
    SkillUpdateModel,
    SkillImportResultModel,
    AgentsWithSkillItemModel,
)
from ..models.pd.skill_version import (
    SkillVersionCreateModel,
    SkillVersionUpdateModel,
    SkillVersionDetailModel,
)
from ..models.pd.skill_run_settings import dump_run_settings


DEFAULT_MAX_SKILLS_PER_AGENT = 50
DEFAULT_MAX_INVOKED_SKILLS_PER_TURN = 5
DEFAULT_MAX_INSTRUCTIONS_LENGTH = 50000
DEFAULT_MAX_PACKAGE_SIZE_MB = 30
DEFAULT_MAX_FILE_SIZE_MB = 10
DEFAULT_MAX_PACKAGE_FILES = 500
SKILL_FILE_WRITE_LOCK = "SELECT pg_advisory_xact_lock_shared(hashtext('skill-files'), :project_id)"
SKILL_FILE_DELETE_LOCK = "SELECT pg_try_advisory_xact_lock(hashtext('skill-files'), :project_id)"


def _skill_limit(key: str, default: int) -> int:
    # A bad admin value must never take attach or chat down, so it falls back to the default.
    try:
        value = int((this.descriptor.config.get('skills') or {}).get(key, default))
    except Exception:  # pylint: disable=W0703
        return default
    return value if value >= 1 else default


def get_max_skills_per_agent() -> int:
    return _skill_limit('max_skills_per_agent', DEFAULT_MAX_SKILLS_PER_AGENT)


def get_max_invoked_skills_per_turn() -> int:
    return _skill_limit('max_invoked_skills_per_turn', DEFAULT_MAX_INVOKED_SKILLS_PER_TURN)


def get_max_instructions_length() -> int:
    return _skill_limit('max_instructions_length', DEFAULT_MAX_INSTRUCTIONS_LENGTH)


def get_max_package_bytes() -> int:
    """Admin cap on the bundled files of one skill version, in bytes."""
    return _skill_limit('max_package_size_mb', DEFAULT_MAX_PACKAGE_SIZE_MB) * 1024 * 1024


def get_max_file_bytes() -> int:
    """Admin cap on one bundled file, in bytes."""
    return _skill_limit('max_file_size_mb', DEFAULT_MAX_FILE_SIZE_MB) * 1024 * 1024


def get_max_package_files() -> int:
    """Admin cap on the number of bundled files of one skill version."""
    return _skill_limit('max_package_files', DEFAULT_MAX_PACKAGE_FILES)


_SKILL_SORT_WHITELIST = frozenset({'created_at', 'name', 'id'})


class SkillError(Exception):
    """Base class for all skill domain errors.

    Each subclass carries ``http_status`` — the HTTP status the v2 API boundary
    returns for it. The API catches ``SkillError`` and returns
    ``{'error': str(exc)}, exc.http_status``; non-HTTP callers (e.g. the RPC
    layer) let it propagate and ignore ``http_status``. Defaults to 400;
    subclasses override it. An unexpected, non-``SkillError`` error is never
    caught at the boundary and correctly propagates to a 500.
    """
    http_status = 400


class SkillNotFoundError(SkillError):
    http_status = 404

    def __init__(self, skill_id: int):
        super().__init__(f"Skill with id {skill_id} not found")
        self.skill_id = skill_id


class SkillVersionNotFoundError(SkillError):
    http_status = 404

    def __init__(self, skill_id: int, version_id: int = None, version_name: str = None):
        if version_id:
            msg = f"Skill version with id {version_id} not found for skill {skill_id}"
        else:
            msg = f"Skill version '{version_name}' not found for skill {skill_id}"
        super().__init__(msg)
        self.skill_id = skill_id
        self.version_id = version_id
        self.version_name = version_name


class SkillVersionInUseError(SkillError):
    http_status = 409

    def __init__(self, version_id: int, usage_count: int):
        super().__init__(
            f"Skill version {version_id} is attached to {usage_count} agent(s). "
            "Detach it from all agents before deleting."
        )
        self.version_id = version_id
        self.usage_count = usage_count


class SkillVersionPublishedError(SkillError):
    """Raised when deleting a version that is still published or embedded."""
    http_status = 409

    def __init__(self, version_id: int):
        super().__init__('Cannot delete a published version. Unpublish it first.')
        self.version_id = version_id


class SkillPublishedError(SkillError):
    """Raised when deleting a skill that still has a published or embedded version."""
    http_status = 409

    def __init__(self, skill_id: int):
        super().__init__('Cannot delete a skill with published versions. Unpublish them first.')
        self.skill_id = skill_id


class SkillUsedByPublishedAgentsError(SkillError):
    """Raised when deleting a skill that published or embedded agent versions still use."""
    http_status = 409

    def __init__(self, skill_id: int, agent_versions: List[str]):
        super().__init__(
            f"Cannot delete a skill used by published agent versions: {', '.join(agent_versions)}. "
            "Unpublish them first."
        )
        self.skill_id = skill_id
        self.agent_versions = agent_versions


class SkillLimitExceededError(SkillError):
    http_status = 400

    def __init__(self, entity_version_id: int, current_count: int, max_allowed: int):
        super().__init__(
            f"Agent version {entity_version_id} already has {current_count} skills attached. "
            f"Maximum allowed is {max_allowed}."
        )
        self.entity_version_id = entity_version_id
        self.current_count = current_count
        self.max_allowed = max_allowed


class SkillInvocationLimitError(SkillError):
    http_status = 400
    code = 'SKILL_INVOCATION_LIMIT'

    def __init__(self, count: int, max_allowed: int):
        super().__init__(
            f"This message references {count} skills with ~skill-name. "
            f"Maximum allowed is {max_allowed} per message."
        )
        self.count = count
        self.max_allowed = max_allowed

    def refusal(self) -> dict:
        return {'code': self.code, 'error': str(self)}


class SkillInstructionsTooLongError(SkillError):
    http_status = 400

    def __init__(self, length: int, max_allowed: int):
        super().__init__(
            f"Skill instructions are {length} characters long. "
            f"Maximum allowed is {max_allowed} characters."
        )
        self.length = length
        self.max_allowed = max_allowed


class SkillSpecViolationError(SkillError):
    """Raised when a new or changed value breaks the Agent Skills spec."""
    http_status = 400


def clean_stored_frontmatter(meta: Optional[dict]) -> Optional[dict]:
    """Validate the frontmatter a version stores and drop the keys ELITEA owns, so export never repeats them."""
    if not meta or FRONTMATTER_META_KEY not in meta:
        return meta
    frontmatter = meta[FRONTMATTER_META_KEY] or {}
    if not isinstance(frontmatter, dict):
        raise SkillSpecViolationError(f'"meta.{FRONTMATTER_META_KEY}" must be a mapping')
    try:
        passthrough = extract_non_elitea_frontmatter(frontmatter)
    except ValueError as exc:
        raise SkillSpecViolationError(str(exc)) from exc
    return {**meta, FRONTMATTER_META_KEY: passthrough}


def validate_instructions_length(instructions: str) -> None:
    max_allowed = get_max_instructions_length()
    if len(instructions) > max_allowed:
        raise SkillInstructionsTooLongError(len(instructions), max_allowed)


class SkillFileError(SkillError):
    """A bundled-file request the version cannot honour; the message names the cause."""


class SkillFileNotFoundError(SkillError):
    http_status = 404

    def __init__(self, version_id: int, path: str):
        super().__init__(f"File '{path}' not found in skill version {version_id}")


class SkillAlreadyAttachedError(SkillError):
    http_status = 409

    def __init__(self, skill_id: int, entity_version_id: int):
        super().__init__(
            f"Skill {skill_id} is already attached to agent version {entity_version_id}"
        )
        self.skill_id = skill_id
        self.entity_version_id = entity_version_id


class SkillNotAttachedError(SkillError):
    """Raised when detaching a skill that has no mapping to the agent version."""
    http_status = 404

    def __init__(self, skill_id: int, entity_version_id: int):
        super().__init__(
            f"Skill {skill_id} is not attached to agent version {entity_version_id}"
        )
        self.skill_id = skill_id
        self.entity_version_id = entity_version_id


class SkillVersionConflictError(SkillError):
    """Raised when a version name already exists for the skill (create/rename clash)."""
    http_status = 409

    def __init__(self, skill_id: int, version_name: str):
        super().__init__(
            f'Version name "{version_name}" already exists for skill {skill_id}'
        )
        self.skill_id = skill_id
        self.version_name = version_name


class SkillVersionNotUpdatableError(SkillError):
    """Raised for forbidden version mutations (update published/embedded, rename 'base', delete only/base version)."""
    http_status = 400

    def __init__(self, message: str, version_id: int = None):
        super().__init__(message)
        self.version_id = version_id


class SkillTagMismatchError(SkillError):
    """Raised when a caller-supplied tag id doesn't resolve to the given tag name (#6410)."""
    http_status = 400

    def __init__(self, tag_id: int, tag_name: str):
        super().__init__(
            f"Tag id {tag_id} does not match name '{tag_name}': "
            "either the id doesn't exist or it belongs to a different tag"
        )
        self.tag_id = tag_id
        self.tag_name = tag_name


class AgentVersionNotUpdatableError(SkillError):
    """Raised when attaching/detaching a skill on a published or embedded agent version."""
    http_status = 409

    def __init__(self, entity_version_id: int, status: str):
        super().__init__(
            f'Agent version {entity_version_id} is {status} and can not be updated'
        )
        self.entity_version_id = entity_version_id
        self.status = status


class AgentVersionNotFoundError(SkillError):
    """Raised when a skill mapping references an agent version that does not exist."""
    http_status = 404

    def __init__(self, entity_version_id: int):
        super().__init__(f'Agent version {entity_version_id} not found')
        self.entity_version_id = entity_version_id


@contextmanager
def _skill_session(session, project_id):
    """Yield a usable session. Own commit/rollback/close ONLY when we created it.

    Caller-passed session: flush (so IDs populate) but never commit/rollback/close —
    the caller owns the transaction; exceptions propagate untouched.
    Owned session (created here via ``closing(...)``): commit on success, rollback
    on error, and close on exit (the closing() context manager closes).
    """
    if session is not None:
        yield session
        session.flush()
        return
    with db.get_session(project_id) as owned:   # closing(...) → close on exit
        try:
            yield owned
            owned.commit()
        except Exception:
            owned.rollback()
            raise


def list_skills(
    project_id: int,
    limit: int = 10,
    offset: int = 0,
    sort_by: str = 'created_at',
    sort_order: Literal['asc', 'desc'] = 'desc',
    filters: Optional[list] = None,
    session=None,
) -> Tuple[int, List[Skill]]:
    """
    List skills with pagination and sorting.

    Args:
        project_id: Project ID for database session
        limit: Maximum number of results
        offset: Number of results to skip
        sort_by: Field to sort by (created_at, name)
        sort_order: Sort direction (asc, desc)
        filters: SQLAlchemy filter conditions
        session: Database session (optional, creates one if not provided)

    Returns:
        Tuple of (total_count, list_of_skills)
    """
    if filters is None:
        filters = []

    with _skill_session(session, project_id) as s:
        # Count query
        count_query = s.query(func.count(Skill.id))
        if filters:
            count_query = count_query.filter(*filters)
        total = count_query.scalar() or 0

        if total == 0:
            return 0, []

        # Main query with eager loading
        query = s.query(Skill).options(
            selectinload(Skill.versions).selectinload(SkillVersion.tags)
        )

        if filters:
            query = query.filter(*filters)

        # Add pin status (project-wide) so pinned skills surface first and each
        # row carries `is_pinned`/`pin_updated_at` — mirrors application_utils.
        add_pins_with_priority = rpc_tools.RpcMixin().rpc.timeout(2).social_add_pins_with_priority()
        query, extra_columns = add_pins_with_priority(
            original_query=query,
            project_id=project_id,
            entity=Skill,
        )

        # Sorting: pinned first (is_pinned DESC, pin_updated_at DESC), then the
        # user's sort, then id. The query now ends with the is_pinned and
        # pin_updated_at columns added above.
        if sort_by not in _SKILL_SORT_WHITELIST:
            sort_by = 'created_at'
        sort_fn = asc if sort_order == 'asc' else desc
        query = query.order_by(
            desc(query.column_descriptions[-2]['expr']),  # is_pinned column
            desc(query.column_descriptions[-1]['expr']),  # pin_updated_at column
            sort_fn(getattr(Skill, sort_by, Skill.created_at)),
            asc(Skill.id),
        )

        # Pagination
        if limit:
            query = query.limit(limit)
        if offset:
            query = query.offset(offset)

        # With extra columns the query yields Row tuples; map them back onto
        # each Skill instance so `is_pinned`/`pin_updated_at` are serializable.
        skills = list(set_columns_as_attrs(query.all(), extra_columns))
        return total, skills


def list_skills_api(
    project_id: int,
    tags: str | list | None = None,
    author_id: int | None = None,
    q: str | None = None,
    statuses: str | list | None = None,
    limit: int = 10,
    offset: int = 0,
    sort_by: str = 'created_at',
    sort_order: Literal['asc', 'desc'] = 'desc',
    ids: str | list | None = None,
    session=None,
) -> dict:
    """
    List skills with filtering and pagination for API use.

    Args:
        project_id: Project ID
        tags: Tag IDs to filter by (comma-separated string or list)
        author_id: Filter by author ID
        q: Search query for name/description
        statuses: Version statuses to filter by (comma-separated string or list)
        limit: Maximum results
        offset: Results to skip
        sort_by: Sort field
        sort_order: Sort direction
        ids: Skill IDs to filter by (comma-separated string or list, max 100). Used for folder contents.
        session: Database session

    Returns:
        Dictionary with 'total' and 'skills' keys
    """
    filters = []

    # Filter by specific IDs (used for folder contents)
    parsed_ids = parse_ids_filter(ids)
    if parsed_ids:
        filters.append(Skill.id.in_(parsed_ids))
        # Auto-adjust limit to match requested IDs count
        limit = max(limit, len(parsed_ids))

    # Author filter
    if author_id:
        filters.append(
            Skill.versions.any(SkillVersion.author_id == author_id)
        )

    # Tag filter
    if tags:
        if isinstance(tags, str):
            tags = [int(tag) for tag in tags.split(',')]
        for tag_id in tags:
            filters.append(
                Skill.versions.any(
                    SkillVersion.tags.any(Tag.id == tag_id)
                )
            )

    # Search filter
    if q:
        filters.append(
            or_(
                Skill.name.ilike(f"%{q}%"),
                Skill.description.ilike(f"%{q}%")
            )
        )

    # Status filter; unknown values are dropped so a bad status can't error
    # the whole request against the enum-typed column
    if statuses:
        if isinstance(statuses, str):
            statuses = statuses.split(',')
        known_statuses = {s.value for s in PublishStatus}
        statuses = [s for s in statuses if s in known_statuses]
        if statuses:
            filters.append(
                Skill.versions.any(SkillVersion.status.in_(statuses))
            )

    # Folder-level permissions (#6524): filter before count/pagination
    folder_filter = folder_exclusion_clause(project_id, 'skill', Skill.id)
    if folder_filter is not None:
        filters.append(folder_filter)

    total, skills = list_skills(
        project_id=project_id,
        limit=limit,
        offset=offset,
        sort_by=sort_by,
        sort_order=sort_order,
        filters=filters,
        session=session,
    )

    return {
        'total': total,
        'skills': skills,
    }


def list_public_skills_api(
    project_id: int,
    q: str | None = None,
    tags: str | list | None = None,
    category: str | None = None,
    my_liked: bool = False,
    trend_start_period: str | None = None,
    trend_end_period: str | None = None,
    limit: int = 10,
    offset: int = 0,
    sort_by: str = 'created_at',
    sort_order: Literal['asc', 'desc'] = 'desc',
    session=None,
) -> dict:
    filters = [
        Skill.versions.any(SkillVersion.status == PublishStatus.published),
    ]

    if tags:
        if isinstance(tags, str):
            tags = [int(tag) for tag in tags.split(',')]
        for tag_id in tags:
            filters.append(
                Skill.versions.any(SkillVersion.tags.any(Tag.id == tag_id))
            )

    if category:
        filters.append(
            Skill.versions.any(
                SkillVersion.tags.any(Tag.name == category)
            )
        )

    if q:
        filters.append(
            or_(
                Skill.name.ilike(f"%{q}%"),
                Skill.description.ilike(f"%{q}%"),
            )
        )

    trend_period = None
    if trend_start_period:
        if isinstance(trend_start_period, str):
            trend_start_period = datetime.strptime(trend_start_period, "%Y-%m-%dT%H:%M:%S")
        if not trend_end_period:
            trend_end_period = datetime.utcnow()
        if isinstance(trend_end_period, str):
            trend_end_period = datetime.strptime(trend_end_period, "%Y-%m-%dT%H:%M:%S")
        trend_period = (trend_start_period, trend_end_period)

    with _skill_session(session, project_id) as s:
        count_query = s.query(func.count(Skill.id)).filter(*filters)
        if trend_period:
            Like = get_like_model()
            trend_ids = (
                s.query(Like.entity_id)
                .filter(
                    Like.entity == Skill.likes_entity_name,
                    Like.project_id == project_id,
                    Like.created_at.between(*trend_period),
                )
                .distinct()
                .subquery()
            )
            count_query = count_query.filter(Skill.id.in_(trend_ids.select()))
        if my_liked:
            Like = get_like_model()
            user_id = auth.current_user().get('id')
            my_liked_ids = (
                s.query(Like.entity_id)
                .filter(
                    Like.entity == Skill.likes_entity_name,
                    Like.project_id == project_id,
                    Like.user_id == user_id,
                )
                .distinct()
                .subquery()
            )
            count_query = count_query.filter(Skill.id.in_(my_liked_ids.select()))
        total = count_query.scalar() or 0
        if total == 0:
            return {'total': 0, 'rows': []}

        like_model = get_like_model()
        extra_columns: List[str] = []

        query = s.query(Skill).options(
            selectinload(Skill.versions).selectinload(SkillVersion.tags)
        )

        sort_by_likes = sort_by == 'likes'
        query, cols = add_likes(
            original_query=query,
            project_id=project_id,
            entity=Skill,
            sort_by_likes=sort_by_likes,
            sort_order=sort_order,
            like_model=like_model,
        )
        extra_columns.extend(cols)

        if trend_period:
            query, cols = add_trending_likes(
                original_query=query,
                project_id=project_id,
                trend_period=trend_period,
                filter_results=True,
                entity=Skill,
                like_model=like_model,
            )
            extra_columns.extend(cols)

        query, cols = add_my_liked(
            original_query=query,
            project_id=project_id,
            filter_results=my_liked,
            entity=Skill,
            like_model=like_model,
        )
        extra_columns.extend(cols)

        # Project-wide pin priority (pinned skills surface first), same as list_skills.
        add_pins_with_priority = rpc_tools.RpcMixin().rpc.timeout(2).social_add_pins_with_priority()
        query, pin_cols = add_pins_with_priority(
            original_query=query,
            project_id=project_id,
            entity=Skill,
        )
        extra_columns.extend(pin_cols)

        query = query.filter(*filters)

        if sort_by not in _SKILL_SORT_WHITELIST:
            sort_by = 'created_at'
        if not sort_by_likes:
            sort_fn = asc if sort_order == 'asc' else desc
            query = query.order_by(
                desc(query.column_descriptions[-2]['expr']),  # is_pinned
                desc(query.column_descriptions[-1]['expr']),  # pin_updated_at
                sort_fn(getattr(Skill, sort_by, Skill.created_at)),
                asc(Skill.id),
            )

        if limit:
            query = query.limit(limit)
        if offset:
            query = query.offset(offset)

        skills = list(set_columns_as_attrs(query.all(), extra_columns))
        return {'total': total, 'rows': skills}


def get_agents_with_skill(
    project_id: int,
    public_skill_id: int,
) -> List[AgentsWithSkillItemModel]:
    public_project_id = get_public_project_id()
    with db.with_project_schema_session(project_id) as s:
        # All local skills forked from this public skill (any version).
        # parent_project_id scoping is required: cross-project forks stamp the
        # same bare keys with source-project ids, and per-schema sequences
        # overlap numerically.
        local_skill_ids = [
            row[0]
            for row in s.query(SkillVersion.skill_id)
            .filter(
                SkillVersion.meta['parent_project_id'].astext == str(public_project_id),
                SkillVersion.meta['parent_entity_id'].astext == str(public_skill_id),
            )
            .distinct()
            .all()
        ]
        if not local_skill_ids:
            return []

        # Agent versions mapped to any of those local skills.
        entity_version_ids = [
            row[0]
            for row in s.query(EntitySkillMapping.entity_version_id)
            .filter(
                EntitySkillMapping.skill_id.in_(local_skill_ids),
                EntitySkillMapping.entity_type == SkillEntityTypes.agent,
            )
            .distinct()
            .all()
        ]
        if not entity_version_ids:
            return []

        rows = (
            s.query(
                Application.id,
                Application.name,
                ApplicationVersion.id,
                Application.meta,
            )
            .join(ApplicationVersion, ApplicationVersion.application_id == Application.id)
            .filter(ApplicationVersion.id.in_(entity_version_ids))
            .all()
        )

        result: List[AgentsWithSkillItemModel] = []
        for app_id, app_name, version_id, app_meta in rows:
            icon_meta = (app_meta or {}).get('icon_meta')
            result.append(AgentsWithSkillItemModel(
                application_id=app_id,
                name=app_name,
                entity_version_id=version_id,
                icon_meta=icon_meta,
            ))
        return result


def attach_public_skill_to_agents(
    project_id: int,
    public_skill_id: int,
    public_version_id: int,
    agent_version_ids: List[int],
    entity_type: str = SkillEntityTypes.agent,
    session=None,
) -> List[dict]:
    from .skill_export_import import build_skill_fork_payload  # avoid import cycle

    agent_version_ids = list(dict.fromkeys(agent_version_ids or []))
    if not agent_version_ids:
        return []

    author_id = auth.current_user().get('id')
    public_project_id = get_public_project_id()

    with _skill_session(session, project_id) as s:
        # (0) Ownership: resolve every id to a CLASSIC agent version in THIS project.
        owned_rows = (
            s.query(ApplicationVersion.id, ApplicationVersion.application_id)
            .join(Application, ApplicationVersion.application_id == Application.id)
            .filter(
                ApplicationVersion.id.in_(agent_version_ids),
                ApplicationVersion.agent_type != AgentTypes.pipeline.value,
            )
            .all()
        )
        access = resolve_entities_access(project_id, APPLICATION_ENTITY_TYPES, list({row[1] for row in owned_rows}))
        # an agent in a hidden folder answers as a missing one
        owned = {row[0]: access.get(row[1]) for row in owned_rows if access.get(row[1]) != 'no_access'}
        refused = {}
        for vid in agent_version_ids:
            if vid not in owned:
                refused[vid] = {'agent_version_id': vid, 'ok': False, 'http_status': 404, 'error': 'agent not found'}
            elif owned[vid] == 'read_only':
                refused[vid] = {'agent_version_id': vid, 'ok': False, 'http_status': 403, 'error': READ_ONLY_ERROR}
        if len(refused) == len(agent_version_ids):
            return list(refused.values())  # before the fork below, which would leave a skill attached to nothing

        # (1) Resolve-or-fork ONCE: reuse an existing local copy of exactly this
        # public (skill, version); else fork it in. Copies of one public version pile
        # up and each can carry the lineage on several version rows, and their owners
        # may edit them apart, so the pick is ordered rather than left to Postgres.
        # Attaching needs write access to the skill, as in PATCH skill, so a copy in a
        # hidden or read-only folder is passed over.
        copies = (
            s.query(SkillVersion.skill_id, SkillVersion.id)
            .filter(
                SkillVersion.meta['parent_project_id'].astext == str(public_project_id),
                SkillVersion.meta['parent_entity_id'].astext == str(public_skill_id),
                SkillVersion.meta['parent_version_id'].astext == str(public_version_id),
            )
            .order_by(SkillVersion.skill_id, SkillVersion.id)
            .all()
        )
        restricted = resolve_entities_access(project_id, 'skill', list({row[0] for row in copies}))
        local = next((row for row in copies if row[0] not in restricted), None)
        if local:
            local_skill_id, local_version_id = local[0], local[1]
        else:
            payload = build_skill_fork_payload(
                public_project_id, public_skill_id, public_version_id,
            )
            if payload is None:
                return [
                    {'agent_version_id': vid, 'ok': False, 'http_status': 404,
                     'error': 'public skill or version not found'}
                    for vid in agent_version_ids
                ]

            # Stamp lineage on the version before import (build_skill_fork_payload does
            # NOT stamp — fork.py does that in its endpoint loop).
            version_payload = payload['versions'][0]
            version_meta = version_payload.get('meta') or {}
            version_meta.update({
                'parent_entity_id': public_skill_id,
                'parent_project_id': public_project_id,
                'parent_version_id': public_version_id,
                'parent_author_id': version_payload.get('author_id'),
            })
            version_payload['meta'] = version_meta

            # Override the default import_uuid (which is version-INDEPENDENT and would
            # collide across two published versions of the same skill) with a
            # version-SPECIFIC seed, so each published version forks to its own copy.
            payload['import_uuid'] = str(uuid.uuid5(
                uuid.NAMESPACE_OID,
                f"public_skill_attach:{public_project_id}:{public_skill_id}:{public_version_id}",
            ))

            # Call import_wizard directly on the module (as the /fork endpoint does),
            # NOT via the RPC bus: an in-request synchronous RPC round-trip to the same
            # process deadlocks the worker while the outer session is held open.
            #
            # Two-transaction ownership: import_wizard commits the forked skill in its
            # OWN transaction, independent of the caller's outer session. If the
            # per-agent loop below (or the endpoint's session.commit()) then fails, the
            # fork persists with no mapping — an orphan local skill. This is
            # self-healing: the resolve-or-fork lookup above reuses that orphan on the
            # next attach of the same (skill, version), so no cleanup is required.
            result, _errors = this.module.import_wizard(
                [payload], project_id, author_id, skill_instructions_already_saved=True,
                force_new_skills=bool(copies),  # else the import reuses the restricted copy
            )
            imported = (result.get('skills') or [])
            if not imported:
                return [
                    {'agent_version_id': vid, 'ok': False, 'http_status': 400,
                     'error': 'skill fork failed'}
                    for vid in agent_version_ids
                ]
            local_skill_id = imported[0]['id']
            # import_wizard pops 'versions' from the public result — re-fetch the
            # created base version id directly.
            base_version = (
                s.query(SkillVersion.id)
                .filter(
                    SkillVersion.skill_id == local_skill_id,
                    SkillVersion.name == 'base',
                )
                .first()
            )
            if not base_version:
                base_version = (
                    s.query(SkillVersion.id)
                    .filter(SkillVersion.skill_id == local_skill_id)
                    .order_by(SkillVersion.created_at.asc())
                    .first()
                )
            local_version_id = base_version[0] if base_version else None

        # (2) Lineage-dedup: an agent version is already-attached if ANY lineage copy
        # of the public skill is mapped to it.
        lineage_skill_ids = [
            row[0]
            for row in s.query(SkillVersion.skill_id)
            .filter(
                SkillVersion.meta['parent_project_id'].astext == str(public_project_id),
                SkillVersion.meta['parent_entity_id'].astext == str(public_skill_id),
            )
            .distinct()
            .all()
        ]
        already_attached = {
            row[0]
            for row in s.query(EntitySkillMapping.entity_version_id)
            .filter(
                EntitySkillMapping.entity_version_id.in_(agent_version_ids),
                EntitySkillMapping.entity_type == entity_type,
                EntitySkillMapping.skill_id.in_(lineage_skill_ids or [0]),
            )
            .all()
        }

        results: List[dict] = []
        for vid in agent_version_ids:
            if vid in refused:
                results.append(refused[vid])
                continue
            if vid in already_attached:
                results.append({'agent_version_id': vid, 'ok': False,
                                'http_status': 409, 'error': 'already attached'})
                continue
            if not local_version_id:
                results.append({'agent_version_id': vid, 'ok': False,
                                'http_status': 400, 'error': 'skill fork failed'})
                continue
            # SAVEPOINT per agent: _skill_session only flushes (never rolls back), so
            # one mid-batch IntegrityError would PendingRollbackError the whole commit.
            # A nested savepoint isolates each failure to its own agent.
            try:
                with s.begin_nested():
                    attach_skill_to_agent(
                        project_id=project_id,
                        entity_version_id=vid,
                        skill_id=local_skill_id,
                        skill_version_id=local_version_id,
                        entity_type=entity_type,
                        session=s,
                    )
                results.append({'agent_version_id': vid, 'ok': True})
            except SkillLimitExceededError:
                results.append({'agent_version_id': vid, 'ok': False,
                                'http_status': 400, 'error': 'limit'})
            except SkillAlreadyAttachedError:
                results.append({'agent_version_id': vid, 'ok': False,
                                'http_status': 409, 'error': 'already attached'})
            except AgentVersionNotUpdatableError:
                # 400, not this error's own 409: the dialog reads 409 alone as
                # "already attached" and reports it as a benign no-op, which would
                # tell the user the skill was added when it was refused.
                results.append({'agent_version_id': vid, 'ok': False,
                                'http_status': 400, 'error': 'published'})
        return results


def get_skill_details(
    project_id: int,
    skill_id: int,
    version_name: str = None,
    version_id: int = None,
    session=None,
) -> dict:
    """
    Get detailed skill information with optional version details.

    Args:
        project_id: Project ID
        skill_id: Skill ID
        version_name: Optional version name to include details for
        version_id: Optional version ID to include details for
        session: Database session

    Returns:
        Dictionary with 'data' key containing skill details, or None if not found
    """
    with _skill_session(session, project_id) as s:
        skill = s.query(Skill).filter(
            Skill.id == skill_id
        ).options(
            selectinload(Skill.versions).selectinload(SkillVersion.tags)
        ).first()

        if not skill:
            return {'data': None}

        all_author_ids = {v.author_id for v in skill.versions if v.author_id}
        authors_map = {}
        if all_author_ids:
            authors_data = get_authors_data(list(all_author_ids))
            authors_map = {a['id']: a for a in authors_data}

        result = SkillDetailModel.model_validate(skill, context={'authors_map': authors_map})

        # Get specific version details
        version = None
        if version_id:
            version = next(
                (v for v in skill.versions if v.id == version_id),
                None
            )
        elif version_name:
            version = next(
                (v for v in skill.versions if v.name == version_name),
                None
            )
        else:
            version = skill.get_default_version()

        if version is None and skill.versions:
            version = min(skill.versions, key=lambda version_item: version_item.created_at)

        if version:
            result.version_details = SkillVersionDetailModel.model_validate(version)

        result.check_is_pinned(project_id)

        return {'data': serialize(result)}


def create_skill(
    skill_data: SkillCreateModel,
    session,
    project_id: int,
    instructions_already_saved: bool = False,
) -> Skill:
    """Create a new skill with its initial version."""
    if not instructions_already_saved:
        for version_data in skill_data.versions:
            validate_instructions_length(version_data.instructions)

    # Create skill
    skill = Skill(
        name=skill_data.name,
        description=skill_data.description,
        owner_id=skill_data.owner_id,
        author_id=skill_data.versions[0].author_id if skill_data.versions else auth.current_user().get('id'),
        meta=skill_data.meta or {},
    )
    session.add(skill)
    session.flush()

    # Create initial version
    first_created_version_id = None
    for version_data in skill_data.versions:
        version = SkillVersion(
            skill_id=skill.id,
            name=version_data.name,
            instructions=version_data.instructions,
            author_id=version_data.author_id or skill.author_id,
            meta=version_data.meta or {},
            run_settings=dump_run_settings(version_data.run_settings),
        )
        session.add(version)
        session.flush()
        if first_created_version_id is None:
            first_created_version_id = version.id

        # Handle tags
        if version_data.tags:
            _apply_tags_to_version(session, version, version_data.tags)

    if first_created_version_id is not None:
        skill.meta = {
            **(skill.meta or {}),
            'default_version_id': first_created_version_id,
        }
    session.flush()
    return skill


def _build_authors_map(skill: Skill) -> dict:
    all_author_ids = {v.author_id for v in skill.versions if v.author_id}
    if not all_author_ids:
        return {}
    authors_data = get_authors_data(list(all_author_ids))
    return {a['id']: a for a in authors_data}


def build_skill_detail(skill: Skill) -> SkillDetailModel:
    """Build a SkillDetailModel with version_details from a refreshed skill."""
    authors_map = _build_authors_map(skill)
    result = SkillDetailModel.model_validate(skill, context={'authors_map': authors_map})
    if skill.versions:
        selected = skill.get_default_version() or min(skill.versions, key=lambda version_item: version_item.created_at)
        result.version_details = SkillVersionDetailModel.model_validate(
            selected, context={'authors_map': authors_map}
        )
    return result


def update_skill(
    project_id: int,
    skill_id: int,
    update_data: SkillUpdateModel,
    session=None,
) -> dict:
    """Update skill metadata and optionally version content."""

    with _skill_session(session, project_id) as s:
        skill = s.query(Skill).filter(
            Skill.id == skill_id
        ).options(
            selectinload(Skill.versions)
        ).first()

        if not skill:
            raise SkillNotFoundError(skill_id)

        chip_before = participant_chip(skill)
        version = None
        if update_data.version:
            if update_data.version.id is not None:
                version = next(
                    (v for v in skill.versions if v.id == update_data.version.id),
                    None,
                )
                if not version:
                    raise SkillVersionNotFoundError(skill_id, version_id=update_data.version.id)
            else:
                version = skill.get_default_version()
            if version:
                _ensure_version_updatable(version)
                _ensure_version_renamable(s, skill_id, version, update_data.version.name)

        # Update skill metadata
        if update_data.name is not None:
            skill.name = update_data.name
        if update_data.description is not None:
            skill.description = update_data.description
        if update_data.meta is not None:
            skill.meta = {**(skill.meta or {}), **update_data.meta}

        if version:
            _update_version_fields(s, version, update_data.version)

        chip_after = participant_chip(skill)
        authors_map = _build_authors_map(skill)
        result = serialize(SkillDetailModel.model_validate(skill, context={'authors_map': authors_map}))

    if chip_after != chip_before:
        fire_skill_updated(project_id, skill_id, chip_after)
    context.event_manager.fire_event(ApplicationEvents.skill_saved.value, {'id': skill_id, 'owner_id': project_id})
    return result


def participant_chip(skill) -> dict:
    default_version = skill.get_default_version()
    return {
        'name': skill.name,
        'icon_meta': ((default_version.meta or {}) if default_version else {}).get('icon_meta') or {},
    }


def fire_skill_updated(project_id: int, skill_id: int, chip: dict) -> None:
    context.event_manager.fire_event(
        ApplicationEvents.skill_updated.value,
        {'id': skill_id, 'owner_id': project_id, 'data': chip},
    )


def delete_skill(
    project_id: int,
    skill_id: int,
    session=None,
) -> dict:
    """Delete a skill and all its versions (cascades to agent attachments)."""
    with _skill_session(session, project_id) as s:
        skill = s.query(Skill).filter(
            Skill.id == skill_id
        ).first()

        if not skill:
            raise SkillNotFoundError(skill_id)

        # Mirror the version-level guard: a wholesale delete would otherwise
        # strand the catalog entry with no source version left to unpublish.
        published_version = s.query(SkillVersion.id).filter(
            SkillVersion.skill_id == skill_id,
            SkillVersion.status.in_((PublishStatus.published, PublishStatus.embedded)),
        ).first()
        if published_version:
            raise SkillPublishedError(skill_id)

        validate_skill_not_used_by_published_agents(s, skill_id)

        skill_name = skill.name
        released_hashes = list_version_file_hashes(s, [version.id for version in skill.versions])

        s.query(EntitySkillMapping).filter(
            EntitySkillMapping.skill_id == skill_id
        ).delete(synchronize_session=False)

        s.delete(skill)

    release_unreferenced_contents(project_id, released_hashes)
    context.event_manager.fire_event(
        ApplicationEvents.skill_deleted.value,
        {'id': skill_id, 'name': skill_name, 'project_id': project_id, 'owner_id': project_id}
    )
    return None


def validate_skill_not_used_by_published_agents(session, skill_id: int) -> None:
    """Refuse a skill delete that would change a published or embedded agent version."""
    locked_agent_versions = (
        session.query(Application.name, ApplicationVersion.name)
        .join(ApplicationVersion, ApplicationVersion.application_id == Application.id)
        .join(EntitySkillMapping, EntitySkillMapping.entity_version_id == ApplicationVersion.id)
        .filter(
            EntitySkillMapping.skill_id == skill_id,
            EntitySkillMapping.entity_type == SkillEntityTypes.agent,
            ApplicationVersion.status.in_((PublishStatus.published, PublishStatus.embedded)),
        )
        .order_by(Application.name, ApplicationVersion.name)
        .all()
    )
    if locked_agent_versions:
        raise SkillUsedByPublishedAgentsError(
            skill_id,
            [f'{agent_name} ({version_name})' for agent_name, version_name in locked_agent_versions],
        )


def published_agent_skill_ids(session) -> set:
    """Ids of the skills that published or embedded agent versions use, whose delete is refused."""
    return {
        row[0] for row in session.query(EntitySkillMapping.skill_id)
        .join(ApplicationVersion, ApplicationVersion.id == EntitySkillMapping.entity_version_id)
        .filter(
            EntitySkillMapping.entity_type == SkillEntityTypes.agent,
            ApplicationVersion.status.in_((PublishStatus.published, PublishStatus.embedded)),
        )
        .distinct()
        .all()
    }


def create_skill_version(
    project_id: int,
    skill_id: int,
    version_data: SkillVersionCreateModel,
    session=None,
    instructions_already_saved: bool = False,
) -> dict:
    """Create a new version for an existing skill."""
    if not instructions_already_saved:
        validate_instructions_length(version_data.instructions)

    with _skill_session(session, project_id) as s:
        # Verify skill exists
        skill = s.query(Skill).filter(Skill.id == skill_id).first()
        if not skill:
            raise SkillNotFoundError(skill_id)

        existing_version = s.query(SkillVersion.id).filter(
            SkillVersion.skill_id == skill_id,
            SkillVersion.name == version_data.name,
        ).first()
        if existing_version:
            raise SkillVersionConflictError(skill_id, version_data.name)

        # Create version
        version = SkillVersion(
            skill_id=skill_id,
            name=version_data.name,
            instructions=version_data.instructions,
            author_id=version_data.author_id or auth.current_user().get('id'),
            meta=version_data.meta or {},
            run_settings=dump_run_settings(version_data.run_settings),
        )
        s.add(version)
        s.flush()

        # Handle tags
        if version_data.tags:
            _apply_tags_to_version(s, version, version_data.tags)

        if version_data.files_from_version_id is not None:
            source_version = s.query(SkillVersion.id).filter(
                SkillVersion.skill_id == skill_id,
                SkillVersion.id == version_data.files_from_version_id,
            ).first()
            if not source_version:
                raise SkillVersionNotFoundError(skill_id, version_id=version_data.files_from_version_id)
            hold_skill_file_deletes(s, project_id)
            copy_version_files(s, source_version.id, version.id)

        return serialize(SkillVersionDetailModel.model_validate(version))


def update_skill_version(
    project_id: int,
    skill_id: int,
    version_id: int,
    update_data: SkillVersionUpdateModel,
    session=None,
) -> dict:
    """Update an existing skill version."""
    with _skill_session(session, project_id) as s:
        version = s.query(SkillVersion).filter(
            SkillVersion.id == version_id,
            SkillVersion.skill_id == skill_id,
        ).options(
            selectinload(SkillVersion.tags)
        ).first()

        if not version:
            raise SkillVersionNotFoundError(skill_id, version_id=version_id)

        _ensure_version_updatable(version)
        _ensure_version_renamable(s, skill_id, version, update_data.name)

        skill = s.query(Skill).filter(Skill.id == skill_id).first()
        chip_before = participant_chip(skill)
        _update_version_fields(s, version, update_data)
        chip_after = participant_chip(skill)
        result = serialize(SkillVersionDetailModel.model_validate(version))

    if chip_after != chip_before:
        fire_skill_updated(project_id, skill_id, chip_after)
    return result


def delete_skill_version(
    project_id: int,
    skill_id: int,
    version_id: int,
    session=None,
) -> dict:
    """Delete a skill version (validates not in use by agents)."""

    with _skill_session(session, project_id) as s:
        version = s.query(SkillVersion).filter(
            SkillVersion.id == version_id,
            SkillVersion.skill_id == skill_id,
        ).first()

        if not version:
            raise SkillVersionNotFoundError(skill_id, version_id=version_id)

        remaining_versions = s.query(SkillVersion).filter(
            SkillVersion.skill_id == skill_id,
            SkillVersion.id != version_id,
        ).all()

        if not remaining_versions:
            raise SkillVersionNotUpdatableError(
                'Cannot delete the only version of a skill. Delete the skill instead.',
                version_id=version_id,
            )

        # Block deletion of published or embedded versions
        if version.status in (PublishStatus.published, PublishStatus.embedded):
            raise SkillVersionPublishedError(version_id)

        # Check if version is in use by any agents
        usage_count = s.query(EntitySkillMapping).filter(
            EntitySkillMapping.skill_version_id == version_id
        ).count()

        if usage_count > 0:
            raise SkillVersionInUseError(version_id, usage_count)

        released_hashes = list_version_file_hashes(s, [version_id])
        s.delete(version)
        _repoint_default_version(s, skill_id, version_id, remaining_versions)

    release_unreferenced_contents(project_id, released_hashes)
    return None


def _repoint_default_version(session, skill_id: int, deleted_version_id: int, remaining_versions):
    """Move ``meta['default_version_id']`` off a version that has just been deleted.

    Chooses the same successor GET would compute (models/pd/skill.py set_version_ids),
    so the stored pointer and the reported one agree.
    """
    skill = session.query(Skill).filter(Skill.id == skill_id).first()
    if skill is None or (skill.meta or {}).get('default_version_id') != deleted_version_id:
        return

    successor = (
        next((v for v in remaining_versions if v.name == 'base'), None)
        or min(remaining_versions, key=lambda version: version.created_at)
    )
    skill.meta = {**(skill.meta or {}), 'default_version_id': successor.id}


def copy_version_files(session, source_version_id: int, target_version_id: int) -> int:
    """Give the target version the source version's file rows; same project, so the content is shared by hash."""
    source_files = session.query(SkillVersionFile).filter(
        SkillVersionFile.skill_version_id == source_version_id,
    ).all()
    for source_file in source_files:
        session.add(SkillVersionFile(
            skill_version_id=target_version_id,
            path=source_file.path,
            size=source_file.size,
            sha256=source_file.sha256,
            content_type=source_file.content_type,
            is_text=source_file.is_text,
        ))
    session.flush()
    return len(source_files)


def list_version_file_hashes(session, version_ids) -> set:
    """The content hashes the given versions' files point at."""
    if not version_ids:
        return set()
    return {
        sha256 for (sha256,) in session.query(SkillVersionFile.sha256).filter(
            SkillVersionFile.skill_version_id.in_(list(version_ids)),
        ).all()
    }


def hold_skill_file_deletes(session, project_id: int) -> None:
    """Keep the project's skill file deletes off until this transaction ends, so an object it reuses or a row it
    adds is never deleted from under it."""
    session.execute(text(SKILL_FILE_WRITE_LOCK), {'project_id': project_id})


def claim_skill_file_deletes(session, project_id: int) -> bool:
    """Whether no transaction is adding skill file rows to the project; if none is, new ones wait until this
    transaction ends."""
    return bool(session.execute(text(SKILL_FILE_DELETE_LOCK), {'project_id': project_id}).scalar())


def release_unreferenced_contents(project_id: int, hashes) -> list:
    """Delete from the project's bucket those of ``hashes`` that no committed file row of the project lists,
    leaving them to the sweep while another transaction is adding file rows."""
    candidates = set(hashes or ())
    if not candidates:
        return []
    with db.get_session(project_id) as s:
        if not claim_skill_file_deletes(s, project_id):
            log.info('skill files: %s object(s) of project %s left to the sweep', len(candidates), project_id)
            return []
        referenced = {
            sha256 for (sha256,) in s.query(SkillVersionFile.sha256).filter(
                SkillVersionFile.sha256.in_(sorted(candidates)),
            ).all()
        }
        released = sorted(candidates - referenced)
        if not released:
            return []
        try:
            delete_contents(project_id, released)
        except Exception:  # pylint: disable=W0703
            log.exception('skill files: could not release %s object(s) of project %s', len(released), project_id)
            return []
    return released


def get_skill_version_by_id(
    project_id: int,
    skill_id: int,
    version_id: int,
    session=None,
) -> Optional[SkillVersion]:
    """Get a skill version by its numeric id."""
    with _skill_session(session, project_id) as s:
        return s.query(SkillVersion).filter(
            SkillVersion.skill_id == skill_id,
            SkillVersion.id == version_id,
        ).first()


def _source_lineage(versions: list) -> Optional[tuple]:
    """Extract (parent_project_id, parent_entity_id) from a forked skill's version
    meta. Returns None for a plain (non-fork) import so dedup is skipped."""
    for v in versions:
        meta = v.get('meta') or {}
        src_project = meta.get('parent_project_id')
        src_entity = meta.get('parent_entity_id')
        if src_project is not None and src_entity is not None:
            return src_project, src_entity
    return None


def _find_forked_skill(session, project_id: int, source: tuple) -> Optional[Skill]:
    """Find a skill in this project already forked from the same source skill,
    matched on the (parent_project_id, parent_entity_id) lineage its versions carry.

    Ordered because a project can hold several forks of one source: what an
    unordered query returns drifts as Postgres rewrites rows.
    """
    src_project, src_entity = source
    return (
        session.query(Skill)
        .join(SkillVersion, SkillVersion.skill_id == Skill.id)
        .filter(
            Skill.owner_id == project_id,
            SkillVersion.meta['parent_project_id'].astext == str(src_project),
            SkillVersion.meta['parent_entity_id'].astext == str(src_entity),
        )
        .order_by(Skill.id)
        .first()
    )


def _query_forked_versions(session, project_id: int, source: tuple, parent_version_ids: list) -> list:
    """(skill_id, version_id, parent_version_id) of this project's versions forked from these source versions."""
    src_project, src_entity = source
    parent_version_id = SkillVersion.meta['parent_version_id'].astext
    return (
        session.query(SkillVersion.skill_id, SkillVersion.id, parent_version_id)
        .join(Skill, Skill.id == SkillVersion.skill_id)
        .filter(
            Skill.owner_id == project_id,
            SkillVersion.meta['parent_project_id'].astext == str(src_project),
            SkillVersion.meta['parent_entity_id'].astext == str(src_entity),
            parent_version_id.in_(set(parent_version_ids)),
        )
        .order_by(SkillVersion.skill_id, SkillVersion.id)
        .all()
    )


def _find_fork_holding_every_version(
    rows: list, versions: list, parent_version_ids: list,
) -> Optional[SkillImportResultModel]:
    """The first fork holding a copy of every source version, keyed by the imported versions' names.

    Only those names: the agent's reference to a name the fork lacks then falls back to the 'base' copy of the same
    source version, never to a version of the fork's own that the fork happens to share a name with.
    """
    held = {}
    for skill_id, version_id, parent_version_id in rows:
        held.setdefault(skill_id, {}).setdefault(parent_version_id, version_id)
    for skill_id, by_parent in held.items():
        if all(parent in by_parent for parent in parent_version_ids):
            return SkillImportResultModel(
                id=skill_id,
                versions={
                    v.get('name', 'base'): by_parent[parent] for v, parent in zip(versions, parent_version_ids)
                },
                reused=True,
            )
    return None


def _find_reusable_fork(session, project_id: int, source: tuple, versions: list) -> Optional[SkillImportResultModel]:
    """An existing fork of the same source to attach instead of a new copy (#7636).

    A fork lacking one of the source versions is not reused: the attach would fall back to another version's
    instructions and files without telling anyone. Versions carrying no source version id predate that stamp, so
    their fork is matched on lineage alone, as before.
    """
    parent_version_ids = [(v.get('meta') or {}).get('parent_version_id') for v in versions]
    if None in parent_version_ids:
        existing = _find_forked_skill(session, project_id, source)
        if existing is None:
            return None
        return SkillImportResultModel(
            id=existing.id, versions={v.name: v.id for v in existing.versions}, reused=True,
        )
    parent_version_ids = [str(parent) for parent in parent_version_ids]
    rows = _query_forked_versions(session, project_id, source, parent_version_ids)
    return _find_fork_holding_every_version(rows, versions, parent_version_ids)


def _field_error_message(field: str, error: dict) -> str:
    """The skill editor's wording for one pydantic error of a skill field."""
    if error['type'] == 'string_too_long':
        return f"{field.capitalize()} must be at most {error['ctx']['max_length']} characters"
    if error['type'] == 'value_error':
        return error['msg'].removeprefix('Value error, ')
    return f"{field.capitalize()}: {error['msg']}"


def validate_new_skill_fields(name, description) -> None:
    """Raise the error creating a skill would raise for this name or description, before anything is stored."""
    for field, value in (('name', name), ('description', description)):
        info = SkillCreateModel.model_fields[field]
        adapter = TypeAdapter(Annotated[info.annotation, *info.metadata], config=ConfigDict(title=field))
        try:
            adapter.validate_python(value)
        except ValidationError as exc:
            raise ValueError(_field_error_message(field, exc.errors()[0])) from exc


def import_skill(
    project_id: int,
    name: str,
    description: str,
    versions: list,
    author_id: int,
    *,
    force_new: bool = False,
    instructions_already_saved: bool = False,
    session=None,
) -> SkillImportResultModel:
    """Create a skill in ``project_id``, reusing an existing fork of the same source
    when there is one.

    ``force_new`` suppresses that reuse: a fork the user asked for must yield an
    independent entity the way agents do, while resolve-or-fork callers depend on it.
    """
    if not versions:
        raise ValueError(f"Skill '{name}' has no versions to import")

    source = None if force_new else _source_lineage(versions)
    if source:
        with _skill_session(session, project_id) as s:
            reused = _find_reusable_fork(s, project_id, source, versions)
            if reused:
                return reused

    payloads = [
        {
            'name': v.get('name', 'base'),
            'instructions': v.get('instructions', ''),
            'author_id': v.get('author_id', author_id),
            'tags': v.get('tags') or None,
            'meta': v.get('meta') or None,
            'run_settings': portable_run_settings(project_id, v.get('run_settings')),
        }
        for v in versions
    ]

    with _skill_session(session, project_id) as s:
        # New skill: create_skill enforces exactly one version, so create with the
        # first and append the rest — all in this one transaction.
        skill_model = SkillCreateModel.model_validate({
            'name': name,
            'description': description or name,
            'owner_id': project_id,
            'project_id': project_id,
            'user_id': author_id,
            'versions': payloads[:1],
            'meta': None,
        })
        skill = create_skill(skill_model, s, project_id, instructions_already_saved=instructions_already_saved)
        version_map = {v.name: v.id for v in skill.versions}
        for vp in payloads[1:]:
            detail = create_skill_version(
                project_id=project_id,
                skill_id=skill.id,
                version_data=SkillVersionCreateModel.model_validate(vp),
                session=s,
                instructions_already_saved=instructions_already_saved,
            )
            version_map[vp['name']] = detail['id']
        return SkillImportResultModel(id=skill.id, versions=version_map, reused=False)


def validate_agent_skill_limit(
    session,
    entity_version_id: int,
    entity_type: str = SkillEntityTypes.agent,
) -> bool:
    current_count = session.query(EntitySkillMapping).filter(
        EntitySkillMapping.entity_version_id == entity_version_id,
        EntitySkillMapping.entity_type == entity_type,
    ).count()

    max_allowed = get_max_skills_per_agent()
    if current_count >= max_allowed:
        raise SkillLimitExceededError(entity_version_id, current_count, max_allowed)

    return True


def attach_skill_to_public_copy(
    project_id: int,
    entity_version_id: int,
    skill_id: int,
    skill_version_id: int,
    entity_type: str = SkillEntityTypes.agent,
    session=None,
) -> dict:
    """Attach a skill to the public copy that a publish run just created.

    That copy is already published or embedded. The guard that stops a user
    editing a public version would therefore reject the publish run itself.
    The attach cap is skipped too: the copy must carry every skill of its
    source, even after an admin lowered the limit below the source's count.
    """
    with _skill_session(session, project_id) as s:
        return _create_skill_mapping(
            s, entity_version_id, skill_id, skill_version_id, entity_type,
            enforce_limit=False,
        )


def _require_updatable_agent_version(session, entity_version_id: int) -> None:
    """Reject a mapping change against a missing, published or embedded agent version.

    EntitySkillMapping.entity_version_id carries no foreign key, so a missing row
    would otherwise be written as a mapping onto an agent version that never existed.
    """
    agent_version = session.query(ApplicationVersion).filter(
        ApplicationVersion.id == entity_version_id
    ).first()
    if not agent_version:
        raise AgentVersionNotFoundError(entity_version_id)
    if agent_version.status in (PublishStatus.published, PublishStatus.embedded):
        raise AgentVersionNotUpdatableError(entity_version_id, agent_version.status)


def attach_skill_to_agent(
    project_id: int,
    entity_version_id: int,
    skill_id: int,
    skill_version_id: int,
    entity_type: str = SkillEntityTypes.agent,
    session=None,
) -> dict:
    """Attach a skill to an agent version."""

    with _skill_session(session, project_id) as s:
        _require_updatable_agent_version(s, entity_version_id)

        return _create_skill_mapping(
            s, entity_version_id, skill_id, skill_version_id, entity_type,
        )


def _create_skill_mapping(
    s,
    entity_version_id: int,
    skill_id: int,
    skill_version_id: int,
    entity_type: str,
    enforce_limit: bool = True,
) -> dict:
    if enforce_limit:
        validate_agent_skill_limit(s, entity_version_id, entity_type)

    skill = s.query(Skill).filter(Skill.id == skill_id).first()
    if not skill:
        raise SkillNotFoundError(skill_id)

    version = s.query(SkillVersion).filter(
        SkillVersion.id == skill_version_id,
        SkillVersion.skill_id == skill_id,
    ).first()
    if not version:
        raise SkillVersionNotFoundError(skill_id, version_id=skill_version_id)

    # The database unique constraint still guards a rare race between the
    # check above and the insert below.
    existing_mapping = s.query(EntitySkillMapping.id).filter(
        EntitySkillMapping.entity_version_id == entity_version_id,
        EntitySkillMapping.entity_type == entity_type,
        EntitySkillMapping.skill_id == skill_id,
    ).first()
    if existing_mapping:
        raise SkillAlreadyAttachedError(skill_id, entity_version_id)

    mapping = EntitySkillMapping(
        entity_version_id=entity_version_id,
        entity_type=entity_type,
        skill_id=skill_id,
        skill_version_id=skill_version_id,
    )
    s.add(mapping)

    return {
        'skill_id': skill_id,
        'skill_version_id': skill_version_id,
        'skill_name': skill.name,
        'version_name': version.name,
    }


def detach_skill_from_agent(
    project_id: int,
    entity_version_id: int,
    skill_id: int,
    entity_type: str = SkillEntityTypes.agent,
    session=None,
) -> dict:
    """Detach a skill from an agent version."""
    with _skill_session(session, project_id) as s:
        _require_updatable_agent_version(s, entity_version_id)

        mapping = s.query(EntitySkillMapping).filter(
            EntitySkillMapping.entity_version_id == entity_version_id,
            EntitySkillMapping.entity_type == entity_type,
            EntitySkillMapping.skill_id == skill_id,
        ).first()

        if not mapping:
            raise SkillNotAttachedError(skill_id, entity_version_id)

        s.delete(mapping)
        return None


class SkillVersionDeletedError(SkillError):
    """Raised at chat predict time when an attached skill's selected version is gone."""
    http_status = 400

    def __init__(self, skill_id: int, skill_version_id: int, skill_name: str = None):
        label = f"'{skill_name}'" if skill_name else f"id={skill_id}"
        super().__init__(
            f"Attached skill {label} references a deleted version "
            f"(skill_version_id={skill_version_id}). Re-attach the skill with a "
            "valid version before chatting."
        )
        self.skill_id = skill_id
        self.skill_version_id = skill_version_id
        self.skill_name = skill_name


def detach_skills_for_entity_versions(session, entity_version_ids, entity_type: str = None) -> int:
    """Delete skill mappings for the given entity version ids (no-op if empty)."""
    ids = [vid for vid in (entity_version_ids or []) if vid is not None]
    if not ids:
        return 0
    query = session.query(EntitySkillMapping).filter(
        EntitySkillMapping.entity_version_id.in_(ids)
    )
    if entity_type is not None:
        query = query.filter(EntitySkillMapping.entity_type == entity_type)
    return query.delete(synchronize_session=False)


def copy_skill_mappings(
    session,
    source_version_id,
    target_version_id: int,
    application_id: int,
) -> int:
    """Copy every EntitySkillMapping from one application version to another, verbatim.

    Used when a new agent version is created via "Save As Version" so the attached
    skills (and their selected skill versions) carry over to the new version.

    The copy is intentionally verbatim:
    - No cap re-check — the source set was accepted when it was attached, so a
      source at or above the current limit copies all of its rows.
    - Deleted/soft-deleted skill_version rows are preserved as-is — the INSERT reuses
      the same skill_version_id FK the source references, so there is no IntegrityError;
      the source set is already valid.
    - Every entity_type is copied (no 'agent' hardcode) so this stays correct if
      pipeline skills ever ship.

    Non-raising on any input: a bad/foreign/equal source id is silently a no-op
    (returns 0), never an error — so a broad caller try/except cannot newly 500.

    Returns the number of mappings copied.
    """
    # Coerce + guard the client-influenced source id to a no-op on bad input.
    try:
        source_version_id = int(source_version_id)
    except (TypeError, ValueError):
        return 0

    if not source_version_id or source_version_id == target_version_id:
        return 0

    # Same-application guard: the mapping table has no application column, so verify
    # the source version belongs to THIS application before copying. This blocks any
    # cross-application / cross-tenant copy.
    source_version = session.query(ApplicationVersion).filter(
        ApplicationVersion.id == source_version_id,
        ApplicationVersion.application_id == application_id,
    ).one_or_none()
    if source_version is None:
        return 0

    mappings = session.query(EntitySkillMapping).filter(
        EntitySkillMapping.entity_version_id == source_version_id,
    ).all()

    count = 0
    for m in mappings:
        session.add(EntitySkillMapping(
            entity_version_id=target_version_id,
            entity_type=m.entity_type,
            skill_id=m.skill_id,
            skill_version_id=m.skill_version_id,
        ))
        count += 1
    session.flush()
    return count


def validate_agent_skills(skills: List[dict]) -> None:
    """Validate the resolved attached-skills list for the chat payload"""
    for skill in skills or []:
        instructions = skill.get('instructions')
        if instructions is None or not instructions.strip():
            raise SkillVersionDeletedError(
                skill_id=skill.get('skill_id'),
                skill_version_id=skill.get('skill_version_id'),
                skill_name=skill.get('name'),
            )


def get_available_skills_for_agent(
    project_id: int,
    entity_version_id: int,
    entity_type: str = SkillEntityTypes.agent,
    session=None,
) -> List[dict]:
    with _skill_session(session, project_id) as s:
        agent_version = s.query(ApplicationVersion).filter(
            ApplicationVersion.id == entity_version_id
        ).first()
        if not agent_version:
            raise AgentVersionNotFoundError(entity_version_id)

        mappings = s.query(EntitySkillMapping).filter(
            EntitySkillMapping.entity_version_id == entity_version_id,
            EntitySkillMapping.entity_type == entity_type,
        ).all()

        skills = []
        for mapping in mappings:
            skill = mapping.skill
            version = mapping.skill_version

            if skill:
                skills.append({
                    'name': skill.name,
                    'description': skill.description,
                    'skill_id': skill.id,
                    'version_id': mapping.skill_version_id,
                    'version_name': version.name if version else 'unknown',
                    'version_missing': version is None,
                    'icon_meta': (version.meta or {}).get('icon_meta') if version else None,
                    **(invocation_flags(version.meta) if version else {}),
                    **(argument_hint_payload(version.meta) if version else {}),
                })

        return skills


_NAME_BOUNDARY_CHARS = re.compile(r'[0-9A-Za-z\-]')
ARGUMENTS_PLACEHOLDER = re.compile(r'(?<!\\)\$ARGUMENTS(?![\[\w])')
ARGUMENTS_LINE = 'ARGUMENTS: '
_TAG_OPENING = re.compile(r'<(?=[/A-Za-z!?])')
_SHELL_LINE_MARKERS = re.compile(r'^([ \t]*)(```!|!`)', re.MULTILINE)


def escape_skill_argument(text: str) -> str:
    """User text made inert inside the skill block: it can neither open a tag nor start a shell line."""
    text = _TAG_OPENING.sub('&lt;', text)
    return _SHELL_LINE_MARKERS.sub(lambda match: f'{match.group(1)}{match.group(2)[:-1]} {match.group(2)[-1]}', text)


def fill_skill_arguments(instructions: str, argument: str) -> str:
    """The body with the escaped argument in place of every $ARGUMENTS, or on a final ARGUMENTS: line when it has none."""
    if ARGUMENTS_PLACEHOLDER.search(instructions):
        return ARGUMENTS_PLACEHOLDER.sub(lambda _match: argument, instructions)
    if not argument:
        return instructions
    return f'{instructions.rstrip()}\n\n{ARGUMENTS_LINE}{argument}'


JINJA_RAW_OPEN = '{% raw %}'
JINJA_RAW_CLOSE = '{% endraw %}'


def consume_recipient_skill_argument(message_content, name: str, other_names: List[str]) -> Tuple[object, Optional[str]]:
    """The message with a leading ``~name`` of the answering skill de-sigiled, and the escaped text after it, or None."""
    if isinstance(message_content, str):
        return _consume_leading_own_mention(message_content, name, other_names)
    if not isinstance(message_content, list):
        return message_content, None
    for index, block in enumerate(message_content):
        if isinstance(block, dict) and block.get('type') == 'text' and isinstance(block.get('text'), str):
            cleaned, argument = _consume_leading_own_mention(block['text'], name, other_names)
            if argument is None:
                return message_content, None
            rebuilt = list(message_content)
            rebuilt[index] = {**block, 'text': cleaned}
            return rebuilt, argument
    return message_content, None


def _consume_leading_own_mention(text: str, name: str, other_names: List[str]) -> Tuple[str, Optional[str]]:
    if not text or not name or '~' not in text:
        return text, None
    spans = _find_skill_mention_spans(text, [name, *other_names])
    if not spans or spans[0][2].lower() != name.lower():
        return text, None
    argument = _leading_argument(text, spans)
    if argument is None:
        return text, None
    start, end, canonical = spans[0]
    return f'{text[:start]}{canonical}{text[end:]}', escape_skill_argument(argument)


def fill_recipient_instructions(instructions: str, argument: str) -> Tuple[str, str]:
    """The answering skill's body with the argument filled, and the exact text placed in it, inert for the SDK's Jinja2 pass."""
    filled = fill_skill_arguments(instructions, argument)
    if not argument or '{{' not in filled:
        return filled, argument
    inert = f"{JINJA_RAW_OPEN}{argument.replace('{%', '{ %')}{JINJA_RAW_CLOSE}"
    return fill_skill_arguments(instructions, inert), inert


SKILL_ARGUMENT_KEY = 'skill_argument'


def apply_recipient_skill_argument(result: dict, mention_source, other_names: list) -> None:
    """Fill the answering skill's own $ARGUMENTS from a leading ~name in the message, or in the message being resumed."""
    source = mention_source if mention_source is not None else result.get('user_input')
    cleaned, argument = consume_recipient_skill_argument(source, result.get('entity_name') or '', other_names)
    if argument is None:
        return
    if mention_source is None:
        result['user_input'] = cleaned
    version_details = result.get('version_details') or {}
    version_details['instructions'], placed = fill_recipient_instructions(version_details.get('instructions') or '', argument)
    result['version_details'] = version_details
    if placed:
        result[SKILL_ARGUMENT_KEY] = placed


def _leading_argument(text: str, spans: List[Tuple[int, int, str]]) -> Optional[str]:
    """The text after a message-leading mention up to the next mention, or None when the message does not start with one."""
    start, end, _name = spans[0]
    if text[:start].strip():
        return None
    next_start = spans[1][0] if len(spans) > 1 else len(text)
    return text[end:next_start].strip()


def _find_skill_mention_spans(
    user_input: Optional[str], attached_names: List[str]
) -> List[Tuple[int, int, str]]:
    """Locate every ``~<skill-name>`` control token in ``user_input``."""
    if not user_input or not attached_names:
        return []

    lower_to_original: dict = {}
    for name in attached_names:
        if not name:
            continue
        key = name.lower()
        if key not in lower_to_original:
            lower_to_original[key] = name
    if not lower_to_original:
        return []

    # Longest name first so prefix-overlap resolves to the longer match.
    candidates = sorted(lower_to_original.keys(), key=len, reverse=True)

    lower_text = user_input.lower()
    spans: List[Tuple[int, int, str]] = []

    i = 0
    n = len(lower_text)
    while i < n:
        ch = lower_text[i]
        if ch != '~':
            i += 1
            continue

        # Require a word boundary BEFORE the ``~`` too: the preceding char must
        # not be a name char or another ``~``. This avoids false matches inside
        # identifiers/paths (``foo~deploy``) and markdown strikethrough
        # (``~~skill~~``), which are far more likely in long-form instructions
        # than in a short chat message.
        if i > 0 and (_NAME_BOUNDARY_CHARS.match(lower_text[i - 1]) or lower_text[i - 1] == '~'):
            i += 1
            continue

        start = i + 1
        matched_key = None
        for cand in candidates:
            end = start + len(cand)
            if end > n:
                continue
            if lower_text[start:end] != cand:
                continue
            # Require a word/punctuation boundary AFTER the match: the next char
            # must not be a name char (so ``~code`` won't match ``code-review``,
            # and ``~pirate-talkative`` won't match ``pirate-talk``).
            if end < n and _NAME_BOUNDARY_CHARS.match(lower_text[end]):
                continue
            matched_key = cand
            break

        if matched_key is not None:
            name_end = start + len(matched_key)
            # Span includes the leading ``~`` at index ``i`` so consumption
            # removes the whole control token, never leaving a dangling ``~``.
            spans.append((i, name_end, lower_to_original[matched_key]))
            # Advance past the matched name (next ``~`` scan resumes after it).
            i = name_end
        else:
            # Lone ``~`` (prose/code/path/email) — advance one char and keep scanning.
            i += 1

    return spans


def consume_invoked_skills(
    text: Optional[str],
    attached_skills: List[dict],
    with_arguments: bool = False,
) -> Tuple[Optional[str], List[dict]]:
    """Resolve ``~skill`` control tokens AND consume them from ``text``; with_arguments fills the leading skill's body."""
    # Fast path: the overwhelming majority of turns/instructions contain no
    # ``~`` token, so return the original text object unchanged (identity).
    if not text or not attached_skills or '~' not in text:
        return text, []

    spans = _find_skill_mention_spans(text, [s.get('name') for s in attached_skills])
    if not spans:
        # No control token matched — strict identity, no normalization pass.
        return text, []

    # Drop ONLY the ``~`` sigil, keeping the canonical name as a plain reference:
    # conditional prose ("use ~a for dogs" -> "use a for dogs") must still bind to
    # the skill's rendered definition — the per-turn ``<skill name>`` section for
    # a message, the ``<skill_option>`` registry entry for instructions.
    pieces: List[str] = []
    cursor = 0
    for start, end, name in spans:
        pieces.append(text[cursor:start])
        pieces.append(name)
        cursor = end
    pieces.append(text[cursor:])
    cleaned_text = ''.join(pieces)
    argument = _leading_argument(text, spans) if with_arguments else None
    leading_key = spans[0][2].lower()

    # Resolve: dedup by name (document order), skip blank bodies.
    by_name: dict = {}
    for skill in attached_skills:
        name = skill.get('name')
        if name and name.lower() not in by_name:
            by_name[name.lower()] = skill

    invoked: List[dict] = []
    seen: set = set()
    for _start, _end, original in spans:
        key = original.lower()
        if key in seen:
            continue
        skill = by_name.get(key)
        if not skill:
            continue
        instructions = skill.get('instructions')
        if not instructions or not instructions.strip():
            # Defensive: validate_agent_skills already blocks deleted/empty
            # bodies. The span is still consumed above (no echo), just not
            # injected here.
            seen.add(key)
            continue
        seen.add(key)
        entry = {
            'skill_id': skill.get('skill_id'),
            'skill_version_id': skill.get('skill_version_id'),
            'skill_project_id': skill.get('skill_project_id'),
            'name': skill.get('name'),
            'version_name': skill.get('version_name'),
            'icon_meta': skill.get('icon_meta'),
            'instructions': instructions,
        }
        if key == leading_key and argument is not None:
            escaped = escape_skill_argument(argument)
            entry['instructions'] = fill_skill_arguments(instructions, escaped)
            if escaped:
                entry['argument'] = escaped
        if skill.get('files'):
            entry['files'] = skill['files']
        invoked.append(entry)

    return cleaned_text, invoked


def model_only_names(candidates: List[dict]) -> set:
    """Lower-cased names whose winning candidate (first in precedence order) is not user-invocable."""
    winners: dict = {}
    for skill in candidates:
        key = (skill.get('name') or '').strip().lower()
        if key and key not in winners:
            winners[key] = skill
    return {key for key, skill in winners.items() if skill.get('user_invocable') is False}


def drop_model_only_candidates(candidates: List[dict]) -> List[dict]:
    hidden = model_only_names(candidates)
    return [skill for skill in candidates if (skill.get('name') or '').strip().lower() not in hidden]


def merge_invoked_skills(message_skills: List[dict], resumed_skills: Optional[List[dict]]) -> List[dict]:
    """The message's own skills first, then the resumed ones it does not repeat, within the per-turn cap."""
    seen = {(s.get('skill_project_id'), s.get('skill_id')) for s in message_skills}
    merged = list(message_skills)
    for skill in resumed_skills or []:
        key = (skill.get('skill_project_id'), skill.get('skill_id'))
        if key in seen:
            continue
        seen.add(key)
        merged.append(skill)
    return _validate_invocation_limit(merged)


def _validate_invocation_limit(message_skills: List[dict]) -> List[dict]:
    max_allowed = get_max_invoked_skills_per_turn()
    if len(message_skills) > max_allowed:
        raise SkillInvocationLimitError(len(message_skills), max_allowed)
    return message_skills


def consume_message_skills(
    message_content, candidates: List[dict], with_arguments: bool = True,
) -> Tuple[object, List[dict]]:
    candidates = drop_model_only_candidates(candidates)
    if isinstance(message_content, str):
        cleaned_message, message_skills = consume_invoked_skills(message_content, candidates, with_arguments)
        return cleaned_message or 'continue', _validate_invocation_limit(message_skills)
    if not isinstance(message_content, list):
        return message_content, []

    message_skills: List[dict] = []
    rebuilt_blocks: list = []
    first_text_block = True
    for block in message_content:
        if isinstance(block, dict) and block.get('type') == 'text' and isinstance(block.get('text'), str):
            cleaned_text, block_skills = consume_invoked_skills(block['text'], candidates, with_arguments and first_text_block)
            first_text_block = False
            for skill in block_skills:
                if not any(existing.get('skill_id') == skill.get('skill_id') for existing in message_skills):
                    message_skills.append(skill)
            if cleaned_text.strip():
                rebuilt_blocks.append({**block, 'text': cleaned_text})
        else:
            rebuilt_blocks.append(block)
    if not any(
        isinstance(b, dict) and b.get('type') == 'text' and (b.get('text') or '').strip()
        for b in rebuilt_blocks
    ):
        rebuilt_blocks.append({'type': 'text', 'text': 'continue'})
    return rebuilt_blocks, _validate_invocation_limit(message_skills)


def validate_message_skill_limit(message_content, candidates: List[dict]) -> None:
    consume_message_skills(message_content, candidates, with_arguments=False)


def apply_runtime_skills(version_details: dict) -> None:
    """Prepare ``version_details`` for the SDK.

    Only runtime endpoints may call this. The chat path calls
    ``resolve_runtime_skills`` itself — it still needs the raw ``skills`` list
    afterwards to resolve ``~skill`` written in the user message.
    """
    # Adding keys to an empty dict would make it look like a real version without llm_settings
    if not version_details:
        return

    # A second call would resolve against the already-popped 'skills' key and
    # erase the registry.
    if 'attached_skills' in version_details:
        return

    version_details['attached_skills'] = resolve_runtime_skills(version_details)
    version_details.pop('skills', None)


def resolve_runtime_skills(version_details: dict) -> List[dict]:
    """De-sigil ``~name`` skill references in ``instructions`` and return the
    disclosable skill registry.

    Bodies are never written into ``instructions`` — every attached skill is
    served on demand via ``load_skill``, so a skill counts as applied only when
    the model actually activates it. The de-sigiled name stays behind as a plain
    reference that binds to the skill's registry entry.
    """
    attached_skills = (version_details or {}).get('skills') or []
    is_pipeline = (version_details or {}).get('agent_type') == AgentTypes.pipeline.value
    if is_pipeline:
        return []

    instructions = version_details.get('instructions')
    instruction_skills = []
    if isinstance(instructions, str) and instructions:
        # Uncapped: instructions may reference every attached skill, which the
        # attach limit already bounds.
        cleaned, instruction_skills = consume_invoked_skills(instructions, attached_skills)
        if cleaned != instructions:
            version_details['instructions'] = cleaned

    referenced_ids = {s.get('skill_id') for s in instruction_skills}
    disclosable = []
    for s in attached_skills:
        if not s.get('name') or not (s.get('instructions') or '').strip():
            continue
        # A flag, not text appended to the description: the SDK shortens long
        # descriptions to fit the registry budget, and the hint must survive that.
        entry = {
            'skill_id': s.get('skill_id'),
            'skill_version_id': s.get('skill_version_id'),
            'name': s.get('name'),
            'version_name': s.get('version_name'),
            'description': s.get('description'),
            'instruction_referenced': s.get('skill_id') in referenced_ids,
            'icon_meta': s.get('icon_meta'),
            'instructions': s.get('instructions'),
            **carried_invocation_flags(s),
        }
        if s.get('skill_project_id') is not None:
            entry['skill_project_id'] = s['skill_project_id']
        if s.get('files'):
            entry['files'] = s['files']
        disclosable.append(entry)
    return disclosable


def _apply_tags_to_version(session, version: SkillVersion, tags: List) -> None:
    """Apply tags to a skill version.

    Tags without an ``id`` are matched/created by name, as before. A tag that *does*
    supply an ``id`` (#6410) is resolved by that id and its ``name`` must match the
    existing row - a stale/mismatched id is a caller error, not a silent name-based
    fallback.

    ``id`` is read via ``getattr``: only ``PromptTagUpdateModel`` declares it, while
    creation/import/publish paths pass ``TagBaseModel``, which has no such field.
    """
    if not tags:
        return

    requested_ids = {tid for t in tags if (tid := getattr(t, 'id', None)) is not None}
    tags_by_id = {}
    if requested_ids:
        tags_by_id = {
            t.id: t for t in session.query(Tag).filter(Tag.id.in_(requested_ids)).all()
        }

    existing_tags = session.query(Tag).filter(
        Tag.name.in_({t.name for t in tags})
    ).all()
    existing_tags_map = {t.name: t for t in existing_tags}

    for tag in tags:
        tag_id = getattr(tag, 'id', None)
        if tag_id is not None:
            tag_obj = tags_by_id.get(tag_id)
            if tag_obj is None or tag_obj.name != tag.name:
                raise SkillTagMismatchError(tag_id, tag.name)
            version.tags.append(tag_obj)
            continue

        tag_obj = existing_tags_map.get(tag.name)
        if not tag_obj:
            tag_obj = Tag(name=tag.name)
            session.add(tag_obj)
        version.tags.append(tag_obj)

    # Flush so newly-created tags receive their auto-increment ids before the
    # version is serialized (SkillVersionDetailModel.tags requires int ids).
    session.flush()


def _ensure_version_updatable(version: SkillVersion) -> None:
    if version.status in (PublishStatus.published, PublishStatus.embedded):
        raise SkillVersionNotUpdatableError(
            f'Version id {version.id} is {version.status} and can not be updated',
            version_id=version.id,
        )


def _ensure_version_renamable(session, skill_id: int, version: SkillVersion, new_name: Optional[str]) -> None:
    if not new_name or new_name == version.name:
        return
    if version.name == 'base':
        raise SkillVersionNotUpdatableError(
            'Cannot rename the base version', version_id=version.id
        )
    conflict = session.query(SkillVersion.id).filter(
        SkillVersion.skill_id == skill_id,
        SkillVersion.name == new_name,
        SkillVersion.id != version.id,
    ).first()
    if conflict:
        raise SkillVersionConflictError(skill_id, new_name)


def _update_version_fields(session, version: SkillVersion, update_data: SkillVersionUpdateModel) -> None:
    """Apply field updates from ``update_data`` onto ``version`` in place."""
    if update_data.name is not None:
        version.name = update_data.name
    if update_data.instructions is not None and update_data.instructions != version.instructions:
        validate_instructions_length(update_data.instructions)
        version.instructions = update_data.instructions
    if update_data.meta is not None:
        meta_update = update_data.meta
        if meta_update.get(FRONTMATTER_META_KEY) != (version.meta or {}).get(FRONTMATTER_META_KEY):
            meta_update = clean_stored_frontmatter(meta_update)
        version.meta = {**(version.meta or {}), **meta_update}
    if 'run_settings' in update_data.model_fields_set:
        version.run_settings = dump_run_settings(update_data.run_settings)

    # Handle tags
    if update_data.tags is not None:
        # Clear existing tags
        version.tags.clear()
        session.flush()

        # Add new tags
        _apply_tags_to_version(session, version, update_data.tags)
