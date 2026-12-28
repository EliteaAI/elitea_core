import json
import threading
from hashlib import sha256
import time
from collections import OrderedDict
from copy import deepcopy
from typing import Dict, Optional, List
from uuid import uuid4

from pydantic import ValidationError
from sqlalchemy import asc, cast, create_engine, delete, desc, func, inspect, or_, String, text, Integer, Boolean
from sqlalchemy.exc import OperationalError, ProgrammingError
from sqlalchemy.orm import Session, selectinload
from tools import auth, db, this, serialize, context, VaultClient

from ..models.all import EliteATool, EntityToolMapping, ApplicationVersion
from ..models.indexer import (
    EmbeddingStore,
    IndexRun,
    INDEX_RUN_CANCELLED,
    INDEX_RUN_LIVE_INDEX_NAME,
    INDEX_RUN_LIVE_INDEX_PREDICATE,
    INDEX_RUN_PENDING,
    INDEX_RUN_STATUSES,
)
from ..models.enums.all import ToolEntityTypes, AgentTypes
from ..models.enums.all import InitiatorType
from ..models.enums.all import IndexDataStatus
from ..utils.exceptions import PoolSaturationError
from ..utils.toolkit_meta import MCP_LOGIN_KEY, with_login_oauth_client
from ..utils.utils import parse_ids_filter

RPC_CALL_TIMEOUT = 3

from pylon.core.tools import log


class ValidatorNotSupportedError(RuntimeError):
    pass


class ToolkitSchemaError(RuntimeError):
    pass


class ToolkitChangeRelationError(Exception):
    pass


class IndexRunInProgressError(Exception):
    def __init__(self, index_name: str, message: str = None):
        self.index_name = index_name
        super().__init__(
            message or f"Cannot save configuration for index '{index_name}' while indexing is in progress"
        )


class IndexConfigurationChangedError(Exception):
    def __init__(self, index_name: str):
        super().__init__(f"The configuration of index '{index_name}' changed after it was read. Read it again and retry.")


class IndexMetaLockTimeoutError(Exception):
    def __init__(self, index_name: str):
        self.index_name = index_name
        super().__init__(
            f"Index '{index_name}' metadata is locked by another operation, please retry shortly"
        )


class ConfigurationExpandError(Exception):
    def __init__(self, errors):
        super().__init__(str(errors))
        self.errors = errors


# TODO: move to sdk?
# TODO: or just rewrite
def find_suggested_toolkit_name_field(toolkit_type: str, for_configuration=False) -> Optional[str]:
    tk = find_toolkit_schema_by_type(toolkit_type)
    if tk is None:
        return

    for k, v in tk.get('properties', {}).items():
        if v.get('toolkit_name'):
            if isinstance(v['toolkit_name'], bool):
                if not for_configuration:
                    return k
                # else:
                #     if v.get('configuration_title'):
                #         return 'configuration_title'
                #     else:
                #         return

    return


# TODO: move to sdk?
def find_suggested_toolkit_max_length(toolkit_type: str) -> Optional[str]:
    tk = find_toolkit_schema_by_type(toolkit_type)
    if tk is None:
        return

    for k, v in tk.get('properties', {}).items():
        if v.get('max_toolkit_length'):
            return v.get('max_toolkit_length')


def find_toolkit_schema_by_type(toolkit_type: str) -> Optional[dict]:
    toolkits = this.module.toolkit_schemas
    try:
        return toolkits[toolkit_type]
    except KeyError:
        pass


def find_toolkit_schema_by_type_everywhere(toolkit_type: str, project_id: int, user_id: int, status: dict = None):
    from .toolkits_utils import get_toolkit_schemas

    external = False
    tk = find_toolkit_schema_by_type(toolkit_type)
    if tk is None:
        # try finding in mcp/provider_hub schemas
        tk = get_toolkit_schemas(project_id, user_id, status).get(toolkit_type)
        if tk:
            external = True
    return tk, external


def _expand_toolkit_settings(credential_settings: dict, project_id: int, user_id: int):
    if not credential_settings:
        return credential_settings

    allowed_fields = {"elitea_title", "private", "configuration_uuid", "configuration_project_id"}
    keys = set(credential_settings.keys())
    if not keys <= allowed_fields or not keys & {"elitea_title", "configuration_uuid"}:
        raise ValueError(f"Toolkit credential settings must contain only fields: {allowed_fields}")

    credential_settings_expanded = context.rpc_manager.timeout(RPC_CALL_TIMEOUT).configurations_expand(
        project_id=project_id,
        settings=credential_settings,
        user_id=user_id,
        unsecret=True
    )
    return credential_settings_expanded


def _expand_toolkit_reference(toolkit_id: int, project_id: int, user_id: int):
    """Fetch toolkit by ID and return expanded configuration with nested settings expansion"""
    from ..models.pd.tool import ToolDetails

    session = db.get_project_schema_session(project_id)
    try:
        elitea_toolkit = session.query(EliteATool).filter(
            EliteATool.id == toolkit_id
        ).first()

        if not elitea_toolkit:
            raise ToolkitChangeRelationError(f"No such toolkit with id {toolkit_id}")

        toolkit_details = ToolDetails.from_orm(elitea_toolkit)

        # Recursively expand the toolkit's own settings if it has configuration fields
        expanded_settings = toolkit_details.settings
        if expanded_settings and toolkit_details.type:
            try:
                expanded_settings = expand_toolkit_settings(
                    toolkit_details.type,
                    expanded_settings,
                    project_id,
                    user_id
                )
            except (ValidatorNotSupportedError, ToolkitSchemaError):
                # If toolkit schema not found or expansion fails, use original settings
                pass

        # Return toolkit as dict with settings expanded
        return {
            "id": toolkit_details.id,
            "toolkit_name": toolkit_details.toolkit_name,
            "type": toolkit_details.type,
            "settings": expanded_settings,
            "author_id": toolkit_details.author_id,
            "created_at": toolkit_details.created_at.isoformat() if toolkit_details.created_at else None
        }
    finally:
        session.close()


def _expand_toolkit_reference_value(toolkit_reference, project_id: int, user_id: int):
    """Expand a toolkit reference field that may be a scalar id or a list of ids."""
    if toolkit_reference is None or toolkit_reference == "":
        return toolkit_reference

    if isinstance(toolkit_reference, list):
        return [
            _expand_toolkit_reference_value(item, project_id, user_id)
            for item in toolkit_reference
        ]

    if isinstance(toolkit_reference, dict):
        return toolkit_reference

    return _expand_toolkit_reference(toolkit_reference, project_id, user_id)


def expand_toolkit_settings(type_: str, settings: dict, project_id: int, user_id: int):
    tk , _ = find_toolkit_schema_by_type_everywhere(type_, project_id, user_id)
    if tk is None:
        raise ValidatorNotSupportedError(f"Toolkit schema not found for type: {type_}")

    to_be_expanded_configuration_fieldnames = []
    # fieldname → configuration_types[0] from schema, used as fallback when the stored
    # credential reference does not yet carry a 'type' field
    credential_type_hints = {}
    to_be_expanded_toolkit_fieldnames = []
    provider_hub_secret_fieldnames = []
    configuration_model_fieldnames = {}  # {fieldname: section} for configuration_model refs

    for k, v in tk.get('properties', {}).items():
        if v.get('configuration_types') or v.get('configuration_sections'):
            to_be_expanded_configuration_fieldnames.append(k)
            configuration_types = v.get('configuration_types')
            if configuration_types:
                credential_type_hints[k] = configuration_types[0]
        elif v.get('toolkit_types'):
            to_be_expanded_toolkit_fieldnames.append(k)
        elif v.get('secret') is True:
            provider_hub_secret_fieldnames.append(k)
        elif v.get('configuration_model'):
            configuration_model_fieldnames[k] = v['configuration_model']

    settings = deepcopy(settings)
    errors = []

    # expand configurations (credentials)
    for to_be_expanded_fieldname in to_be_expanded_configuration_fieldnames:
        try:
            credential_ref = settings.get(to_be_expanded_fieldname)
            settings[to_be_expanded_fieldname] = _expand_toolkit_settings(
                credential_ref,
                project_id,
                user_id,
            )
            # Post-expansion type validation: check the returned configuration_type against
            # the expected type from the schema. Produces a clear mismatch error rather than
            # silently using the wrong credential.
            expanded = settings.get(to_be_expanded_fieldname)
            if expanded:
                expected_type = credential_type_hints.get(to_be_expanded_fieldname)
                actual_type = expanded.get('configuration_type')
                if expected_type and actual_type and expected_type != actual_type:
                    errors.append({
                        'loc': (to_be_expanded_fieldname,),
                        'msg': json.dumps({
                            'error_type': 'credential_type_mismatch',
                            'credential_id': (credential_ref or {}).get('elitea_title', 'unknown'),
                            'expected_type': expected_type,
                            'actual_type': actual_type,
                        }),
                    })
                    continue
        except LookupError as ex:
            metadata = ex.args[1] if len(ex.args) > 1 else {}
            if not metadata:
                # Not a missing credential (e.g. its OAuth app is unavailable): keep the real reason
                errors.append({'loc': (to_be_expanded_fieldname, ), 'msg': str(ex.args[0] if ex.args else ex)})
            elif metadata.get('personal_project_lookup'):
                errors.append({
                    'loc': (to_be_expanded_fieldname, ),
                    'msg': json.dumps({
                        'error_type': 'private_credential_not_found',
                        'credential_id': metadata.get('elitea_title', 'unknown'),
                    }),
                })
            else:
                errors.append({
                    'loc': (to_be_expanded_fieldname, ),
                    'msg': json.dumps({
                        'error_type': 'credential_not_found',
                        'credential_id': metadata.get('elitea_title', 'unknown'),
                    }),
                })
        except Exception as ex:
            errors.append({
                'loc': (to_be_expanded_fieldname, ),
                'msg': str(ex)
            })

    # expand toolkit references
    for to_be_expanded_fieldname in to_be_expanded_toolkit_fieldnames:
        try:
            toolkit_reference = settings.get(to_be_expanded_fieldname)
            if toolkit_reference not in (None, ""):  # toolkit reference might be Optional
                settings[to_be_expanded_fieldname] = _expand_toolkit_reference_value(
                    toolkit_reference,
                    project_id,
                    user_id
                )
        except Exception as ex:
            errors.append({
                'loc': (to_be_expanded_fieldname, ),
                'msg': str(ex)
            })

    # Resolve vault refs for provider-hub secret fields (read direction only).
    # {{secret.xxx}} refs stored in DB are un-vaulted here so the SDK receives
    # plain-text values. Plain-text values (not yet migrated) are left as-is.
    if provider_hub_secret_fieldnames:
        from tools import VaultClient  # pylint: disable=C0415
        try:
            vault_client = VaultClient(project_id)
            vault_secrets = vault_client.get_all_secrets()
            for fieldname in provider_hub_secret_fieldnames:
                current_val = settings.get(fieldname)
                if current_val and isinstance(current_val, str):
                    settings[fieldname] = vault_client.unsecret(current_val, secrets=vault_secrets)
        except Exception as ex:
            log.warning("expand_toolkit_settings: failed to resolve vault refs for project %s: %s", project_id, ex)

    # validate configuration_model references (embedding_model, etc.)
    for fieldname, section in configuration_model_fieldnames.items():
        model_name = settings.get(fieldname)
        if not model_name:
            continue  # Optional field, skip if empty
        try:
            available = context.rpc_manager.timeout(
                RPC_CALL_TIMEOUT
            ).configurations_get_available_models(
                project_id=project_id,
                section=section,
                include_shared=True
            )
            # available is {(project_id, name): {...}, ...}
            model_names = {k[1] for k in available}
            if model_name not in model_names:
                errors.append({
                    'loc': (fieldname,),
                    'msg': json.dumps({
                        'error_type': 'configuration_model_not_found',
                        'model_name': model_name,
                        'section': section,
                    }),
                })
        except Exception as ex:
            log.warning(
                "expand_toolkit_settings: failed to validate "
                "%s model '%s' for project %s: %s",
                section, model_name, project_id, ex
            )

    if errors:
        raise ConfigurationExpandError(errors)
    settings = with_login_oauth_client(settings)
    return _with_catalogue_client(settings) if type_ == 'mcp' else settings


def _with_catalogue_client(settings: dict) -> dict:
    """A login on a pre-configured server signs in with the admin's client; its secret shows only as set."""
    login = settings.get(MCP_LOGIN_KEY)
    if not isinstance(login, dict) or settings.get('client_id') or login.get('client_id'):
        return settings
    from .stored_oauth_tokens import catalogue_client  # pylint: disable=C0415
    client = catalogue_client(login.get('url'))
    if not client:
        return settings
    scopes = client['scopes'] or []
    return {**settings, 'client_id': client['client_id'],
            **({'client_secret': '****'} if client['client_secret'] else {}),
            'scopes': settings.get('scopes') or (scopes.split() if isinstance(scopes, str) else scopes)}


def wrap_provider_hub_secret_fields(type_: str, settings: dict, project_id: int) -> None:
    """At save time: store Provider Hub 'secret':true field values in Vault.

    Mutates settings dict in-place, replacing plain-text values with
    {{secret.xxx}} vault reference strings directly. This avoids Pydantic v2's
    SecretStr JSON serializer returning '**********' when model_dump(mode='json')
    is called later.

    Idempotent: skips fields whose value is already a {{secret.xxx}} vault ref.
    """
    from tools import SecretString, VaultClient  # pylint: disable=C0415

    # MCP toolkit types use a dynamic schema (only 'selected_tools' property) that
    # does not declare OAuth credential fields with 'secret: true'. We track this
    # so we can add client_secret to the wrap list even when the schema is absent.
    is_mcp_type = (type_ == 'mcp' or type_.startswith('mcp_'))

    try:
        tk, _ = find_toolkit_schema_by_type_everywhere(type_, project_id, None)
    except Exception:
        tk = None
        if not is_mcp_type:
            return

    if tk is None and not is_mcp_type:
        return

    secret_fieldnames = []
    if tk is not None:
        secret_fieldnames = [
            k for k, v in tk.get('properties', {}).items()
            if v.get('secret') is True
        ]

    # For MCP toolkit types also wrap OAuth credential fields that are not
    # declared in the dynamic schema (schema only contains 'selected_tools').
    if is_mcp_type:
        for field in ('client_secret',):
            if field not in secret_fieldnames:
                secret_fieldnames.append(field)

    if not secret_fieldnames:
        return

    vault_client = None
    for fieldname in secret_fieldnames:
        current_val = settings.get(fieldname)
        if (
            current_val
            and isinstance(current_val, str)
            and not SecretString._secret_pattern.match(current_val)
        ):
            if vault_client is None:
                vault_client = VaultClient(project=project_id)
            s = SecretString(current_val)
            s.vault_client = vault_client
            settings[fieldname] = s.store_secret()


def _extract_pgvector_schema(toolkit_detail):
    """Return schema_name (str of toolkit id) if toolkit has pgvector configuration in settings, else None.

    The connection_string itself is a project-level Vault secret (pgvector_project_connstr) and
    is NOT stored inline in the toolkit settings. This helper only signals index-capability.
    """
    settings = toolkit_detail.settings
    if not isinstance(settings, dict):
        try:
            settings = serialize(settings)
        except Exception:
            return None
    if not isinstance(settings, dict):
        return None
    pgconf = settings.get('pgvector_configuration')
    if not isinstance(pgconf, dict) or not pgconf:
        return None
    try:
        return str(int(toolkit_detail.id))
    except (TypeError, ValueError):
        return None


# Process-wide cache of pgvector SQLAlchemy engines keyed by connection string,
# reused across requests instead of rebuilding a pool per call.
# Values are [engine, last_used]; insertion order is LRU order (oldest first).
_PGVECTOR_ENGINE_CACHE = OrderedDict()
_PGVECTOR_ENGINE_CACHE_LOCK = threading.Lock()


def _pgvector_cache_cfg(key: str, default, minimum: int = 1):
    # Read per call: this.descriptor.config is not guaranteed populated at module import.
    # Clamped because these are runtime-editable and a 0 would disable the cache entirely.
    try:
        return max(minimum, int((this.descriptor.config.get('pgvector_engine_cache') or {})[key]))
    except (KeyError, TypeError, ValueError):
        return default


def _get_pgvector_engine(conn_str: str):
    # Reused across requests; reclaimed by reap_idle_pgvector_engines, not held forever.
    with _PGVECTOR_ENGINE_CACHE_LOCK:
        entry = _PGVECTOR_ENGINE_CACHE.get(conn_str)
        if entry is not None:
            entry[1] = time.monotonic()
            _PGVECTOR_ENGINE_CACHE.move_to_end(conn_str)
            return entry[0]
        engine = create_engine(
            conn_str,
            pool_recycle=3600,
            pool_pre_ping=True,
            pool_size=_pgvector_cache_cfg('pool_size', 5),
            max_overflow=_pgvector_cache_cfg('max_overflow', 10, minimum=0),
            # These point at per-project, sometimes external, pgvector hosts. A host that
            # accepts the TCP connection but never completes the handshake would otherwise
            # block forever: that stalls the caller, and in the scheduler it strands the
            # tick's re-entrancy lock so every later tick skips and no project is ever
            # scanned again. libpq applies this per connection attempt (psycopg2/psycopg3).
            connect_args={'connect_timeout': _pgvector_cache_cfg('connect_timeout_sec', 10)},
        )
        _PGVECTOR_ENGINE_CACHE[conn_str] = [engine, time.monotonic()]
        overflowed = _evict_pgvector_overflow()
    for evicted in overflowed:
        _dispose_pgvector_engine(evicted)
    return engine


def _evict_pgvector_overflow() -> list:
    # Called with the lock held. Enforced on insert, not on the reap tick, so a burst of
    # distinct connection strings between ticks cannot exceed the cap.
    max_cached = _pgvector_cache_cfg('max_cached_engines', 32)
    evicted = []
    while len(_PGVECTOR_ENGINE_CACHE) > max_cached:
        evicted.append(_PGVECTOR_ENGINE_CACHE.popitem(last=False)[1][0])
    return evicted


def reap_idle_pgvector_engines() -> int:
    # Driven by a scheduler tick: a quiet process must release its pools too, and nothing
    # arrives on the request path to trigger reclamation while it is idle.
    now = time.monotonic()
    max_idle = _pgvector_cache_cfg('max_idle_seconds', 3600)
    with _PGVECTOR_ENGINE_CACHE_LOCK:
        stale = [
            cs for cs, entry in _PGVECTOR_ENGINE_CACHE.items() if now - entry[1] >= max_idle
        ]
        # pop with a default: tolerate an entry vanishing mid-pass rather than
        # aborting the pass and abandoning the engines already collected.
        popped = [_PGVECTOR_ENGINE_CACHE.pop(cs, None) for cs in stale]
        evicted = [entry[0] for entry in popped if entry is not None]
    for engine in evicted:
        _dispose_pgvector_engine(engine)
    return len(evicted)


def _dispose_pgvector_engine(engine) -> None:
    # Always called outside the cache lock: dispose() closes only checked-in connections, so
    # live sessions elsewhere survive, but socket teardown must not block cache readers.
    try:
        engine.dispose()
    except Exception:
        log.exception('pgvector engine cache: dispose failed')


def batch_count_toolkit_indexes(toolkit_conn_map: dict) -> dict:
    """
    Count index_meta rows per toolkit, grouped by connection string to minimize DB connections.

    Args:
        toolkit_conn_map: dict mapping schema_name (str of integer toolkit id) -> connection_string.

    Returns:
        dict mapping schema_name -> count (int). Missing entries indicate a count failure; caller may
        treat those as unknown (None).
    """
    result = {}
    by_conn = {}
    for schema_name, conn_str in toolkit_conn_map.items():
        by_conn.setdefault(conn_str, []).append(schema_name)

    for conn_str, schema_names in by_conn.items():
        try:
            engine = _get_pgvector_engine(conn_str)
            inspector = inspect(engine)
            # Autocommit: one failed COUNT would otherwise abort the shared transaction and drop every later schema
            with engine.execution_options(isolation_level="AUTOCOMMIT").connect() as conn:
                for schema_name in schema_names:
                    try:
                        # Defense-in-depth: schema_name is already validated as int-derived
                        # in _extract_pgvector_schema, but this function is a general utility
                        # and future callers may bypass that validation. Reject anything that
                        # isn't a pure digit string before it reaches the SQL identifier.
                        if not (isinstance(schema_name, str) and schema_name.isdigit()):
                            log.error(f"Refusing to query pgvector schema with non-digit name: {schema_name!r}")
                            continue
                        if not inspector.has_table("langchain_pg_embedding", schema=schema_name):
                            result[schema_name] = 0
                            continue
                        count = conn.execute(text(
                            f'SELECT COUNT(*) FROM "{schema_name}".langchain_pg_embedding '
                            "WHERE cmetadata->>'type' = 'index_meta'"
                        )).scalar()
                        result[schema_name] = int(count or 0)
                    except Exception:
                        log.exception(f"Failed to count indexes for toolkit schema={schema_name}")
        except Exception:
            log.exception("Failed to open pgvector connection for index count")
    return result


def toolkit_kind(tool_type: str, meta: Optional[dict]) -> Optional[str]:
    """'mcp' / 'toolkit', or None for an agent-as-tool entry (it belongs to its agent).

    Same split as toolkits_listing (#7242).
    """
    if tool_type == 'application':
        return None
    if tool_type == 'mcp' or (meta or {}).get('mcp'):
        return 'mcp'
    return 'toolkit'


def _delete_index_test_runs(session, toolkit_id: int, index_name: str | None = None) -> None:
    """Delete the Test runs of one index, or of every index of the toolkit when `index_name` is None.

    An index Test run has no schedule and no application: only its form names the toolkit and the index, so no
    foreign key removes it. It runs in a savepoint, so a schema without the Test run columns costs a log line and
    the delete of the index or toolkit still goes through. The caller commits.
    """
    # Late: the schedule models need the running plugin, and most callers of this module never touch them
    from ..models.entity_schedule import RUN_APPLICATION_ID, RUN_FORM, EntityScheduleRun

    conditions = [
        EntityScheduleRun.schedule_id.is_(None),
        EntityScheduleRun.trigger == 'test',
        RUN_APPLICATION_ID.is_(None),
        # Cast on both dialects: SQLite returns the number itself, Postgres the text
        cast(RUN_FORM['toolkit_id'].as_string(), String) == str(toolkit_id),
    ]
    if index_name is not None:
        conditions.append(RUN_FORM['index_name'].as_string() == index_name)
    try:
        with session.begin_nested():
            session.execute(delete(EntityScheduleRun.__table__).where(*conditions))
    except (ProgrammingError, OperationalError) as error:
        # Only a missing column or a missing NOT NULL column is an old schema. Any other error (a lock timeout)
        # must stop the delete, or the toolkit goes and its Test runs stay behind.
        if error_sqlstate(error) not in ('23502', '42703'):
            raise
        # Not the helpers of schedule_test_runs: importing them from here starts an import cycle
        log.warning("Test runs of toolkit %s not deleted: the schema has no Test run columns yet", toolkit_id)


def delete_toolkit(session, project_id: int, tool: EliteATool) -> dict:
    """Delete a toolkit and commit; returns the ``toolkit_deleted`` payload for the caller to fire.

    Shared by the single toolkit delete and the bulk project data delete (#7242).
    """
    from ..models.pd.tool import ToolDetails

    if (tool.meta or {}).get('shared'):
        from .web_search import invalidate_web_search_cache
        invalidate_web_search_cache()
    tool_id = tool.id
    # The Test runs of the toolkit's indexes name it only in their form, so the cascade does not reach them
    _delete_index_test_runs(session, tool_id)
    session.delete(tool)
    session.query(ApplicationVersion).filter(
        ApplicationVersion.meta['attachment_toolkit_id'].astext == str(tool_id)
    ).update(
        {
            ApplicationVersion.meta: ApplicationVersion.meta.op('-')('attachment_toolkit_id')
        }
    )
    session.commit()
    toolkit_data = ToolDetails.from_orm(tool)
    toolkit_data.fix_name(project_id)
    toolkit_data = toolkit_data.dict()
    toolkit_data['owner_id'] = project_id
    return toolkit_data


def _toolkit_ids_with_indexes(project_id: int, toolkit_query) -> list[int]:
    """Ids of the toolkits of `toolkit_query` whose vector store holds at least one index.

    One batch count for the whole query, as the unfiltered list runs it. Without a vector store connection
    or on a failed count no toolkit counts, so the picker shows none rather than a toolkit it cannot use.
    """
    schema_ids = []
    for row_id, row_settings in toolkit_query.with_entities(EliteATool.id, EliteATool.settings).all():
        pgvector = row_settings.get('pgvector_configuration') if isinstance(row_settings, dict) else None
        if isinstance(pgvector, dict) and pgvector:
            schema_ids.append(str(int(row_id)))
    if not schema_ids:
        return []
    try:
        from .vectorstore import get_pgvector_connection_string
        connection_string = get_pgvector_connection_string(project_id)
        if not connection_string:
            log.warning("No pgvector connection string in vault for project_id=%s; has_indexes finds no toolkit", project_id)
            return []
        counts = batch_count_toolkit_indexes({schema: connection_string for schema in schema_ids})
    except Exception:
        log.exception("Failed to count indexes for has_indexes")
        return []
    return [int(schema) for schema, count in counts.items() if count]


def toolkits_listing(
    project_id: int,
    query: str,
    limit: int = 10,
    offset: int = 0,
    sort_by: str = "created_at",
    sort_order: str = 'desc',
    toolkit_type: Optional[List[str]] = None,
    filter_mcp: Optional[bool] = False,
    filter_application: Optional[bool] = None,
    author_id: Optional[int] = None,
    search_artifact: Optional[str] = None,
    ids: Optional[str] = None,
    has_indexes: bool = False,
):
    from ..models.all import EliteATool
    from ..models.pd.tool import ToolDetails, sanitization_pattern
    from ..utils.authors import get_authors_data
    from .folder_access import folder_exclusion_clause
    from tools import rpc_tools

    with db.get_session(project_id) as session:
        # Import pin utility from social plugin
        add_pins_with_priority = rpc_tools.RpcMixin().rpc.timeout(2).social_add_pins_with_priority()
        extra_columns = []

        q = session.query(EliteATool)

        q = q.filter(EliteATool.type != 'application')

        # Filter by specific IDs (used for folder contents)
        parsed_ids = parse_ids_filter(ids)
        if parsed_ids:
            q = q.filter(EliteATool.id.in_(parsed_ids))
            # Auto-adjust limit to match requested IDs count
            limit = max(limit, len(parsed_ids))

        if search_artifact:
            q = q.filter(EliteATool.name.ilike(f"%{search_artifact}%"))
        elif query:
            # Search only by name + description EL-2653
            search_filter = (
                (EliteATool.name.ilike(f"%{query}%")) |
                (EliteATool.description.ilike(f"%{query}%"))
            )
            # Toolkit names were historically displayed in their sanitized form
            # (e.g. "Elitea Figma" shown as "EliteaFigma"), so users search either
            # way; match the query against the sanitized name too. The shared
            # sanitization_pattern is a plain character class, valid in both
            # Python re and Postgres POSIX regex — keep it that way.
            sanitized_query = sanitization_pattern.sub('', query).replace('.', '_')
            if sanitized_query:
                sanitized_name = func.replace(func.regexp_replace(
                    EliteATool.name, sanitization_pattern.pattern, '', 'g'
                ), '.', '_')
                search_filter = search_filter | sanitized_name.ilike(f"%{sanitized_query}%")
            q = q.filter(search_filter)
        if toolkit_type:
            q = q.filter(EliteATool.type.in_(toolkit_type))

        if author_id:
            q = q.filter(EliteATool.author_id == author_id)

        if filter_mcp is True:
            # Filter for MCP toolkits: either meta['mcp'] is True OR type is 'mcp'
            q = q.filter(
                (EliteATool.meta['mcp'].astext.cast(Boolean) == True) |
                (EliteATool.type == 'mcp')
            )
        elif filter_mcp is False:
            # Filter out MCP toolkits: meta['mcp'] must be False/None AND type must not be 'mcp'
            q = q.filter(
                (EliteATool.meta['mcp'].astext.cast(Boolean) == False) |
                (EliteATool.meta['mcp'].astext.is_(None))
            ).filter(
                EliteATool.type != 'mcp'
            )
        # filter_mcp is None: no filtering by MCP status - return both regular
        # toolkits and MCP-connected toolkits together. Used by the platform's
        # own MCP export (see mcp_service.py) which needs to expose *all*
        # available_by_mcp toolkits regardless of whether they are regular
        # toolkits or user-connected remote MCP servers (EliteaAI/elitea_issues#6273).

        if filter_application is True:
            # Filter for application toolkits: meta['application'] is True
            log.debug(f"Filtering FOR applications (application=true)")
            q = q.filter(
                EliteATool.meta['application'].astext.cast(Boolean) == True
            )
        elif filter_application is False:
            # Filter out application toolkits: meta['application'] must be False/None
            log.debug(f"Filtering OUT applications (showing non-applications)")
            q = q.filter(
                (EliteATool.meta['application'].astext.cast(Boolean) == False) |
                (EliteATool.meta['application'].astext.is_(None))
            )
        # else: filter_application is None, don't filter by application status

        # Folder-level permissions (#6524): applied before count/pagination so the
        # total and the page slice both exclude no-access folders.
        folder_entity_types = ['toolkit', 'mcp']
        if filter_mcp is True:
            folder_entity_types = ['mcp']
        elif filter_mcp is False:
            folder_entity_types = ['toolkit']
        folder_filter = folder_exclusion_clause(
            project_id, folder_entity_types, EliteATool.id
        )
        if folder_filter is not None:
            q = q.filter(folder_filter)

        # After the folder filter, so a hidden toolkit never shows; before the pins and the count, so the total
        # and the page slice both hold only toolkits with an index
        if has_indexes:
            q = q.filter(EliteATool.id.in_(_toolkit_ids_with_indexes(project_id, q)))

        # Add pin status (project-wide) - always included
        q, new_columns = add_pins_with_priority(
            original_query=q,
            project_id=project_id,
            entity=EliteATool
        )
        extra_columns.extend(new_columns)

        sort_by_author = sort_by in ("author", "authors")

        # Apply sorting: pinned items always first (by updated_at DESC), then regular sorting
        if sort_by != "name" and not sort_by_author:
            if hasattr(EliteATool, sort_by):
                sort_fn = desc if sort_order.lower() == "desc" else asc
                # Sort by: 1) Pinned first (DESC), 2) Pin updated_at (DESC), 3) User's choice, 4) ID
                q = q.order_by(
                    desc(q.column_descriptions[-2]['expr']),  # is_pinned column
                    desc(q.column_descriptions[-1]['expr']),  # pin_updated_at column (DESC)
                    sort_fn(getattr(EliteATool, sort_by))
                )
        else:
            # For name/author sorting, we'll handle it after fetching all results
            q = q.order_by(
                desc(q.column_descriptions[-2]['expr']),  # is_pinned column
                desc(q.column_descriptions[-1]['expr']),  # pin_updated_at column (DESC)
            )

        total_count = q.count()

        # Detect whether any user-supplied filter is active. The default toolkits
        # view arrives from api/v2/tools.py with `filter_mcp=False` and
        # `filter_application=False` (both are `.lower()=='true'` bool coercions
        # of missing query params), so those default-off values are NOT treated as
        # filters. Only opt-in modes (`filter_mcp=True`, `filter_application=True`)
        # and text/id filters count.
        has_filters = bool(
            query
            or search_artifact
            or toolkit_type
            or author_id
            or filter_mcp
            or filter_application is True
            or has_indexes
        )

        # Snapshot the pgvector-capable ids/schemas across the FULL filtered set (pre-pagination)
        # so `indexes_total` reflects every matching toolkit — not just the page slice. This scan
        # can be expensive on projects with thousands of toolkits, so we only run it for the
        # default (unfiltered) listing. When any filter is active we return `indexes_total=None`
        # and the UI hides the aggregate rather than pay for a full-set scan on every keystroke.
        all_schema_ids = []
        all_indexes_counts = {}
        if not has_filters:
            try:
                for row_id, row_settings in q.with_entities(EliteATool.id, EliteATool.settings).all():
                    settings_dict = row_settings if isinstance(row_settings, dict) else None
                    if settings_dict is None:
                        continue
                    pgconf = settings_dict.get('pgvector_configuration')
                    if isinstance(pgconf, dict) and pgconf:
                        try:
                            all_schema_ids.append(str(int(row_id)))
                        except (TypeError, ValueError):
                            pass
            except Exception:
                log.exception("Failed to prefetch pgvector schemas for indexes_total")
                all_schema_ids = []

            if all_schema_ids:
                try:
                    from .vectorstore import get_pgvector_connection_string
                    conn_str = get_pgvector_connection_string(project_id)
                    if conn_str:
                        all_indexes_counts = batch_count_toolkit_indexes(
                            {schema_name: conn_str for schema_name in all_schema_ids}
                        )
                    else:
                        log.warning(
                            "No pgvector_project_connstr in vault for project_id=%s; "
                            "skipping pre-pagination indexes_total aggregation", project_id
                        )
                except Exception:
                    log.exception("Failed to compute pre-pagination indexes counts")

        if sort_by != "name" and not sort_by_author:
            tools = q.offset(offset).limit(limit).all()
        else:
            tools = q.all()

        result = []

        log.debug(f"Total tools: {total_count}")

        # Pre-fetch all authors in a single batch call to avoid N+1 queries
        def extract_toolkit(item):
            try:
                toolkit, *_ = item
                return toolkit
            except (TypeError, ValueError):
                return item

        author_ids = list(set(
            extract_toolkit(t).author_id
            for t in tools
            if extract_toolkit(t).author_id
        ))
        authors_data = get_authors_data(author_ids) if author_ids else []
        authors_map = {a['id']: a for a in authors_data}
        log.debug(f"[N+1 FIX] Pre-fetched {len(authors_map)} authors for {len(author_ids)} unique IDs")

        # Pre-fetch MCP schemas once to avoid N+1 queries in set_online()
        mcp_schemas = None
        try:
            current_user = auth.current_user()
            user_id = current_user['id']
            from ..utils.toolkits_utils import get_mcp_schemas
            mcp_schemas = get_mcp_schemas(project_id, user_id)
            log.debug(f"[N+1 FIX] Pre-fetched {len(mcp_schemas)} MCP schemas")
        except Exception as e:
            log.warning(f"[N+1 FIX] Failed to pre-fetch MCP schemas: {e}")

        # Extract toolkit objects and set pin attributes
        for i in tools:
            try:
                toolkit, *extra_data = i
                for k, v in zip(extra_columns, extra_data):
                    setattr(toolkit, k, v)
            except (TypeError, ValueError):
                toolkit = i

            # Pass pre-fetched authors via validation context
            toolkit_detail = ToolDetails.model_validate(
                toolkit,
                from_attributes=True,
                context={'authors_map': authors_map}
            )
            toolkit_detail.fix_name(project_id)
            toolkit_detail.set_agent_type(project_id)
            toolkit_detail.set_online(project_id, mcp_schemas=mcp_schemas)
            toolkit_detail.set_agent_meta_and_fields(project_id)

            # Set pin status from attributes
            toolkit_detail.is_pinned = getattr(toolkit, 'is_pinned', False)

            result.append(toolkit_detail)

        # Populate per-toolkit indexes_count. In the unfiltered branch we reuse the
        # pre-pagination `all_indexes_counts` dict; in the filtered branch we run a
        # smaller batch keyed off just the page slice so users still see per-row
        # counts without paying for the full-set scan.
        try:
            page_schema_map = {}
            for td in result:
                schema_name = _extract_pgvector_schema(td)
                if not schema_name:
                    continue
                if schema_name in all_indexes_counts:
                    td.indexes_count = all_indexes_counts[schema_name]
                elif has_filters:
                    page_schema_map[schema_name] = td

            if has_filters and page_schema_map:
                try:
                    from .vectorstore import get_pgvector_connection_string
                    conn_str = get_pgvector_connection_string(project_id)
                    if conn_str:
                        page_counts = batch_count_toolkit_indexes(
                            {sn: conn_str for sn in page_schema_map.keys()}
                        )
                        for sn, td in page_schema_map.items():
                            if sn in page_counts:
                                td.indexes_count = page_counts[sn]
                except Exception:
                    log.exception("Failed to populate page-slice indexes_count on filtered toolkit listing")
        except Exception:
            log.exception("Failed to populate indexes_count on toolkit listing")

        # Aggregate indexes total across the FULL filtered set (not just the page).
        # When any user filter is active we return `None` so the UI can hide the
        # aggregate — computing it would require a full-set pgvector scan on every
        # filter change, which is prohibitive on large projects.
        indexes_total = None if has_filters else (
            sum(all_indexes_counts.values()) if all_indexes_counts else 0
        )

        if sort_by == "name":
            reverse_name = sort_order.lower() == "desc"
            name_key = lambda x: (x.name or "").lower()
            # Pinned items first, then sort by name within each group
            pinned = [r for r in result if r.is_pinned]
            non_pinned = [r for r in result if not r.is_pinned]
            pinned.sort(key=name_key, reverse=reverse_name)
            non_pinned.sort(key=name_key, reverse=reverse_name)
            result = pinned + non_pinned
            result = result[offset:offset + limit]
        elif sort_by_author:
            reverse_author = sort_order.lower() == "desc"
            # Build author name lookup from the already pre-fetched authors_map
            author_name_map = {}
            for aid, adata in authors_map.items():
                display = (
                    adata.get('name')
                    or adata.get('email')
                    or str(adata.get('id', ''))
                )
                author_name_map[aid] = display.lower()

            def _author_sort_key(item):
                aid = getattr(item.author, 'id', None) if item.author else None
                return author_name_map.get(aid, '')
            # Pinned items first, then sort by author name
            pinned = [r for r in result if r.is_pinned]
            non_pinned = [r for r in result if not r.is_pinned]
            pinned.sort(key=_author_sort_key, reverse=reverse_author)
            non_pinned.sort(key=_author_sort_key, reverse=reverse_author)
            result = pinned + non_pinned
            result = result[offset:offset + limit]

        return {
            "rows": [serialize(i) for i in result],
            "total": total_count,
            "indexes_total": indexes_total,
        }


def toolkit_change_relation(
    project_id: int,
    toolkit_id: int,
    relation_data: dict,
    session=None
):
    """ Add or delete toolkit to the application version """
    from ..models.pd.tool import ToolUpdateRelationModel

    relation_data = ToolUpdateRelationModel.parse_obj(relation_data)

    session_is_created = False
    if session is None:
        session = db.get_project_schema_session(project_id)
        session_is_created = True

    try:
        parent_version = session.query(ApplicationVersion).filter(
            ApplicationVersion.id == relation_data.entity_version_id,
            ApplicationVersion.application_id == relation_data.entity_id,
        ).first()
        if parent_version and parent_version.status in ('published', 'embedded'):
            raise ToolkitChangeRelationError(
                f'Version id {parent_version.id} is {parent_version.status} '
                f'and can not be updated'
            )

        elitea_toolkit = session.query(EliteATool).filter(
            EliteATool.id == toolkit_id
        ).first()
        if not elitea_toolkit:
            raise ToolkitChangeRelationError(f"No such toolkit with id {toolkit_id}")

        elitea_tool_mapping = session.query(EntityToolMapping).filter(
            EntityToolMapping.tool_id == elitea_toolkit.id,
            EntityToolMapping.entity_version_id == relation_data.entity_version_id,
            EntityToolMapping.entity_id == relation_data.entity_id,
            EntityToolMapping.entity_type == relation_data.entity_type
        ).first()

        if elitea_tool_mapping and relation_data.has_relation:
            # Relation already exists - update selected_tools if provided
            if relation_data.selected_tools is not None:
                elitea_tool_mapping.selected_tools = relation_data.selected_tools
                session.flush()
                return {'has_relation': True, 'tool_id': toolkit_id, 'updated': True}
            else:
                raise ToolkitChangeRelationError(
                    f"Already exists relation with toolkit id {elitea_toolkit.id}"
                )
        elif not elitea_tool_mapping and not relation_data.has_relation:
            raise ToolkitChangeRelationError(
                f"Already removed relation with toolkit id {elitea_toolkit.id}"
            )
        else:
            if relation_data.has_relation:
                application_tool_to_application = EntityToolMapping(
                    tool_id=toolkit_id,
                    entity_version_id=relation_data.entity_version_id,
                    entity_id=relation_data.entity_id,
                    entity_type=relation_data.entity_type,
                    selected_tools=relation_data.selected_tools  # Set selected_tools from request
                )
                session.add(application_tool_to_application)
                session.flush()
            else:
                session.query(EntityToolMapping).filter(
                    EntityToolMapping.id == elitea_tool_mapping.id,
                ).delete()
                session.flush()

        return {'has_relation': relation_data.has_relation, 'tool_id': toolkit_id}
    finally:
        if session_is_created:
            session.commit()
            session.close()


def application_toolkit_change_relation(
    project_id: int,
    user_id: int,
    application_id: int,
    version_id: int,
    update_data: dict,
    session=None
):
    """ Add or delete agent/pipeline to the application version as a toolkit """
    from ..models.pd.application import ApplicationRelationModel

    update_data = ApplicationRelationModel.parse_obj(update_data)

    session_is_created = False
    if session is None:
        session = db.get_project_schema_session(project_id)
        session_is_created = True

    try:
        child_application_version = session.query(ApplicationVersion).filter(
            ApplicationVersion.id == version_id,
            ApplicationVersion.application_id == application_id
        ).first()

        # Allow removal even if child version doesn't exist (orphaned reference cleanup)
        if not child_application_version and update_data.has_relation:
            raise ToolkitChangeRelationError(
                f'Child application[{application_id}] version[{version_id}] not found'
            )

        # If removing a reference to a non-existent version, find and clean up the orphaned toolkit
        if not child_application_version and not update_data.has_relation:
            log.info(f"Cleaning up orphaned reference to application[{application_id}] version[{version_id}]")
            orphaned_toolkit = session.query(EliteATool).where(
                EliteATool.type == 'application',
                EliteATool.settings['application_id'].astext.cast(Integer) == application_id,
                EliteATool.settings['application_version_id'].astext.cast(Integer) == version_id
            ).first()

            if orphaned_toolkit:
                # Remove the mapping for the parent application version
                parent_application_version = session.query(ApplicationVersion).filter(
                    ApplicationVersion.id == update_data.version_id,
                    ApplicationVersion.application_id == update_data.application_id
                ).first()
                if parent_application_version:
                    session.query(EntityToolMapping).filter(
                        EntityToolMapping.tool_id == orphaned_toolkit.id,
                        EntityToolMapping.entity_version_id == parent_application_version.id,
                        EntityToolMapping.entity_id == parent_application_version.application_id
                    ).delete()
                    session.flush()
                    return {'ok': True, 'orphaned_cleanup': True}
            return {'ok': True, 'orphaned_cleanup': True}

        parent_application_version = session.query(ApplicationVersion).filter(
            ApplicationVersion.id == update_data.version_id,
            ApplicationVersion.application_id == update_data.application_id
        ).first()
        if not parent_application_version:
            raise ToolkitChangeRelationError(
                f'Application[{update_data.application_id}] version[{update_data.version_id}] not found'
            )

        if parent_application_version.status in ('published', 'embedded'):
            raise ToolkitChangeRelationError(
                f'Version id {parent_application_version.id} is {parent_application_version.status} '
                f'and can not be updated'
            )

        # When REMOVING a relation (has_relation=False), find the toolkit that is actually
        # linked to this parent via EntityToolMapping. This ensures we remove the correct mapping
        # even if there are multiple toolkits for the same child application.
        if not update_data.has_relation:
            application_toolkit = session.query(EliteATool).join(
                EntityToolMapping,
                EliteATool.id == EntityToolMapping.tool_id
            ).where(
                EliteATool.type == 'application',
                EliteATool.settings['application_id'].astext.cast(Integer) == application_id,
                EntityToolMapping.entity_id == parent_application_version.application_id,
                EntityToolMapping.entity_version_id == parent_application_version.id,
                EntityToolMapping.entity_type == ToolEntityTypes.agent,
            ).first()

            if not application_toolkit:
                # No toolkit linked to this parent - relation already removed or never existed
                return {'ok': True, 'already_removed': True}
        else:
            # --- Cycle + leaf-only validation at bind time (issue #5680) ---
            # Fail fast with a clear message when adding this child would create a circular
            # reference or nest a container agent. Here `application_id`/`version_id` is the
            # CHILD being added; `update_data.application_id` is the PARENT. This is best-effort
            # guidance — the authoritative gate is the version-resolution choke point — but it
            # catches the common case at the moment of the edit.
            from .publish_utils import (
                assert_no_invalid_nesting,
                collect_reachable_version_ids,
                SubAgentTreeError,
                MAX_SUB_AGENT_VALIDATION_DEPTH,
            )

            # Self-reference (belt-and-suspenders over the API-layer check).
            if application_id == update_data.application_id:
                raise ToolkitChangeRelationError(
                    f"Cannot bind an agent to itself: application_id={application_id}"
                )

            # Depth-aware nesting rule (issue #5778, relaxing #5680's absolute container ban).
            # The child being bound sits at TIER 2 under this (assumed tier-1) parent, so it MAY
            # itself be a container — what must hold is that its OWN subtree stays within the
            # 3-tier budget (its children must be tier-3 leaves). We validate the child's subtree
            # starting at depth=2 so a tier-3 container inside it is still rejected. This is
            # best-effort edit-time guidance; the authoritative gate is the version-resolution
            # choke point (chat_all.generate_application_version_payload), which re-walks from the
            # true selected root every turn and catches full-path violations the parent's real
            # ancestry might introduce.
            try:
                assert_no_invalid_nesting(
                    project_id, version_id,
                    session=session,
                    max_depth=MAX_SUB_AGENT_VALIDATION_DEPTH,
                    start_depth=2,
                )
            except SubAgentTreeError as exc:
                raise ToolkitChangeRelationError(str(exc)) from exc

            # New-edge cycle check: reject only if the exact (parent_app_id, parent_version_id)
            # pair is already reachable from the child's existing subtree (A/Va->B where B
            # already reaches A/Va). Version-aware check (issue #5719): a DIFFERENT version of
            # the parent app being reachable is NOT a cycle — the runtime chain terminates at a
            # leaf version, so two versions are distinct runtime termini.
            # This is NOT redundant with the walk's own cycle detection above — the new A->B
            # edge is not committed yet, so the walk cannot traverse it.
            reachable_versions = collect_reachable_version_ids(
                project_id, version_id, session=session,
                max_depth=MAX_SUB_AGENT_VALIDATION_DEPTH,
            )
            if (update_data.application_id, update_data.version_id) in reachable_versions:
                raise ToolkitChangeRelationError(
                    f"Adding this agent would create a circular reference: application "
                    f"{update_data.application_id} version {update_data.version_id} is already "
                    f"reachable from application {application_id}."
                )

            # When ADDING a relation (has_relation=True), first check if this parent already
            # has a relation to this child application (any version). This prevents duplicates
            # that can occur after version deletion with replacement.
            existing_relation = session.query(EliteATool).join(
                EntityToolMapping,
                EliteATool.id == EntityToolMapping.tool_id
            ).where(
                EliteATool.type == 'application',
                EliteATool.settings['application_id'].astext.cast(Integer) == application_id,
                EntityToolMapping.entity_id == parent_application_version.application_id,
                EntityToolMapping.entity_version_id == parent_application_version.id,
                EntityToolMapping.entity_type == ToolEntityTypes.agent,
            ).first()

            if existing_relation:
                # Parent already has a relation to this child app
                existing_version_id = existing_relation.settings.get('application_version_id')
                if existing_version_id == version_id:
                    # Same version - relation already exists
                    raise ToolkitChangeRelationError(
                        f"Already exists relation with toolkit id {existing_relation.id}"
                    )
                else:
                    # Different version - update the existing toolkit's version
                    parent_mapping = session.query(EntityToolMapping).where(
                        EntityToolMapping.tool_id == existing_relation.id,
                        EntityToolMapping.entity_id == parent_application_version.application_id,
                        EntityToolMapping.entity_version_id == parent_application_version.id,
                        EntityToolMapping.entity_type == ToolEntityTypes.agent,
                    ).first()
                    is_shared = session.query(EntityToolMapping).where(
                        EntityToolMapping.tool_id == existing_relation.id,
                        EntityToolMapping.id != parent_mapping.id,
                    ).first() is not None
                    if is_shared:
                        # The toolkit is linked to other parent versions too (e.g. copied by
                        # Save As Version): repoint only this parent's mapping (issue #7396)
                        target_toolkit = session.query(EliteATool).where(
                            EliteATool.type == 'application',
                            EliteATool.settings['application_id'].astext.cast(Integer) == application_id,
                            EliteATool.settings['application_version_id'].astext.cast(Integer) == version_id
                        ).first()
                        if not target_toolkit:
                            target_toolkit = EliteATool(
                                name=child_application_version.name,
                                type='application',
                                author_id=user_id,
                                settings={
                                    'application_id': application_id,
                                    'application_version_id': version_id
                                },
                            )
                            session.add(target_toolkit)
                            session.flush()
                        log.info(f"Repointing relation of version {parent_application_version.id} "
                                 f"from toolkit {existing_relation.id} to {target_toolkit.id}")
                        parent_mapping.tool_id = target_toolkit.id
                        session.flush()
                        return {'has_relation': True, 'tool_id': target_toolkit.id, 'updated_version': True}
                    log.info(f"Updating existing relation toolkit {existing_relation.id} "
                             f"from version {existing_version_id} to {version_id}")
                    new_settings = dict(existing_relation.settings)
                    new_settings['application_version_id'] = version_id
                    existing_relation.settings = new_settings
                    existing_relation.name = child_application_version.name
                    session.flush()
                    return {'has_relation': True, 'tool_id': existing_relation.id, 'updated_version': True}

            # No existing relation - find or create a toolkit for this (app_id, version_id)
            application_toolkit = session.query(EliteATool).where(
                EliteATool.type == 'application',
                EliteATool.settings['application_id'].astext.cast(Integer) == application_id,
                EliteATool.settings['application_version_id'].astext.cast(Integer) == version_id
            ).first()

            if not application_toolkit:
                # Create new toolkit for this specific application + version combination
                application_toolkit = EliteATool(
                    name=child_application_version.name,
                    type='application',
                    author_id=user_id,
                    settings={
                        'application_id': application_id,
                        'application_version_id': version_id
                    },
                )
                session.add(application_toolkit)
                session.flush()

        toolkit_relation_data = {
            'entity_id': parent_application_version.application_id,
            'entity_version_id': parent_application_version.id,
            'entity_type': ToolEntityTypes.agent,
            'has_relation': update_data.has_relation
        }

        result = toolkit_change_relation(
            project_id=project_id,
            toolkit_id=application_toolkit.id,
            relation_data=toolkit_relation_data,
            session=session
        )
        session.flush()
        return result
    finally:
        if session_is_created:
            session.commit()
            session.close()


def _transform_deprecated_tools_errors(validation_errors: list[dict]) -> list[dict]:
    """Collapses per-item Pydantic literal_error entries for selected_tools into a single human-readable error."""
    deprecated_tools = [
        err.get('input')
        for err in validation_errors
        if err.get('type') == 'literal_error' and 'selected_tools' in err.get('loc', ())
    ]

    result = []
    if deprecated_tools:
        invalid_names = ', '.join(f"'{t}'" for t in deprecated_tools if t is not None)
        result.append({
            'type': 'value_error',
            'loc': ('settings', 'selected_tools'),
            'input': deprecated_tools,
            'ctx': {'error': (
                f"the following tools are no longer available: {invalid_names}. "
                "Please remove them to continue."
            )},
        })

    for err in validation_errors:
        if err.get('type') == 'literal_error' and 'selected_tools' in err.get('loc', ()):
            continue
        result.append({
            'type': 'value_error',
            'loc': ('settings', *err.get('loc', [])),
            'input': err.get('input'),
            'ctx': {'error': err.get('msg', '')},
        })

    return result


def raise_validation_error_if_any(validation_errors: list[dict] | str, model):
    """Re-raises validation errors as Pydantic ValidationError, with improved messaging for deprecated selected_tools."""
    if isinstance(validation_errors, list):
        raise ValidationError.from_exception_data(
            model.__name__,
            _transform_deprecated_tools_errors(validation_errors),
        )
    else:
        raise ValueError(str(validation_errors))

def load_and_validate_toolkit_for_index(toolkit_config):
    toolkit_id = toolkit_config.get('id')
    if not toolkit_id:
        return None, None, ({"ok": False, "error": f"Toolkit id is missing for toolkit {toolkit_id}"}, 400)
    #
    pgvector_configuration = toolkit_config.get('settings', {}).get('pgvector_configuration')
    if not pgvector_configuration:
        return None, None, ({"ok": False, "error": f"PGVector configuration is missing for toolkit {toolkit_id}"}, 400)
    connection_string = pgvector_configuration.get('connection_string')
    if not connection_string:
        return None, None, ({"ok": False, "error": f"Connection string is missing in PGVector configuration for toolkit {toolkit_id}"}, 400)
    #
    return str(toolkit_id), connection_string, None

def validate_toolkit_for_index(toolkit_config):
    toolkit_schema, connection_string, error = load_and_validate_toolkit_for_index(toolkit_config)
    #
    if error:
        raise ValueError(error[0]['error'])
    #
    return toolkit_schema, connection_string


def get_toolkit_index_meta(session: Session, index_name: str, for_update: bool = False):
    query = session.query(EmbeddingStore).filter(
        EmbeddingStore.cmetadata['type'].astext == "index_meta",
        func.jsonb_extract_path_text(EmbeddingStore.cmetadata, 'collection') == index_name
    )
    # Callers that rewrite the whole cmetadata column lock the row so a concurrent run's write
    # cannot be silently reverted by a read-modify-write built on a pre-run snapshot.
    if for_update:
        query = query.with_for_update()
    #
    return query.first()


DEFAULT_TASK_DISCONNECTED_TIMEOUT_SEC = 7200

# Twin contract: the SDK ticks the run row and the meta row's `updated_on` on this
# cadence (elitea_sdk/tools/base_indexer_toolkit.py INDEX_RUN_HEARTBEAT_INTERVAL).
# Bump both together.
INDEX_RUN_HEARTBEAT_INTERVAL_SEC = 60
# A run with a live heartbeat is judged on missed ticks, not on the disconnect timeout.
# The multiple absorbs a worker briefly starved of its heartbeat thread.
HEARTBEAT_STALE_INTERVALS = 5
# Display-only horizon. Never use it to authorize superseding, stopping or deleting
# a run — see resolve_index_staleness.
HEARTBEAT_STALE_HORIZON_SEC = INDEX_RUN_HEARTBEAT_INTERVAL_SEC * HEARTBEAT_STALE_INTERVALS

# The promote/discard path in the SDK holds the meta row's FOR UPDATE across batched chunk
# deletes — seconds to minutes on large corpora — so every core-side FOR UPDATE bounds its
# wait and surfaces a retryable error instead of hanging a request or the scheduler tick.
INDEX_META_LOCK_TIMEOUT = "5s"
# Second attempt for a write whose failure would strand an already-dispatched worker: the
# first wait only proves someone holds the row, not that the hold is permanent.
INDEX_META_RETRY_LOCK_TIMEOUT = "15s"

INDEX_META_PRESERVED_KEYS = ("indexed", "updated", "total", "report", "indexed_chunks")
PREVIOUS_RUN_OUTCOME_KEYS = ("report", "skipped")


def lock_toolkit_index_meta(session: Session, index_name: str, lock_timeout: str = INDEX_META_LOCK_TIMEOUT):
    session.execute(text(f"SET LOCAL lock_timeout = '{lock_timeout}'"))
    try:
        return get_toolkit_index_meta(session, index_name, for_update=True)
    except OperationalError as error:
        raise IndexMetaLockTimeoutError(index_name) from error


UNDEFINED_TABLE_SQLSTATE = "42P01"


def error_sqlstate(error):
    """The driver's SQLSTATE, whichever driver raised it.

    psycopg2 exposes `.pgcode`; psycopg3 — which is what the PGVector path runs on —
    exposes `.sqlstate` and has no `.pgcode` at all, so reading either one alone is
    silently None for half the deployments.
    """
    orig = getattr(error, 'orig', None)
    return getattr(orig, 'pgcode', None) or getattr(orig, 'sqlstate', None)


def _is_undefined_table_error(error: ProgrammingError) -> bool:
    return error_sqlstate(error) == UNDEFINED_TABLE_SQLSTATE


def query_index_runs(session: Session, index_name: str, statuses=None, for_update: bool = False):
    """Read the collection's rows in elitea_index_runs; None when the table is not provisioned.

    The probe runs in a savepoint: an UndefinedTable caught inside an open FOR UPDATE
    transaction would leave it aborted and fail the legitimate meta write that follows.
    Only UndefinedTable means "pre-P2 world" — any other ProgrammingError (dropped
    column, lost grant) must abort the caller loudly: cancel treats None as
    not-run-aware and would fall back to the legacy collection-wide delete, wiping a
    promoted corpus over a transient query error.
    """
    savepoint = session.begin_nested()
    try:
        query = session.query(IndexRun).filter(IndexRun.collection == index_name)
        if statuses:
            query = query.filter(IndexRun.status.in_(statuses))
        if for_update:
            query = query.with_for_update()
        rows = query.all()
        savepoint.commit()
        return rows
    except ProgrammingError as error:
        savepoint.rollback()
        if not _is_undefined_table_error(error):
            raise
        return None


def resolve_index_run_timeout(meta) -> int:
    """The disconnect timeout the run was started with, stamped on the meta row so core and
    the SDK's stale-run sweep reclaim on the same threshold."""
    try:
        return int(meta.cmetadata.get('task_disconnected_timeout_sec')
                   or DEFAULT_TASK_DISCONNECTED_TIMEOUT_SEC)
    except (AttributeError, TypeError, ValueError):
        return DEFAULT_TASK_DISCONNECTED_TIMEOUT_SEC


def has_live_index_run(session: Session, index_name: str,
                       task_disconnected_timeout: int = DEFAULT_TASK_DISCONNECTED_TIMEOUT_SEC) -> bool:
    """Identity-free liveness probe shared by the failed-state writers and the dispatch guard.

    Freshness is part of the predicate: a pending row left behind by a killed worker is
    only reclaimed by the SDK sweep when a NEXT run starts, so suppression keyed on bare
    row presence would silence failures forever on an index that never runs again.
    """
    rows = query_index_runs(session, index_name, statuses=(INDEX_RUN_PENDING,))
    if not rows:
        return False
    now = time.time()
    return any(now - row.heartbeat <= task_disconnected_timeout for row in rows)


def get_pending_index_run_heartbeat(session: Session, index_name: str) -> Optional[float]:
    rows = query_index_runs(session, index_name, statuses=(INDEX_RUN_PENDING,))
    if not rows:
        return None
    return max(row.heartbeat for row in rows)


def get_pending_index_run_heartbeats(session: Session) -> Dict[str, float]:
    """Latest pending heartbeat per collection, in one query.

    The index list GET resolves staleness for every meta row it returns; asking
    per row would issue one query per index.
    """
    savepoint = session.begin_nested()
    try:
        rows = (
            session.query(IndexRun.collection, func.max(IndexRun.heartbeat))
            .filter(IndexRun.status == INDEX_RUN_PENDING)
            .group_by(IndexRun.collection)
            .all()
        )
        savepoint.commit()
        return {collection: heartbeat for collection, heartbeat in rows}
    except Exception as error:
        savepoint.rollback()
        # Nothing destructive keys on this read; it only picks which horizon the display
        # flag uses. Degrade to the updated_on rule rather than fail the whole list.
        log.warning(f"Could not read index run heartbeats "
                    f"(sqlstate={error_sqlstate(error)}); "
                    f"falling back to the updated_on staleness rule: {error}")
        return {}


def resolve_index_staleness(index_data_state: str, updated_on: float,
                            task_disconnected_timeout: int,
                            pending_heartbeat: Optional[float] = None,
                            heartbeat_horizon: Optional[int] = None) -> bool:
    """One staleness rule; the caller picks the horizon for what it is deciding.

    A registered run's heartbeat is the better signal when there is one. What it is
    judged against is NOT one number, because two different questions are asked of
    this row:

    * DISPLAY — "should the card still claim to be indexing?" Pass
      `heartbeat_horizon=HEARTBEAT_STALE_HORIZON_SEC`. Being wrong costs a
      misleading card for one poll.
    * CONTROL — "may this run be superseded, stopped or deleted?" Omit it, and the
      disconnect timeout applies. Being wrong here destroys a live run, and it must
      stay in step with `has_live_index_run`, which the dispatch guard uses: a
      shorter horizon here would let the scheduler kill a worker and then be refused
      the dispatch it killed it for, leaving the schedule due and re-firing.

    Rows with no pending run (crashed pre-heartbeat runs, the dispatch window) keep
    the disconnect-timeout rule either way, so their schedules are never starved.
    """
    if not index_data_state or index_data_state != IndexDataStatus.in_progress.value:
        return False
    if pending_heartbeat is not None:
        # max(), not the heartbeat alone: nothing ties a pending row to the meta row's
        # generation, and the pending row of an abandoned run OUTLIVES its worker — the
        # dispatch guard lets a reindex through, and only the SDK's sweep clears it,
        # inside index_meta_init after the new worker boots. Between dispatch and boot
        # the heartbeat on hand belongs to the DEAD run, so reading it alone reports a
        # just-dispatched reindex as reclaimable and arms an unguarded Delete.
        # `updated_on` is the signal that is certainly this generation's: dispatch seeds
        # it fresh. Neither signal can be advanced by a dead worker — the heartbeat's own
        # patch is gated on EXISTS(its own pending row) — so detection is unchanged, and
        # max() is monotone: it can only ever disarm, never arm.
        # `task_disconnected_timeout` is an unclamped vault secret; below the display
        # horizon it inverts the invariant the split depends on, arming Delete on a row
        # still rendering a live spinner. The floor goes on CONTROL rather than a ceiling
        # on display, because it only ever makes the destructive decision more patient.
        horizon = (
            max(task_disconnected_timeout, HEARTBEAT_STALE_HORIZON_SEC)
            if heartbeat_horizon is None else heartbeat_horizon
        )
        last_signal = max(pending_heartbeat, updated_on or 0)
        return time.time() - last_signal > horizon
    return is_index_stale(updated_on, index_data_state, task_disconnected_timeout)


def reject_index_dispatch_when_run_live(connection_string: str, toolkit_name_id: str,
                                        index_name: str, task_disconnected_timeout: int):
    """Advisory dispatch guard: refuse to dispatch over a live registered run.

    Deliberately lock-free — the SDK's registration INSERT (arbitrated by the partial
    unique index on elitea_index_runs) is the atomic backstop for the dispatch→registration
    window this guard cannot see. Stale rows never block: the next run's init sweep
    reclaims them.
    """
    with get_session_for_schema(connection_string, toolkit_name_id) as session:
        session.execute(text(f"SET LOCAL lock_timeout = '{INDEX_META_LOCK_TIMEOUT}'"))
        live = has_live_index_run(session, index_name, task_disconnected_timeout)
    if live:
        raise IndexRunInProgressError(
            index_name,
            f"An indexing run is already in progress for index '{index_name}'",
        )


INDEX_RUN_SUCCESS_STATES = ('completed', 'partly_indexed', 'scheduled_reindex')


def find_last_successful_run(history: list) -> Optional[dict]:
    for entry in reversed(history or []):
        if isinstance(entry, dict) and entry.get('state') in INDEX_RUN_SUCCESS_STATES:
            return entry
    return None


def derive_index_reindex_flag(index_data_status: dict) -> bool:
    """Server-side 'reindex' for events that carry no such key.

    The worker-synthesized failed event (a crashed or Stop-surviving index_data tool)
    has no 'reindex' key, and without it the notification renders first-index wording
    with no retention statement. Derived with the same success predicate as
    last_successful_run so the wording and the display field cannot drift. Best-effort:
    an unresolvable event keeps the first-index wording.
    """
    index_name = index_data_status.get('index_name')
    toolkit_config = index_data_status.get('toolkit_config')
    if not index_name or not toolkit_config:
        return False
    try:
        toolkit_name_id, connection_string = validate_toolkit_for_index(toolkit_config)
        with get_session_for_schema(connection_string, toolkit_name_id) as session:
            meta = get_toolkit_index_meta(session, index_name)
            if not meta:
                return False
            history_raw = meta.cmetadata.get('history', '[]')
        if isinstance(history_raw, list):
            history = history_raw
        else:
            history = json.loads(history_raw) if (history_raw or '').strip() else []
        return find_last_successful_run(history) is not None
    except Exception as error:
        log.warning(f"Could not derive the reindex flag for index_name={index_name}; "
                    f"keeping first-index wording: {error}")
        return False


def derive_index_indexed_chunks(index_data_status: dict) -> int:
    """Server-side 'indexed_chunks' for events that carry no such key.

    Workers older than the event-field whitelist fix drop the count on its way through the
    node interface, and the retention predicate reads it as "no searchable rows" — claiming
    a wipe over an index that still serves data. The meta row's count is only trustworthy
    where a run row proves a run-aware SDK owns the collection: a run-unaware SDK empties
    and rewrites the collection without ever recomputing the count, so its stored number
    describes a generation that may already be destroyed. Best-effort: an unresolvable
    event keeps 0 and the message stays silent about retention.
    """
    index_name = index_data_status.get('index_name')
    toolkit_config = index_data_status.get('toolkit_config')
    if not index_name or not toolkit_config:
        return 0
    try:
        toolkit_name_id, connection_string = validate_toolkit_for_index(toolkit_config)
        with get_session_for_schema(connection_string, toolkit_name_id) as session:
            if not query_index_runs(session, index_name):
                return 0
            meta = get_toolkit_index_meta(session, index_name)
            if not meta:
                return 0
            return int(meta.cmetadata.get('indexed_chunks') or 0)
    except Exception as error:
        log.warning(f"Could not derive indexed_chunks for index_name={index_name}; "
                    f"claiming no retained data: {error}")
        return 0


def should_suppress_index_failure_notification(index_data_status: dict) -> bool:
    """Notify fence for 'failed' index events — deliberately NOT the failure-writer predicate.

    Suppress ONLY on a 'cancelled' meta row for a resolved schema+collection: a Stop flips
    the row to 'cancelled' and its run rows out of 'pending', so this is the sole positive
    evidence that the generation the event describes was deliberately ended, and it is what
    keeps a Stop-survivor's worker-synthesized failed event from reading as a real failure.

    A live pending run row is NOT part of the predicate, unlike the failed-state writers
    below: those defend a SHARED row a live run is still writing, whereas losing a
    notification loses the failure itself — for a scheduled run it is the only push channel.
    Keyed on pending rows this fence swallowed a run's own failure whenever its staged-row
    discard failed (the row stays 'pending'), and every failure concurrent with a foreign
    live run. A duplicate notification is the accepted price.

    Everything unresolvable NOTIFIES: the scheduler's start-failure payload carries no
    toolkit_config and is the only notification a credential-failed scheduled reindex
    produces.
    """
    index_name = index_data_status.get('index_name')
    toolkit_config = index_data_status.get('toolkit_config')
    if not index_name or not toolkit_config:
        return False
    try:
        toolkit_name_id, connection_string = validate_toolkit_for_index(toolkit_config)
        with get_session_for_schema(connection_string, toolkit_name_id) as session:
            meta = get_toolkit_index_meta(session, index_name)
            return bool(meta) and meta.cmetadata.get('state') == IndexDataStatus.cancelled.value
    except Exception as error:
        log.warning(f"Index failure notification fence could not resolve index_name={index_name}; "
                    f"notifying: {error}")
        return False


def reset_or_create_toolkit_index_meta(connection_string: str, toolkit_name_id: str, index_name: str, default: dict,
                                       lock_timeout: str = INDEX_META_LOCK_TIMEOUT):
    with get_session_for_schema(connection_string, toolkit_name_id) as session:
        meta = lock_toolkit_index_meta(session, index_name, lock_timeout)
        if meta:
            history_raw = meta.cmetadata.get("history", "[]")
            try:
                history = json.loads(history_raw) if history_raw.strip() else []
            except (json.JSONDecodeError, TypeError):
                log.warning(f"Failed to load index history: {history_raw}. Setting to empty list.")
                history = []
            #
            # The previous run's promoted counts/report stay readable until the new run
            # finishes — the reset replaces every platform-owned key but never the
            # measurements, and a stale error must not survive into the in-progress row.
            # The history entry stays the per-run reset stub: carrying the preserved
            # measurements into it would render a completed-looking breakdown for a run
            # that has indexed nothing yet.
            preserved = {
                key: meta.cmetadata[key]
                for key in INDEX_META_PRESERVED_KEYS
                if key in meta.cmetadata
            }
            merged = {**default, **preserved}
            merged.pop('error', None)
            history.append(dict(default))
            meta.cmetadata = {**merged, "history": json.dumps(history)}
        else:
            # create new index meta with history containing only current initial state
            meta = EmbeddingStore(
                id=uuid4(),
                document=f"index_meta_{index_name}",
                cmetadata={**default, "history": json.dumps([default])}
            )
            session.add(meta)
        # save all changes
        session.commit()


def update_toolkit_index_meta_history_with_failed_state(connection_string: str, toolkit_id,
                                                        index_name: str, error: str,
                                                        initiator=None) -> dict:
    """Flip the row to failed and append a history entry; returns the write outcome.

    The caller gates its failure notification on the returned outcome — suppression must
    key on this writer's locked-read decision, never on a separate unlocked pre-check.
    """
    with get_session_for_schema(connection_string, str(toolkit_id)) as session:
        meta = lock_toolkit_index_meta(session, index_name)
        if not meta:
            log.warning(f"No metadata found for index_name={index_name}, cannot update failed state and history")
            return {'flipped': False, 'skipped_live_run': False}
        # Identity-free guard: any live registered run suppresses the flip — the event's
        # task_id has no reliable provenance (a second dispatch overwrites the row's id
        # before the first worker reads it), so no identity comparison is sound. Deliberately
        # narrower than update_toolkit_index_meta_failed_state: no cancelled-meta skip here,
        # because this writer APPENDS a history entry rather than popping history[-1], and a
        # cron credential failure on a days-old cancelled row is new information that must
        # still flip and notify.
        if has_live_index_run(session, index_name, resolve_index_run_timeout(meta)):
            log.info(f"Skipping failed-state history write for index_name={index_name}: "
                     f"a live indexing run is registered")
            return {'flipped': False, 'skipped_live_run': True}
        current_metadata = meta.cmetadata.copy()
        current_metadata['state'] = 'failed'
        # The failure is an attempt of its own: it starts and ends now (the run entries' own
        # created_on/updated_on). An inherited created_on puts it under the previous run in
        # Toolkit History, which then shows that run's text and duration instead of this one.
        current_metadata['created_on'] = current_metadata['updated_on'] = time.time()
        current_metadata['error'] = error
        history_raw = current_metadata.pop("history", "[]")
        try:
            history = json.loads(history_raw) if history_raw.strip() else []
        except (json.JSONDecodeError, TypeError):
            log.warning(f"Failed to load index history: {history_raw}. Setting to empty list.")
            history = []
        #
        current_metadata['reindex'] = find_last_successful_run(history) is not None
        if initiator is not None:
            current_metadata['initiator'] = str(initiator)
        # The failure entry must not alias the previous run: an inherited conversation_id
        # groups it under that run in Toolkit History, hiding its error.
        current_metadata['task_id'] = None
        current_metadata['conversation_id'] = None
        history.append({
            key: value for key, value in current_metadata.items() if key not in PREVIOUS_RUN_OUTCOME_KEYS
        })
        current_metadata['history'] = json.dumps(history)
        meta.cmetadata = current_metadata
        session.commit()
        log.debug(f"Updated failed state for index_name={index_name} and add to history")
        return {
            'flipped': True,
            'skipped_live_run': False,
            'reindex': current_metadata['reindex'],
            'indexed': current_metadata.get('indexed', 0),
            'updated': current_metadata.get('updated', 0),
            'indexed_chunks': current_metadata.get('indexed_chunks', 0),
        }


def update_toolkit_index_meta_failed_state(connection_string: str, toolkit_name_id: str, index_name: str, error: str):
    """
    Update only the current state of index metadata to failed without touching history.

    This is used when an error occurs after SDK has already updated metadata,
    to avoid duplicate history entries while still preserving the latest error.

    Args:
        connection_string: Database connection string
        toolkit_name_id: Toolkit schema name
        index_name: Name of the index
        error: Error message to store
    """
    with get_session_for_schema(connection_string, toolkit_name_id) as session:
        meta = lock_toolkit_index_meta(session, index_name)
        if meta:
            # Identity-free guard inside the locked read: any live registered run suppresses
            # the flip — the event's task_id has no reliable provenance, and on a genuine
            # failure the SDK's own failed write lands before the event, so the flip stays
            # live exactly for rows with no registered run (pre-P2 rows, the
            # dispatch→registration window, late callbacks after discard).
            if has_live_index_run(session, index_name, resolve_index_run_timeout(meta)):
                log.info(f"Skipping failed-state write for index_name={index_name}: "
                         f"a live indexing run is registered")
                return
            # A Stop flips run rows to 'cancelled', so the pending probe alone cannot
            # protect cancel's snapshot from the worker-synthesized late failed event —
            # unguarded it would flip cancelled→failed and pop cancel's history[-1].
            if meta.cmetadata.get('state') == IndexDataStatus.cancelled.value:
                log.info(f"Skipping failed-state write for index_name={index_name}: "
                         f"the run was cancelled")
                return
            # Update only state, updated_on, and error - preserve history as-is
            current_metadata = meta.cmetadata.copy()
            current_metadata['state'] = 'failed'
            current_metadata['updated_on'] = time.time()
            current_metadata['error'] = error

            # Check if the last history entry is the initial in_progress state with same created_on
            # If so, replace it with the failed state instead of keeping both
            history_raw = current_metadata.get("history", "[]")
            try:
                history = json.loads(history_raw) if history_raw.strip() else []
            except (json.JSONDecodeError, TypeError):
                log.warning(f"Failed to load index history: {history_raw}. Setting to empty list.")
                history = []

            if history:
                last_entry = history[-1]
                # Check if last entry is in_progress with same created_on (initial state from start_index_task)
                if (last_entry.get('state') == 'in_progress' and
                    last_entry.get('created_on') == current_metadata.get('created_on')):
                    # Remove the last in_progress entry and append current failed state instead
                    history.pop()
                    meta_copy = {
                        key: value for key, value in current_metadata.items()
                        if key != 'history' and key not in PREVIOUS_RUN_OUTCOME_KEYS
                    }
                    history.append(meta_copy)
                    current_metadata['history'] = json.dumps(history)
                    log.debug(
                        f"Replaced in_progress history entry with failed state for index_name={index_name}"
                    )

            meta.cmetadata = current_metadata
            session.commit()
            log.debug(f"Updated failed state for index_name={index_name} without touching history")
        else:
            log.warning(f"No metadata found for index_name={index_name}, cannot update failed state")


def _as_index_configuration_dict(value) -> dict:
    if isinstance(value, str):
        try:
            value = json.loads(value) if value.strip() else {}
        except (json.JSONDecodeError, TypeError):
            log.warning(f"Failed to decode index configuration: {value}. Setting to empty dict.")
            value = {}
    #
    return dict(value) if isinstance(value, dict) else {}


def index_configuration_sha256(configuration) -> str:
    """The fingerprint a save sends back to show the configuration has not changed since it was read."""
    stored = _as_index_configuration_dict(configuration)
    return sha256(json.dumps(stored, sort_keys=True).encode('utf-8')).hexdigest()


def build_index_configuration(tool_params, index_name: str = None) -> dict:
    """
    Normalize an index configuration payload into the shape the scheduler expects.

    Scheduled runs pass cmetadata['index_configuration'] straight into start_index_task, which
    subscripts it immediately, so the stored value has to be a dict. Older migration scripts
    wrote JSON strings, hence the tolerance on the input.

    index_name identifies which collection a run writes into, so it is taken from the caller's
    authoritative source rather than trusted from the payload: the configuration form hides it as
    immutable and never sends it back, and a payload naming a different index would aim the next
    scheduled run at that other index's collection and metadata.
    """
    configuration = _as_index_configuration_dict(tool_params)
    #
    if index_name:
        configuration['index_name'] = index_name
    #
    return configuration


def save_toolkit_index_configuration(
        connection_string: str, toolkit_name_id: str, index_name: str,
        tool_params, task_disconnected_timeout: int, expected_sha256: str = None,
) -> dict:
    """
    Persist only the index configuration, leaving the rest of the index metadata as-is.

    A sibling of update_toolkit_index_meta_failed_state rather than a branch of
    reset_or_create_toolkit_index_meta: that one replaces the whole row and appends a history
    entry, which would show up in the UI as a phantom run. Saving a configuration is not a run,
    so state, history, task_id, report, error and the timestamps must survive untouched -
    updated_on in particular drives both list ordering and is_index_stale.

    The live-run check and the write share one transaction and take a row lock, because the write
    rewrites the whole cmetadata column: a run starting between an unlocked check and this commit
    would have its state, task_id and created_on reverted, leaving the UI showing a finished index
    while a worker is still going and no task_id to stop it with. A run that stopped reporting
    never writes again, so staleness reopens the row rather than locking edits out forever.

    Returns the stored configuration so the caller can echo it back to the client.
    """
    with get_session_for_schema(connection_string, toolkit_name_id) as session:
        meta = lock_toolkit_index_meta(session, index_name)
        if not meta:
            log.warning(f"No metadata found for index_name={index_name}, cannot save index configuration")
            return None
        #
        current_metadata = meta.cmetadata.copy()
        state = current_metadata.get('state', '')
        if state == 'in_progress' and not is_index_stale(
                current_metadata.get('updated_on', 0), state, task_disconnected_timeout):
            raise IndexRunInProgressError(index_name)
        if expected_sha256 and expected_sha256.lower() != index_configuration_sha256(
                current_metadata.get('index_configuration')):
            raise IndexConfigurationChangedError(index_name)
        #
        configuration = build_index_configuration(tool_params, index_name)
        current_metadata['index_configuration'] = configuration
        meta.cmetadata = current_metadata
        session.commit()
        log.debug(f"Saved index configuration for index_name={index_name}")
        #
        return configuration


def ensure_pgvector_schema_and_tables(connection_string: str, schema: str, vector_dimension: int = None):
    import sqlalchemy
    from sqlalchemy import create_engine, text, CheckConstraint, Column, String, ForeignKey, Index
    from sqlalchemy.dialects.postgresql import UUID, JSONB, JSON, DOUBLE_PRECISION
    from sqlalchemy.orm import declarative_base, relationship, Session
    from sqlalchemy.schema import CreateSchema
    from pgvector.sqlalchemy import Vector

    # Models below qualify the schema explicitly, so the untranslated engine is correct.
    engine = _get_pgvector_engine(connection_string)
    with engine.begin() as conn:
        conn.execute(CreateSchema(schema, if_not_exists=True))

    Base = declarative_base()

    class CollectionStore(Base):
        __tablename__ = "langchain_pg_collection"
        __table_args__ = {"schema": schema}

        uuid = Column(UUID(as_uuid=True), primary_key=True, default=uuid4)
        name = Column(String, nullable=False, unique=True)
        cmetadata = Column(JSON)

        embeddings = relationship(
            "EmbeddingStore",
            back_populates="collection",
            passive_deletes=True,
        )

    class EmbeddingStore(Base):
        __tablename__ = "langchain_pg_embedding"
        __table_args__ = {"schema": schema}

        id = Column(String, primary_key=True)
        collection_id = Column(
            UUID(as_uuid=True),
            ForeignKey(f"{schema}.langchain_pg_collection.uuid", ondelete="CASCADE"),
        )
        collection = relationship(CollectionStore, back_populates="embeddings")
        embedding = Column(Vector(vector_dimension))
        document = Column(String, nullable=True)
        cmetadata = Column(JSONB, nullable=True)

        __table_args__ = (
            Index(
                "ix_cmetadata_gin",
                "cmetadata",
                postgresql_using="gin",
                postgresql_ops={"cmetadata": "jsonb_path_ops"},
            ),
            {"schema": schema},
        )

    # DDL twin of models.indexer.IndexRun (canonical definition in the elitea-sdk —
    # see the twin-contract note there). The partial unique index arbitrates the SDK's
    # registration ON CONFLICT, so its name and predicate come from the shared constants.
    class IndexRunStore(Base):
        __tablename__ = "elitea_index_runs"

        run_id = Column(String, primary_key=True)
        collection = Column(String, nullable=False)
        status = Column(String, nullable=False, server_default=INDEX_RUN_PENDING)
        task_id = Column(String, nullable=True)
        started_on = Column(DOUBLE_PRECISION, nullable=False)
        heartbeat = Column(DOUBLE_PRECISION, nullable=False)
        promoted_on = Column(DOUBLE_PRECISION, nullable=True)

        __table_args__ = (
            Index(
                INDEX_RUN_LIVE_INDEX_NAME,
                "collection",
                unique=True,
                postgresql_where=text(INDEX_RUN_LIVE_INDEX_PREDICATE),
            ),
            Index("ix_elitea_index_runs_collection", "collection"),
            CheckConstraint(
                "status IN ({})".format(", ".join(f"'{status}'" for status in INDEX_RUN_STATUSES)),
                name="ck_elitea_index_runs_status",
            ),
            {"schema": schema},
        )

    Base.metadata.create_all(engine)


_ENSURED_SCHEMAS = set()
_ENSURED_SCHEMAS_LOCK = threading.Lock()


def get_session_for_schema(connection_string: str, schema: str):
    # DDL is idempotent but costs reflection round-trips, so run it once per schema
    # instead of on every session. Assumes no live path drops these schemas.
    key = (connection_string, schema)
    if key not in _ENSURED_SCHEMAS:
        with _ENSURED_SCHEMAS_LOCK:
            if key not in _ENSURED_SCHEMAS:
                ensure_pgvector_schema_and_tables(connection_string, schema)
                _ENSURED_SCHEMAS.add(key)
    # A session-level SET search_path leaks to other clients through PgBouncer
    # transaction pooling, so the schema is applied at SQL compile time instead.
    # Raw text() SQL is not translated and must qualify the schema explicitly.
    # This view shares the cached engine's pool, so schemas do not multiply pools.
    engine = _get_pgvector_engine(connection_string).execution_options(
        schema_translate_map={None: schema}
    )
    return Session(engine)


def start_index_task(task_node, data, sio_event, initiator=InitiatorType.user, admission=None):
    """
    Start an index task with proper metadata

    Args:
        task_node: The task node to start the task on
        data: Task data including toolkit_config, project_id, etc.
        sio_event: Socket.IO event name
        initiator: Initiator type ('user', 'llm', 'schedule'). If None, will be inferred.
        admission: the governed admission request of the caller (#7229, ``index_on_demand``); None when governance is
            off. A dispatch without one is refused under enforce.
    """

    toolkit_config = data.get('toolkit_config', {})
    project_id = data.get('project_id')
    chat_project_id = data.get('chat_project_id')
    tool_name = data.get('tool_name')
    tool_params = data.get('tool_params', '{}')
    if isinstance(tool_params, str):
        tool_params = json.loads(tool_params)

    # Guard before dispatch: a rejection after start_task would leave a live task to kill
    # best-effort, re-creating the concurrent-run problem at dispatch time.
    index_name = tool_params.get('index_name')
    toolkit_name_id, connection_string = validate_toolkit_for_index(toolkit_config)
    try:
        task_disconnected_timeout = int(
            VaultClient(project_id).get_secrets().get(
                'task_disconnected_timeout_sec', DEFAULT_TASK_DISCONNECTED_TIMEOUT_SEC
            )
        )
    except Exception as e:
        log.warning(f"Failed to read task_disconnected_timeout_sec for project {project_id}: {e}")
        task_disconnected_timeout = DEFAULT_TASK_DISCONNECTED_TIMEOUT_SEC
    reject_index_dispatch_when_run_live(
        connection_string, toolkit_name_id, index_name, task_disconnected_timeout
    )

    #
    task_kwargs = deepcopy(data)
    stream_id = task_kwargs.pop('stream_id', None)
    message_id = task_kwargs.pop('message_id', None)
    question_id = task_kwargs.pop('question_id', None)
    task_kwargs['tool_params'] = tool_params
    #
    task_id = task_node.start_task(
        "indexer_test_toolkit_tool",
        args=[stream_id, message_id],
        kwargs=task_kwargs,
        pool="agents",
        admission=admission,
        meta={
            "task_name": "indexer_test_toolkit_tool",
            "project_id": project_id,
            "chat_project_id": chat_project_id,
            "message_id": message_id,
            "question_id": question_id,
            "sio_event": sio_event,
            "initiator": str(initiator),
            "toolkit_config": toolkit_config,
            "tool_name": tool_name,
            "tool_params": tool_params,
            "user_input_preview": f"test tool {tool_name} (toolkit {data.get('toolkit_id')}): {tool_params}"[:100],
            "user_id": task_kwargs.get('user_id', ''),
            "deployment_url": task_kwargs.get('deployment_url', ''),
            "project_auth_token": task_kwargs.get('project_auth_token', ''),
            "user_context": {
                "user_id": task_kwargs.get("user_id", None),
                "project_id": project_id,
            },
        },
    )

    # Handle pool saturation: start_task returns None when no workers available
    if task_id is None:
        log.warning(
            "Pool 'agents' saturated - no workers available for project_id=%s",
            project_id
        )
        raise PoolSaturationError(pool="agents", retry_after=5)

    #
    # Save index_meta data for index_data tool
    created_on = time.time()
    cmetadata = {
        "collection": index_name,
        "type": "index_meta",
        "indexed": 0,
        "updated": 0,
        # Seeded here, not left to the worker's first heartbeat: the row goes in_progress
        # at dispatch but the worker takes tens of seconds to boot, and until this key
        # exists the list shows the previous run's counts beside a live spinner.
        "run_chunks": 0,
        "state": "in_progress",
        "index_configuration": build_index_configuration(tool_params, index_name),
        "created_on": created_on,
        "updated_on": created_on,
        "task_id": task_id,
        "conversation_id": data.get('conversation_id', None),
        "toolkit_id": int(toolkit_name_id),
        "initiator": str(initiator),
        # The SDK's stale-run sweep reads its timeout from the meta row so both sides
        # reclaim on the same threshold; tool_params is persisted verbatim as
        # index_configuration and must not carry it.
        "task_disconnected_timeout_sec": task_disconnected_timeout,
    }
    try:
        try:
            reset_or_create_toolkit_index_meta(connection_string, toolkit_name_id, index_name, cmetadata)
        except IndexMetaLockTimeoutError:
            log.warning(f"Index meta write for index_name={index_name} timed out on the lock; "
                        f"retrying with lock_timeout={INDEX_META_RETRY_LOCK_TIMEOUT}")
            reset_or_create_toolkit_index_meta(
                connection_string, toolkit_name_id, index_name, cmetadata,
                lock_timeout=INDEX_META_RETRY_LOCK_TIMEOUT,
            )
    except Exception:  # pylint: disable=W0703
        # The worker is already dispatched, and every failure of this write leaves it
        # reindexing against the previous run's meta row — a dropped connection at the
        # COMMIT strands it exactly as a lock timeout does — so kill the task whatever
        # the cause, before the refusal reaches the caller.
        log.error(f"Index meta write for index_name={index_name} failed; "
                  f"stopping dispatched task {task_id}")
        try:
            task_node.stop_task(task_id)
        except Exception as stop_error:  # pylint: disable=W0703
            log.warning(f"Could not stop task {task_id} after a failed index meta write: {stop_error}")
        raise
    #
    return task_id


def handle_index_data_failure(ctx, event_data: dict):
    """
    Handle index_data tool failure by updating metadata with failed status.

    This function is called when index_data fails (either before SDK or after SDK has updated metadata).
    It uses a lightweight update that doesn't touch history to avoid duplicates.

    Args:
        ctx: Pylon context
        event_data: Event data containing task_id, index_name, error, toolkit_config, etc.
    """
    try:
        task_id = event_data.get('task_id')
        index_name = event_data.get('index_name')
        error = event_data.get('error')
        toolkit_config = event_data.get('toolkit_config', {})

        if not index_name:
            log.error(f"Missing required fields in index_data failure event: {event_data}")
            return

        log.debug(f"Handling index_data failure for task_id={task_id}, index_name={index_name}")

        # Validate toolkit for index to get connection string and toolkit_name_id
        toolkit_name_id, connection_string = validate_toolkit_for_index(toolkit_config)

        # Update only the failed state without touching history
        update_toolkit_index_meta_failed_state(connection_string, toolkit_name_id, index_name, error)
        log.debug(f"Updated failed state for index_name={index_name}, task_id={task_id}")

    except Exception as e:
        log.exception(f"Failed to handle index_data failure event: {e}")


def _stamp_index_task_id(connection_string: str, toolkit_name_id: str, index_name: str,
                         task_id: str, created_at, lock_timeout: str = INDEX_META_LOCK_TIMEOUT) -> bool:
    """Claim the meta row's empty task_id under the row lock.

    The read has to be the LOCKED read: this is a read-modify-write of the whole
    cmetadata column, and on a pre-lock snapshot it silently reverts whatever
    committed in between — including a cancel, whose embeddings are already gone
    by then, leaving a row that reports chunks it no longer has.
    """
    with get_session_for_schema(connection_string, toolkit_name_id) as session:
        meta = lock_toolkit_index_meta(session, index_name, lock_timeout=lock_timeout)
        if not meta:
            log.warning(f"No metadata found for index_name={index_name}")
            return False

        current_metadata = meta.cmetadata.copy()
        # `updated_on` is deliberately NOT written here: the run heartbeat owns it
        # and advances it every interval, and the event carries the run-START
        # timestamp, which would drag it backwards.
        if current_metadata.get('task_id') is None and current_metadata.get('created_on') == created_at:
            current_metadata['task_id'] = task_id
            meta.cmetadata = current_metadata
            session.commit()
            log.debug(f"Set task_id={task_id} for index_name={index_name}")
            return True

        log.debug(f"Skipping task_id update for index_name={index_name}: "
                  f"task_id={current_metadata.get('task_id')}, "
                  f"created_on={current_metadata.get('created_on')}, event_created_at={created_at}")
        return False


def ensure_index_data_has_task_id(ctx, event_data: dict):
    """
    Ensure task_id is set in cmetadata for an index.

    Simple function that only updates task_id if it's missing (None or not set).

    Args:
        ctx: Pylon context
        event_data: Event data containing task_id, index_name, toolkit_config
    """
    try:
        task_id = event_data.get('task_id')
        index_name = event_data.get('index_name')
        toolkit_config = event_data.get('toolkit_config', {})
        created_at = event_data.get('created_at')

        if not task_id or not index_name:
            log.error(f"Missing task_id or index_name in event: {event_data}")
            return

        # Get connection details
        toolkit_name_id, connection_string = validate_toolkit_for_index(toolkit_config)

        try:
            _stamp_index_task_id(connection_string, toolkit_name_id, index_name, task_id, created_at)
        except IndexMetaLockTimeoutError:
            # A row left without a task_id cannot be stopped from the UI, and Stop
            # then deletes the embeddings while the worker keeps indexing — worth a
            # second, longer wait the way the dispatch write takes one.
            log.warning(f"task_id stamp for index_name={index_name} timed out on the lock; "
                        f"retrying with lock_timeout={INDEX_META_RETRY_LOCK_TIMEOUT}")
            _stamp_index_task_id(connection_string, toolkit_name_id, index_name, task_id, created_at,
                                 lock_timeout=INDEX_META_RETRY_LOCK_TIMEOUT)

    except Exception as e:
        log.exception(f"Failed to ensure task_id for index: {e}")


def should_trigger_scheduled_index(running_state, stale_retry: bool) -> bool:
    """Whether the index scheduler may dispatch over the row's current state.

    Any terminal state triggers. An in_progress row triggers only when the caller
    established it is stale (see is_index_stale): a worker that died without a
    terminal write must not starve its schedule forever, but a fresh run keeps
    its slot.
    """
    if not running_state:
        return False
    return running_state.lower() != 'in_progress' or bool(stale_retry)


def is_index_stale(updated_on: float, index_data_state: str, task_disconnected_timeout: int) -> bool:
    """
    Determine if an index task is stale (hasn't been updated within the timeout period).

    Returns:
    - stale=False: Task finished OR task is in_progress and was recently updated
    - stale=True: Task is in_progress but hasn't been updated for too long

    Args:
        updated_on: Timestamp when the task was last updated (Unix timestamp)
        index_data_state: Current state of the index (e.g., "in_progress", "completed", "failed")
        task_disconnected_timeout: Timeout in seconds after which task is considered stale

    Returns:
        bool: True if task is stale, False otherwise
    """""
    # If state is not "in_progress", the task is finished - not stale
    if index_data_state != "in_progress":
        return False

    # Check if task hasn't been updated for too long
    current_time = time.time()
    time_since_update = current_time - updated_on

    return time_since_update > task_disconnected_timeout


def _cancel_index_meta_in_session(session, index_name: str, expected_task_id: Optional[str],
                                  delete_embeddings: bool, require_in_progress: bool,
                                  expected_created_on: Optional[float],
                                  retain_run_chunks: bool = False) -> bool:
    """Core cancel write against an already-open session. See cancel_toolkit_index_meta."""
    meta = lock_toolkit_index_meta(session, index_name)
    if not meta:
        log.debug(f"No index_meta to cancel for index_name={index_name}")
        return False
    #
    current_state = meta.cmetadata.get("state")
    if require_in_progress and current_state != IndexDataStatus.in_progress.value:
        log.debug(f"Skipping cancel for index_name={index_name}: state is '{current_state}', not in_progress")
        return False
    #
    if expected_task_id is not None:
        row_task_id = meta.cmetadata.get("task_id")
        # created_on is refreshed at every run start, so a match proves the row belongs
        # to the stopping run whatever task_id it carries. Both sides are the same float
        # over JSON — the tolerance only absorbs serialization drift; anything larger
        # would let a Stop for run A claim a run B started moments later.
        created_on_matches = None
        if expected_created_on is not None:
            row_created_on = meta.cmetadata.get("created_on")
            try:
                if row_created_on is not None:
                    created_on_matches = abs(float(row_created_on) - float(expected_created_on)) <= 0.05
            except (TypeError, ValueError):
                pass
        if row_task_id not in (None, expected_task_id):
            # A mismatched task_id can be a stale leftover adopted from a zombie
            # in_progress row (crashed run) — created_on match overrides it.
            if created_on_matches is not True:
                log.debug(f"Skipping cancel for index_name={index_name}: "
                          f"task_id mismatch (row={row_task_id}, expected={expected_task_id})")
                return False
        elif row_task_id is None and created_on_matches is False:
            # Null task_id (agent path): a reused index_name may be a NEWER run, so only
            # a confirmed mismatch skips. Warning, not debug — this fires spuriously if
            # any writer other than the SDK ever lands last on a null-id row.
            log.warning(f"Skipping cancel for index_name={index_name}: created_on mismatch "
                        f"(row={meta.cmetadata.get('created_on')}, expected={expected_created_on}) - likely a newer run")
            return False
    #
    # Run ids are read before task_id is nulled, and the whole cancel — meta snapshot,
    # run-row tombstones, chunk deletes — commits as ONE transaction under the meta row's
    # lock (lock order meta → run rows → chunk rows, matching the SDK's promote/discard,
    # so a queued cancel re-evaluates after promote commits and deletes nothing).
    try:
        run_rows = query_index_runs(session, index_name, for_update=True)
    except OperationalError as error:
        raise IndexMetaLockTimeoutError(index_name) from error
    pending_run_ids = [
        row.run_id for row in (run_rows or []) if row.status == INDEX_RUN_PENDING
    ]
    #
    meta.cmetadata["state"] = IndexDataStatus.cancelled.value
    meta.cmetadata["task_id"] = None
    meta.cmetadata["updated_on"] = time.time()
    history_raw = meta.cmetadata.pop("history", "[]")
    try:
        history = json.loads(history_raw) if history_raw.strip() else []
        # replace the last history item with updated metadata
        if history and isinstance(history, list):
            history[-1] = meta.cmetadata
        else:
            history = [meta.cmetadata]
    except (json.JSONDecodeError, TypeError):
        log.warning(f"Failed to load index history: {history_raw}. Create new with only current item.")
        history = [meta.cmetadata]
    #
    # The legacy clean below empties the collection, and every retention surface (the
    # cancelled banner, the unblocked search) reads indexed_chunks — which no cancel path
    # recomputes and the reset even preserves — so the count is zeroed in the same
    # transaction that destroys the rows it describes.
    legacy_collection_clean = delete_embeddings and not run_rows
    if legacy_collection_clean:
        meta.cmetadata["indexed_chunks"] = 0
    #
    meta.cmetadata["history"] = json.dumps(history)
    #
    # The tombstone outlives a best-effort stop_task: a surviving worker's promote aborts
    # on the cancelled status, and an in-flight write landing after the delete stays
    # invisible until the next run's sweep reclaims it.
    for row in run_rows or []:
        if row.status == INDEX_RUN_PENDING:
            row.status = INDEX_RUN_CANCELLED
    #
    discard_staged_generation = delete_embeddings and bool(run_rows) and not retain_run_chunks
    if discard_staged_generation:
        # No collection conjunct: multi-index chunks carry appended collections ("a;b"),
        # so a collection anchor would leak them as permanently visible garbage once the
        # run is tombstoned. The type conjunct protects the meta row and must not spare
        # untyped stamped rows.
        for run_id in pending_run_ids:
            session.query(EmbeddingStore).filter(
                EmbeddingStore.cmetadata.contains({"_elitea_run_id": run_id}),
                or_(
                    EmbeddingStore.cmetadata['type'].astext.is_(None),
                    EmbeddingStore.cmetadata['type'].astext != "index_meta",
                ),
            ).delete(synchronize_session=False)
    elif legacy_collection_clean:
        # A collection with no run row of any status was never indexed by a run-aware
        # SDK, so nothing here is adoptable and today's collection-wide clean stands.
        session.query(EmbeddingStore).filter(
            EmbeddingStore.cmetadata["collection"].astext == index_name,
            EmbeddingStore.cmetadata['type'].astext != "index_meta",
        ).delete(synchronize_session=False)
    #
    session.commit()
    log.debug(f"Cancelled index_meta for index_name={index_name} (delete_embeddings={delete_embeddings}, "
              f"cancelled_runs={pending_run_ids})")
    return True


def cancel_toolkit_index_meta(connection_string: str, toolkit_name_id: str, index_name: str,
                              expected_task_id: Optional[str] = None,
                              delete_embeddings: bool = False,
                              require_in_progress: bool = True,
                              expected_created_on: Optional[float] = None,
                              retain_run_chunks: bool = False,
                              session=None) -> bool:
    """Transition a toolkit's index_meta row to 'cancelled'. Single write site, shared by
    the manual index_cancel endpoint and the system reconcile-on-stop path. Returns True
    if a row was transitioned.

    require_in_progress: only touch in_progress rows (default; safe/idempotent for the
        reconcile path). Manual cancel passes False for its "cancel any state" contract.
    expected_created_on: when the row's task_id is None, only cancel if created_on matches
        (tolerance-based) - guards a reindex race on the same index_name.
    delete_embeddings: also delete the collection's non-meta rows (manual cancel).
    retain_run_chunks: keep the stopped run's staged rows instead of deleting them, so the
        next run can adopt them (#5261). Only affects a run-scoped delete; the legacy
        collection-wide clean is unconditional on delete_embeddings.
    session: reuse an open session instead of opening a second engine.
    """
    if session is not None:
        return _cancel_index_meta_in_session(
            session, index_name, expected_task_id, delete_embeddings,
            require_in_progress, expected_created_on, retain_run_chunks,
        )
    with get_session_for_schema(connection_string, toolkit_name_id) as session:
        return _cancel_index_meta_in_session(
            session, index_name, expected_task_id, delete_embeddings,
            require_in_progress, expected_created_on, retain_run_chunks,
        )


def load_toolkit_for_index(project_id: int, user_id: Optional[int], toolkit_id: int):
    """(schema, connection_string, error) of an index endpoint's toolkit; a credential the caller cannot use is a 400."""
    from ..utils.predict_utils import get_toolkit_config
    try:
        toolkit_config = get_toolkit_config(project_id, user_id, toolkit_id)
    except ConfigurationExpandError as e:
        log.warning(f"Toolkit {toolkit_id} credentials cannot be resolved for user {user_id}: {e.errors}")
        return None, None, (
            {"ok": False, "error": "This toolkit's credentials can't be used — check its configuration"}, 400
        )
    return load_and_validate_toolkit_for_index(toolkit_config)


def resolve_toolkit_index_connection(project_id: int, toolkit_id: int, user_id: Optional[int] = None):
    """Resolve (connection_string, toolkit_name_id) from ids for flows whose event lacks
    toolkit_config (the agent/chat path). Called only at Stop time, never per event.
    Returns (None, None) if it cannot be resolved.
    """
    from ..utils.predict_utils import get_toolkit_config
    try:
        toolkit_config = get_toolkit_config(project_id, user_id, toolkit_id)
    except Exception as e:
        log.warning(f"Failed to load toolkit config for toolkit_id={toolkit_id}, project_id={project_id}: {e}")
        return None, None
    if not toolkit_config or (isinstance(toolkit_config, dict) and toolkit_config.get('error')):
        log.warning(f"No toolkit config resolved for toolkit_id={toolkit_id}, project_id={project_id}")
        return None, None
    toolkit_name_id, connection_string, error = load_and_validate_toolkit_for_index(toolkit_config)
    if error:
        log.warning(f"Cannot resolve index connection for toolkit_id={toolkit_id}: {error[0].get('error')}")
        return None, None
    return connection_string, toolkit_name_id


def _delete_index_schedule_row(session, toolkit_id: int, index_name: str) -> None:
    """Delete the `toolkit_index` schedule row of the index; its runs go with it by foreign key. The caller commits."""
    # Late, as in `_delete_index_test_runs`
    from ..models.entity_schedule import EntitySchedule

    session.execute(delete(EntitySchedule).where(
        EntitySchedule.entity_type == 'toolkit_index',
        EntitySchedule.toolkit_id == toolkit_id,
        EntitySchedule.index_name == index_name,
    ))


def clean_up_schedule_in_toolkit(project_id: int, toolkit_id: int, index_name: str):
    if not index_name:
        return {
            "ok": False,
            "error": f"No index_name supplied; index schedules left in place ({project_id=}, {toolkit_id=})",
        }, 400
    try:
        log.debug(f"Starting clean_up_schedule_in_toolkit: project_id={project_id}, toolkit_id={toolkit_id}, index_name={index_name}")
        with db.get_session(project_id) as project_session:
            toolkit = project_session.query(EliteATool).filter(
                EliteATool.id == toolkit_id
            ).first()
            if not toolkit:
                log.error(f"Toolkit {toolkit_id} not found")
                return {"ok": False, "error": f"Toolkit {toolkit_id} not found ({project_id=}, {index_name=})"}, 404

            meta = toolkit.meta or {}
            indexes_meta = meta.get("indexes_meta", {})

            # The schedule row and the Test runs go first and with the same commit as the JSON entry. After the
            # migration the entry can be gone while the row is not, so this does not depend on the entry.
            _delete_index_schedule_row(project_session, toolkit_id, index_name)
            _delete_index_test_runs(project_session, toolkit_id, index_name)

            # Remove the entire index_meta_id entry (all users)
            if index_name in indexes_meta:
                from sqlalchemy.orm.attributes import flag_modified
                log.debug(f"Removing index '{index_name}' from toolkit {toolkit_id} (project_id={project_id})")
                indexes_meta.pop(index_name)
                toolkit.meta["indexes_meta"] = indexes_meta
                flag_modified(toolkit, "meta")
            else:
                log.debug(f"Index '{index_name}' not found in toolkit {toolkit_id} (project_id={project_id})")
            project_session.commit()
            log.debug(f"Index '{index_name}' cleaned up for toolkit {toolkit_id} (project_id={project_id})")
            return {"ok": True}, 200
    except Exception as e:
        log.error(f"Error during index deletion {e}")
        return {"ok": False, "error": f"Error during index deletion (Toolkit {toolkit_id}{project_id=}, {index_name=}) {e}"}, 400
