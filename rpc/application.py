import json
import time
from copy import deepcopy
from types import SimpleNamespace
from typing import Optional, Tuple, List
from uuid import uuid4

from dateutil import parser
from pydantic import ValidationError
from pylon.core.tools import web, log
from sqlalchemy import Integer, and_
from sqlalchemy.orm import joinedload, selectinload
from tools import db, serialize, auth, store_secrets, VaultClient, this, rpc_tools, config as c

from ..models.elitea_tools import EliteATool, EntityToolMapping
from ..models.all import Application, ApplicationVersion, ApplicationVersionTagAssociation
from ..models.enums.all import AgentTypes
from ..models.enums.events import ApplicationEvents
from ..models.message_items.attachment import AttachmentMessageItem
from ..models.pd.application import ApplicationDetailModel, ApplicationImportModel
from ..utils.attachment_utils import extract_as_bytes_from_base64_content
from ..models.pd.chat import ApplicationChatRequest, LLMChatRequest
from ..models.pd.search import MultipleApplicationSearchModel
from ..models.pd.tool import ToolDetails, ToolImportModel, ToolValidatedDetails
from ..models.pd.version import ApplicationVersionDetailModel, ApplicationVersionCloneModel
from ..utils.application_tools import (
    delete_toolkit,
    toolkit_kind,
    IndexMetaLockTimeoutError,
    IndexRunInProgressError,
    toolkits_listing,
    expand_toolkit_settings,
    find_toolkit_schema_by_type_everywhere,
    start_index_task,
    wrap_provider_hub_secret_fields,
)
from ..utils.application_utils import (
    get_application_details,
    get_application_version_details_expanded,
    validate_and_resolve_llm_settings,
    ApplicationVersionNonFoundError,
    ApplicationToolExpandedError
)
from ..models.pd.admission import ENTRY_EDITOR_CHAT, ENTRY_INDEX_ON_DEMAND, ENTRY_TOOLKIT_TEST, admission_request_from
from ..utils.mandate_admission import take_trigger_admission
from ..utils.admission import CREDENTIAL_FREE, strip_platform_fields
from ..utils.credential_slots import (
    has_free_form_secret, has_secret_template, is_credential_type, mark_free_form_secret,
    mask_credential_values, mask_schema_secrets,
)
from ..utils.governance import is_governed
from ..utils.exceptions import (
    AdmissionDenied, PoolSaturationError, MaintenanceInProgressError, BudgetDoorClosedError,
    InputGuardrailBlockedError,
)
from ..utils.input_guardrail import inspect_and_unsecret
from ..utils.create_utils import create_application, create_version
from ..utils.webhook_secrets import application_webhook_uuids, drop_secrets_of
from ..utils.export_import import export_application
from ..utils.capability_ticket import OFFER_KWARG
from ..utils.project_capabilities import ranking_offer_of, registry_of
from ..utils.publish_utils import get_default_agent_validation_rules
from ..utils.conversation_starters_utils import import_starters_errors
from ..utils.skill_utils import (
    detach_skills_for_entity_versions, delete_skill, published_agent_skill_ids, SkillNotFoundError,
    SkillPublishedError, SkillUsedByPublishedAgentsError,
)
from ..models.skill import Skill, SkillVersion
from ..utils.predict_utils import generate_predict_payload, PredictPayloadError, get_predict_base_url, \
    get_public_base_url, get_predict_token_and_session, get_session_cookie_name, resolve_request_user_id, \
    load_context_settings_from_conversation, user_input_preview, inject_stored_logins, \
    inject_toolkit_run_logins, mcp_tokens_with_saved_login
from ..utils.application_utils_general import deep_update
from ..models.enums.all import PublishStatus, ToolEntityTypes
from ..utils.searches import get_search_options_one_entity
from ..utils.sio_guards import ensure_sio_user_in_project
from ..utils.error_text import NOT_FOUND_TEXT
from ..utils.schedule_access import INDEX_WRITE_TOOLS, ScheduleScope
from ..utils.schedule_service import ScheduleError, check_index_rights
from ..utils.sio_utils import RUN_NOT_STARTED_CODE, SioValidationError, get_event_room, SioEvents
from ..utils.internal_tools import (
    require_internal_mcp_pat,
    InternalMcpPatError,
    resolve_internal_mcp_tools,
    redact_internal_mcp_secrets,
    run_identity_applies,
)
from ..utils.toolkit_meta import drop_index_schedules, is_local_mcp, with_local_mcp
from ..utils.toolkits_utils import get_mcp_schemas
from ..utils.tracing_utils import add_trace_context_to_meta
from ..utils.chat_feature_flags import get_context_manager_feature_flag
from ..utils.vectorstore import get_pgvector_connection_string
from ..utils.run_id import PREDICT_RUN_ID_KWARGS_KEY, task_run_id
from ..utils.usage_attribution import ENTITY_KWARGS_KEY, ROOT_ENTITY_KWARGS_KEY
from ..utils.validator_cache import make_validator_cache_key, toolkit_validator_cache
from ..utils.toolkit_test_rooms import guard_test_stream


def _toolkit_config_log_summary(toolkit_config) -> dict:
    """Loggable view of a toolkit config: settings values may hold unsecreted credentials, so keep keys only."""
    toolkit_config = toolkit_config if isinstance(toolkit_config, dict) else {}
    settings = toolkit_config.get('settings')
    return {
        'id': toolkit_config.get('id', toolkit_config.get('toolkit_id')),
        'type': toolkit_config.get('type'),
        'toolkit_name': toolkit_config.get('toolkit_name'),
        'settings_keys': sorted(settings) if isinstance(settings, dict) else [],
    }


def _cancel_abandoned_task(module, task_id: str, timeout: int, label: str) -> None:
    """Stop a task the blocking caller gave up on, so it doesn't hold a worker slot forever."""
    if not this.descriptor.config.get("cancel_on_timeout", True):
        log.warning(
            "%s: task %s abandoned after %ss (cancel_on_timeout off)", label, task_id, timeout
        )
        return
    log.warning("%s: cancelling task %s abandoned after %ss", label, task_id, timeout)
    try:
        module.stop_task(task_id)
    except Exception:  # pylint: disable=W0703
        log.exception("%s: stop_task failed for %s", label, task_id)


def _join_blocking(module, task_id: str, timeout: int, label: str) -> dict:
    """``{"result": ...}`` of a blocking predict, following a parked fan-out (#7960); ``{"task_id"}`` on timeout."""
    started = time.monotonic()
    result = module.task_node.join_task(task_id, timeout=timeout)
    if result is not ... and isinstance(result, dict) and result.get('parallel_parked'):
        from ..utils.parked_result import FINAL, PENDING, follow_parked, platform_park_io  # pylint: disable=C0415
        io = platform_park_io(module)
        outcome = follow_parked(result, task_id=task_id, deadline=io.clock() + timeout - (time.monotonic() - started),
                                io=io)
        if outcome.state == FINAL:
            return {"result": outcome.result}
        if outcome.state != PENDING:
            return {"result": outcome.error_body()}
        if outcome.task_id != task_id:
            _cancel_abandoned_task(module, outcome.task_id, timeout, label)
        result = ...
    if result is not ...:
        return {"result": result}
    _cancel_abandoned_task(module, task_id, timeout, label)
    return {"task_id": task_id}


def _report_budget_door_closed(
    module, budget_error, parsed, payload: dict, chat_project_id: Optional[int],
    sio_event, start_event_content: Optional[dict],
) -> None:
    # Replays what the indexer sends for an in-run budget refusal (start, exception, persist),
    # since a closed door never dispatches the task
    module.stream_response(sio_event, {
        'type': 'start_task',
        'stream_id': parsed.stream_id,
        'message_id': parsed.message_id,
        'sio_event': f'{sio_event}',
        'content': {'task_id': None, **(start_event_content or {})},
        'interaction_uuid': parsed.interaction_uuid,
    })
    module.stream_response(sio_event, {
        'type': 'agent_exception',
        'stream_id': parsed.stream_id,
        'message_id': parsed.message_id,
        'sio_event': f'{sio_event}',
        'content': budget_error.message,
        'response_metadata': {
            'human_readable': budget_error.message,
            'budget_error_code': budget_error.code,
        },
    })
    module.context.event_manager.fire_event('chat_message_stream_end', {
        'message_id': parsed.message_id,
        'content': budget_error.message,
        'execution_generation': payload.get('execution_generation'),
        'response_metadata': {
            'project_id': parsed.project_id,
            'chat_project_id': chat_project_id or parsed.project_id,
            'is_error': True,
            'error': budget_error.message,
            'additional_response_meta': {'budget_error_code': budget_error.code},
        },
    })


def _notify_version_schedules_disabled(project_id: int, disabled_schedules: list[dict]) -> None:
    """Tell each owner that a deleted version switched their schedule off; call it after the commit."""
    from types import SimpleNamespace

    from ..models.enums.all import NotificationEventTypes
    from ..utils.schedule_notifications import notify_schedule_event
    for row in disabled_schedules:
        notify_schedule_event(
            project_id, row['created_by'], NotificationEventTypes.schedule_disabled,
            SimpleNamespace(id=row['id'], name=row['name']), extra={'reason': 'version_deleted'},
        )


def _report_input_guardrail_blocked(
    module, blocked_error, parsed, payload: dict, chat_project_id: Optional[int],
    sio_event, start_event_content: Optional[dict],
) -> None:
    # Same start/terminal/persist sequence as a budget refusal, with its own event type so
    # the UI renders a block card rather than an error (#6886). Rule ids only, never the value.
    verdict = blocked_error.verdict()
    question_id = (start_event_content or {}).get('question_id')
    module.stream_response(sio_event, {
        'type': 'start_task',
        'stream_id': parsed.stream_id,
        'message_id': parsed.message_id,
        'sio_event': f'{sio_event}',
        'content': {'task_id': None, **(start_event_content or {})},
        'interaction_uuid': parsed.interaction_uuid,
    })
    module.stream_response(sio_event, {
        'type': 'input_guardrail_blocked',
        'stream_id': parsed.stream_id,
        'message_id': parsed.message_id,
        # Same shape as the chat pre-persist block, so the UI can match either id
        **({'question_id': question_id} if question_id else {}),
        'sio_event': f'{sio_event}',
        'content': blocked_error.message,
        'response_metadata': {
            'human_readable': blocked_error.message,
            'input_guardrail': verdict,
        },
    })
    module.context.event_manager.fire_event('chat_message_stream_end', {
        'message_id': parsed.message_id,
        'content': blocked_error.message,
        'execution_generation': payload.get('execution_generation'),
        'response_metadata': {
            'project_id': parsed.project_id,
            'chat_project_id': chat_project_id or parsed.project_id,
            'is_error': True,
            'error': blocked_error.message,
            'additional_response_meta': {'input_guardrail': verdict},
        },
    })


def _raise_input_guardrail_blocked(
    module, blocked_error, sid, parsed, payload: dict, chat_project_id: Optional[int],
    sio_event, start_event_content: Optional[dict],
):
    # REST callers map this to a 422; only the SIO shape is translated here
    if sid:
        _report_input_guardrail_blocked(
            module, blocked_error, parsed, payload, chat_project_id, sio_event, start_event_content,
        )
        raise SioValidationError(
            sio=module.context.sio,
            sid=None,
            event=sio_event,
            error=blocked_error.message,
            stream_id=parsed.stream_id,
            message_id=(start_event_content.get('question_id') if start_event_content else None) or parsed.message_id,
        )
    raise blocked_error


def _delete_application(module, session, project_id: int, application: Application, slim_event: bool = False):
    """Delete one application and commit: True, or an error dict when a version is published or embedded.

    slim_event builds the ``application_deleted`` payload from the fields its handlers read
    instead of serializing every version (bulk delete, #7242).
    """
    blocked_statuses = {PublishStatus.published, PublishStatus.embedded}
    for ver in application.versions:
        if ver.status in blocked_statuses:
            return {
                'error': 'Cannot delete application with published or '
                         'embedded versions. Unpublish first.',
                'blocked_version_id': ver.id,
                'blocked_status': ver.status,
            }

    versions = list(application.versions)
    default_version = application.get_default_version()
    agent_type = default_version.agent_type if default_version else None

    detach_skills_for_entity_versions(
        session, [ver.id for ver in versions]
    )

    if slim_event:
        application_data = {
            'id': application.id,
            'name': application.name,
            'owner_id': application.owner_id,
            'version_details': None,
        }
    else:
        application_data = ApplicationDetailModel.from_orm(application).model_dump(
            mode='json', exclude={'webhook_secret'},
        )
    application_data['project_id'] = project_id
    if application_data.get('version_details') is None and agent_type:
        application_data['version_details'] = {'agent_type': agent_type}

    webhook_uuids = application_webhook_uuids(session, application.id)  # the cascade removes the rows

    session.delete(application)
    session.commit()

    try:
        drop_secrets_of(session, project_id, webhook_uuids)
    except Exception as e:  # pylint: disable=W0703 -- the application is deleted; an orphan key is only logged
        session.rollback()
        log.error("Application %s: cannot remove its webhook secrets: %s", application_data['id'], type(e).__name__)

    try:
        module.context.event_manager.fire_event(
            ApplicationEvents.application_deleted.value, application_data
        )
    except Exception:
        log.exception("application_deleted handlers failed for application %s of project %s",
                      application_data['id'], project_id)

    return True


APPLICATION_KINDS = ('agent', 'pipeline')


def _application_ids_of_kind(session, kind: str) -> list:
    # An unknown kind must never fall through to "every agent"
    if kind not in APPLICATION_KINDS:
        raise ValueError(f'unsupported application kind: {kind!r}')
    is_pipeline = Application.versions.any(ApplicationVersion.agent_type == AgentTypes.pipeline.value)
    query = session.query(Application.id).filter(
        is_pipeline if kind == 'pipeline' else ~is_pipeline
    )
    return [row[0] for row in query.all()]


def _blocked_application_ids(session) -> set:
    blocked_statuses = (PublishStatus.published, PublishStatus.embedded)
    return {
        row[0] for row in session.query(ApplicationVersion.application_id).filter(
            ApplicationVersion.status.in_(blocked_statuses)
        ).distinct().all()
    }


def _toolkit_run_refused(module, sid, sio_event, data, message_id, denied):
    """A toolkit Test run or on-demand indexing that admission refused (#7229): the readable ``{code, error}`` the chat
    refusal card shows (over the socket), or returned to a caller with no socket."""
    if sid:
        raise SioValidationError(
            sio=module.context.sio,
            sid=sid,
            event=sio_event,
            error={"code": denied.reason_code, "error": denied.message},
            stream_id=data.get('stream_id'),
            message_id=message_id,
        )
    return {"code": denied.reason_code, "error": denied.message}


def _stored_index_toolkit(project_id: int, toolkit_config: dict) -> Optional[dict]:
    """The saved toolkit of this project an index write runs, as the dispatch payload carries it; else None."""
    toolkit_id = toolkit_config.get('toolkit_id')
    if toolkit_id is None or toolkit_config.get('project_id', project_id) != project_id:
        return None
    with db.get_session(project_id) as session:
        toolkit = session.query(EliteATool).where(EliteATool.id == toolkit_id).first()
        if toolkit is None:
            return None
        details = serialize(ToolDetails.from_orm(toolkit))
    return {
        'type': details.get('type'),
        'toolkit_name': details.get('name') or details.get('toolkit_name'),
        'toolkit_id': toolkit_id,
        'settings': details.get('settings') or {},
    }


def _test_toolkit_is_local_mcp(project_id: int, user_id, toolkit_config: dict) -> bool:
    """Whether a tested toolkit is a local MCP (#7876): as its saved row in this project says, or otherwise as the
    caller says of a server registered for them."""
    toolkit_id = toolkit_config.get('toolkit_id')
    try:
        if isinstance(toolkit_id, int) and toolkit_config.get('project_id', project_id) == project_id:
            with db.get_session(project_id) as session:
                stored = session.query(EliteATool.meta).where(EliteATool.id == toolkit_id).first()
            return bool(stored) and is_local_mcp(stored.meta)
        return is_local_mcp(toolkit_config.get('meta')) \
            and toolkit_config.get('type') in get_mcp_schemas(project_id, user_id)
    except Exception as exc:  # pylint: disable=W0703
        log.warning("Toolkit test: local MCP check failed (%s), tested as not local", type(exc).__name__)
        return False


def _index_write_refusal(project_id: int, sid, user_id, toolkit: Optional[dict],
                         permission: str) -> Optional[AdmissionDenied]:
    """Why the caller may not make this index write, or None: the index editor's rule, on the toolkit that runs."""
    if toolkit is None:
        return AdmissionDenied("INDEX_NOT_FOUND", NOT_FOUND_TEXT)
    auth_data = {'auth_data': auth.sio_users[sid]} if sid else {}
    permissions = frozenset(auth.resolve_permissions(mode=c.DEFAULT_MODE, project_id=project_id, **auth_data))
    try:
        check_index_rights(project_id, toolkit['toolkit_id'],
                           ScheduleScope(user_id=user_id, is_admin=False, permissions=permissions), permission)
    except ScheduleError as refused:
        body, _ = refused.response
        return AdmissionDenied(f"INDEX_{body['code'].upper()}", body['error'])
    return None


class RPC:
    @web.rpc(
        "applications_get_default_publish_validation_rules",
        "applications_get_default_publish_validation_rules",
    )
    def applications_get_default_publish_validation_rules(self, **kwargs) -> str:
        return get_default_agent_validation_rules()

    @web.rpc("applications_get_application_by_id", "get_application_by_id")
    def get_application_by_id(self, project_id: int, application_id: int,
                              version_name: str = None, first_existing_version: bool = False, **kwargs) -> Optional[
        dict]:
        # Note: version_name=None uses the default version or first existing version as fallback
        # Deprecated: version_name='latest' was removed - versions are now named 'base'
        return get_application_details(
            project_id,
            application_id,
            version_name,
            first_existing_version=first_existing_version
        ).get('data')

    @web.rpc("applications_get_application_by_version_id", "get_application_by_version_id")
    def get_application_by_version_id(self, project_id: int, application_id: int, version_id: int = None) -> Optional[
        dict]:

        if version_id is None:
            # Use default version (version_name=None uses first existing version)
            version_name = None
        else:
            with db.with_project_schema_session(project_id) as session:
                app_version: ApplicationVersion = session.query(ApplicationVersion).filter(
                    ApplicationVersion.id == version_id
                ).one_or_none()

                if app_version is None:
                    return

                version_name = app_version.name

        return self.get_application_by_id(
            project_id=project_id,
            application_id=application_id,
            version_name=version_name
        )

    @web.rpc("applications_predict_sio", "predict_sio")
    def predict_sio(self,
                    sid: str | None,
                    data: dict,
                    sio_event: str = SioEvents.application_predict,
                    start_event_content: Optional[dict] = None,
                    chat_project_id: Optional[int] = None,
                    await_task_timeout: int = -1,
                    user_id: int = None,
                    is_system_user: bool = False,
                    skip_expansion: bool = False,
                    return_chat_history: bool = False,
                    non_interactive: Optional[bool] = None,
                    eligible_for_autoapproval: bool = False,
                    platform_run_id: Optional[str] = None,
                    usage_entity: Optional[dict] = None,
                    routing_projection: Optional[dict] = None,
                    trigger_source: Optional[str] = None,
                    chat_skills: Optional[list] = None,
                    invoked_skills: Optional[list] = None,
                    project_skills: Optional[list] = None,
                    applied_skills: Optional[list] = None,
                    skill_argument: Optional[str] = None,
                    sid_project_id: Optional[int] = None,
                    auto_approve_sensitive_actions: bool | list[tuple[str, str]] = False,
                    mandate_ticket: Optional[str] = None,
                    authoring: bool = False,
                    unattended: bool = False,
                    owner_absent: bool = False,
                    artifact_files: bool = True,
                    ) -> dict:
        if start_event_content is None:
            start_event_content = {}
        # A live UI consumer only exists when a socket joined the event room,
        # which requires a real sid. No sid => nobody is listening => suppress
        # UI-only events regardless of whether the caller blocks for the result.
        # Callers may still force the flag either way.
        if non_interactive is None:
            non_interactive = sid is None
        data['message_id'] = data.get('message_id', str(uuid4()))
        data['stream_id'] = data.get('stream_id', data['message_id'])
        try:
            parsed = ApplicationChatRequest.model_validate(data)
        except ValidationError as e:
            raise SioValidationError(
                sio=self.context.sio,
                sid=sid,
                event=sio_event,
                error=e.errors(),
                stream_id=data.get("stream_id"),
                message_id=data.get("message_id")
            )

        sid_project_id = sid_project_id or parsed.project_id
        ensure_sio_user_in_project(
            self.context.sio, sid, sid_project_id, sio_event, data.get("stream_id"), data.get("message_id"),
        )

        admission_version_row = None  # the row governed admission binds to, never ids from the payload
        if parsed.version_id:
            application_name = None
            with db.get_session(parsed.project_id) as session:
                application_version: ApplicationVersion = session.query(ApplicationVersion).get(parsed.version_id)
                if not application_version:
                    raise SioValidationError(
                        sio=self.context.sio,
                        sid=sid,
                        event=sio_event,
                        error={'error': f"Application version with id '{parsed.version_id}' not found"},
                        stream_id=data.get("stream_id"),
                        message_id=data.get("message_id")
                    )
                admission_version_row = application_version

                # Resolve llm_settings only when completely missing (original behavior). The
                # family-conflict case (issue #5821) is handled by write-time rejection
                # (LLMSettingsWriteModel/EntitySettingsLlmWrite) and the one-time
                # heal_llm_settings_family_conflicts admin backfill — not here. This mutation
                # is never committed (session just closes below), so re-checking on every
                # message would re-run the expensive RPC forever for any still-broken row
                # instead of getting cheaper over time; the hottest path in the platform must
                # not carry that cost.
                if not application_version.llm_settings:
                    resolve_project_id = chat_project_id or parsed.project_id
                    resolved = validate_and_resolve_llm_settings(
                        resolve_project_id, application_version.llm_settings,
                        application_id=parsed.application_id, version_id=parsed.version_id
                    )
                    if resolved and resolved.get('model_name'):
                        application_version.llm_settings = resolved
                    else:
                        raise SioValidationError(
                            sio=self.context.sio,
                            sid=sid,
                            event=sio_event,
                            error={'error': f"Application version with id '{parsed.version_id}' "
                                        f"has no LLM settings and no default LLM model is configured "
                                        f"for the project"},
                            stream_id=data.get("stream_id"),
                            message_id=data.get("message_id")
                        )
                application_version.project_id = parsed.project_id  # compatibility with pd model
                parsed_db = ApplicationChatRequest.from_orm(
                    application_version
                )
                application_name = application_version.application.name if application_version.application else None

            parsed: ApplicationChatRequest = parsed_db.merge_update(parsed)

            # Set application_name AFTER merge to prevent client override (security)
            parsed.application_name = application_name

        # The schema the application lives in (the public project for a public agent), kept
        # for usage attribution (#6902) before it is swapped for the chat project below
        application_project_id = parsed.project_id

        # TODO: fragile code: app itself and toolkits may be in different projects
        # in generated version_details payload
        # so try using chat project_id where toolkit participants expected to be
        if parsed.version_details and chat_project_id:
            parsed.project_id = chat_project_id

        room = get_event_room(
            event_name=sio_event,
            room_id=parsed.stream_id
        )

        user_context = {}

        if sid:
            self.context.sio.enter_room(sid, room)

            if sid not in auth.sio_users.keys():
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error='No such sid in sio users',
                    stream_id=data.get("stream_id"),
                    message_id=data.get("message_id")
                )

            current_user = auth.current_user(
                auth_data=auth.sio_users[sid]
            )
            user_id = current_user['id']
            if parsed.application_id and parsed.version_id:
                user_context = {
                    'user_id': user_id,
                    'project_id': parsed.project_id,
                    'chat_project_id': chat_project_id,
                }

        # Load context_settings from conversation.meta if not provided (only if context_manager feature is enabled)
        if not parsed.context_settings:
            conversation_id = parsed.conversation_id or parsed.stream_id
            if get_context_manager_feature_flag(parsed.project_id):
                context_strategy = load_context_settings_from_conversation(parsed.project_id, conversation_id)
                if context_strategy:
                    from ..models.pd.chat import ContextStrategyModel
                    parsed.context_settings = ContextStrategyModel(**context_strategy)

        if user_id is None and not is_system_user:
            user_id = resolve_request_user_id()

        # An autonomous run (scheduler tick, webhook API) brings a single-use ticket for the request its trusted caller
        # built; taken here, before the payload is built, so a run admitted under a mandate never has its owner's token
        # looked up or created (C9-SEC-47): under enforce the run token is its only platform identity
        trigger_admission = take_trigger_admission(
            self, mandate_ticket, project_id=parsed.project_id, binding_project_id=application_project_id,
            version_id=getattr(admission_version_row, "id", None),
        )

        try:
            payload: dict = generate_predict_payload(
                parsed,
                user_id=user_id,
                sid=sid,
                is_system_user=is_system_user,
                mandate_run=trigger_admission is not None,
                skip_expansion=skip_expansion,
                return_chat_history=return_chat_history,
                eligible_for_autoapproval=eligible_for_autoapproval,
                chat_skills=chat_skills,
                invoked_skills=invoked_skills,
                project_skills=project_skills,
                skill_argument=skill_argument,
                auto_approve_sensitive_actions=auto_approve_sensitive_actions,
                artifact_files=artifact_files,
            )
            if routing_projection is not None:
                payload['routing_projection'] = routing_projection
            if isinstance(payload.get('application'), dict) and application_project_id:
                payload['application']['project_id'] = application_project_id
            # Usage analytics separates automated runs from human ones (#6881)
            if trigger_source:
                payload['trigger_source'] = trigger_source
            if owner_absent:
                payload['owner_absent'] = True
            if applied_skills:
                payload['applied_skills'] = [*applied_skills, *payload.get('applied_skills', [])]
        except PredictPayloadError as e:
            raise SioValidationError(
                sio=self.context.sio,
                sid=sid,
                event=sio_event,
                error=str(e),
                stream_id=data.get("stream_id"),
                message_id=data.get("message_id")
            )

        if eligible_for_autoapproval:
            payload['auto_approve_sensitive_actions'] = True

        if not user_context:
            user_context = {
                "user_id": user_id,
                "project_id": parsed.project_id,
            }

        # TODO probably better move to toolkits expand, check OpenAPI
        # Governed: a {{secret.*}} outside a credential configuration is noticed before it is resolved (#6946)
        free_form_secret = has_free_form_secret(self, payload)
        vc = VaultClient(parsed.project_id)
        # Checkpoint B before {{secret.*}} is resolved: a referenced project secret is not input (#6886)
        try:
            payload = inspect_and_unsecret(payload, vc, parsed.project_id, user_id)
        except InputGuardrailBlockedError as blocked_error:
            _raise_input_guardrail_blocked(
                self, blocked_error, sid, parsed, payload, chat_project_id, sio_event, start_event_content,
            )
        mark_free_form_secret(payload, free_form_secret)

        # Prefetch pgvector connstr here (pre-fork, in the non-forked parent process)
        # so the indexer worker doesn't have to resolve DNS/vault itself inside a
        # forked worker process, which is exposed to a getaddrinfo hang (#6245).
        # Scoped strictly to this project_id — never shared across projects.
        try:
            payload['pgvector_connstr'] = get_pgvector_connection_string(parsed.project_id)
        except Exception as e:
            log.warning(
                "Failed to prefetch pgvector_connstr for project_id=%s: %s",
                parsed.project_id, e
            )

        # A caller that already owns a platform run id (an eval run scoring N cases, #6569)
        # passes it in so every case's LLM/tool usage correlates to the one run. Set before
        # dispatch so the start_task seam honours it instead of minting a per-case id.
        if platform_run_id:
            payload[PREDICT_RUN_ID_KWARGS_KEY] = platform_run_id

        # An eval/judge caller (#6677) that wants its usage rows attributed to the
        # application being evaluated, but marked as evaluation spend on the leaf.
        if usage_entity:
            if usage_entity.get("entity"):
                payload[ENTITY_KWARGS_KEY] = usage_entity["entity"]
            if usage_entity.get("root"):
                payload[ROOT_ENTITY_KWARGS_KEY] = {
                    "project_id": application_project_id, **usage_entity["root"],
                }

        # Governed runs are admitted from the authenticated connection and the version row loaded above,
        # never from user_id / user_context / ids in the payload; None when governance is off (#6756)
        # The ticket taken above; anything else (no ticket, a forged, spent or foreign one) is the ordinary request,
        # which for a system user is refused as MANDATE_REQUIRED (#6947). An owner schedule's run (#7011) is
        # ``unattended``: without a ticket its request is a system run too, though its payload is its owner's: refused
        # under enforce, and under audit only not rehearsed here, as a legacy scheduled run (its starter records what
        # enforce says)
        admission = trigger_admission or admission_request_from(
            self, sid=sid, project_id=parsed.project_id, binding_project_id=application_project_id,
            version_row=admission_version_row, run_kind="system" if is_system_user or unattended else "interactive",
            # the editor's test chat (#7213): said by chat_all from the conversation row it loaded, only over a live
            # socket of the author; the RPC argument is not reachable from a client payload
            entry_point=ENTRY_EDITOR_CHAT if authoring and sid else "chat_sio",
        )
        try:
            task_id = self.task_node.start_task(
                "indexer_agent",
                args=[parsed.stream_id, parsed.message_id],
                kwargs=payload,
                pool="agents",
                admission=admission,
                meta=add_trace_context_to_meta({
                    "task_name": "indexer_agent",
                    "project_id": parsed.project_id,
                    "message_id": parsed.message_id,
                    # Reporting a task that died without a result has only the meta to
                    # work from: stream_id is the SIO room, and a missing generation makes
                    # the terminal event look superseded and get dropped (#6288).
                    "stream_id": parsed.stream_id,
                    "execution_generation": payload.get("execution_generation"),
                    "question_id": start_event_content.get('question_id') if start_event_content else None,
                    "sio_event": f'{sio_event}',  # enums like this
                    'chat_project_id': chat_project_id,
                    'user_context': serialize(user_context),
                    'user_input_preview': user_input_preview(parsed.user_input),
                    'non_interactive': non_interactive,
                }),
            )
        except BudgetDoorClosedError as budget_error:
            # REST callers need the budget wire body, so only the SIO shape is translated here
            if sid:
                _report_budget_door_closed(
                    self, budget_error, parsed, payload, chat_project_id, sio_event, start_event_content,
                )
                # sid=None: the client already has the coded exception, a code-less error would override it;
                # still raised so chat_all.py's SioValidationError cleanup runs
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=None,
                    event=sio_event,
                    error=budget_error.message,
                    stream_id=parsed.stream_id,
                    message_id=(start_event_content.get('question_id') if start_event_content else None) or parsed.message_id,
                )
            raise
        except AdmissionDenied as denied:
            if sid:
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error={"code": denied.reason_code, "error": denied.message},
                    stream_id=parsed.stream_id,
                    message_id=(start_event_content.get('question_id') if start_event_content else None) or parsed.message_id,
                )
            return {"code": denied.reason_code, "error": denied.message}
        except InputGuardrailBlockedError as blocked_error:
            _raise_input_guardrail_blocked(
                self, blocked_error, sid, parsed, payload, chat_project_id, sio_event, start_event_content,
            )
        except MaintenanceInProgressError:
            error_payload = {
                "error": "maintenance_in_progress",
                "message": "The platform is currently in maintenance mode. Please try again later.",
            }
            if sid:
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    # content must be a string: emit_error() sends it verbatim and the
                    # frontend renders it as-is (raw dict crashes React error #31)
                    error=error_payload["message"],
                    stream_id=parsed.stream_id,
                    # question_id matches the client's placeholder; message_id (response uuid) never got sent to it
                    message_id=(start_event_content.get('question_id') if start_event_content else None) or parsed.message_id,
                )
            return error_payload

        # Handle pool saturation: start_task returns None when no workers available
        if task_id is None:
            log.warning(
                "Pool 'agents' saturated - no workers available for project_id=%s",
                parsed.project_id
            )
            raise PoolSaturationError(pool="agents", retry_after=5)

        if sio_event == SioEvents.chat_predict.value:
            self.context.event_manager.fire_event('applications_predict_task_id', {
                "task_id": task_id,
                "project_id": parsed.project_id,
                "message_group_id": parsed.message_id,
            })
        self.stream_response(sio_event, {
            "type": "start_task",
            "stream_id": parsed.stream_id,
            "message_id": parsed.message_id,
            "sio_event": f'{sio_event}',  # enums like this
            "content": {'task_id': task_id, **start_event_content},
            'interaction_uuid': parsed.interaction_uuid
        })

        if await_task_timeout > 0:
            return _join_blocking(self, task_id, int(await_task_timeout), "predict_sio")

        return {"task_id": task_id, "run_id": task_run_id(self.task_node, task_id)}

    @web.rpc("applications_predict_sio_llm", "predict_sio_llm")
    def predict_sio_llm(self,
                        sid: str | None,
                        data: dict,
                        sio_event: str = SioEvents.application_predict,
                        start_event_content: Optional[dict] = None,
                        chat_project_id: Optional[int] = None,
                        await_task_timeout: int = -1,
                        user_id: Optional[int] = None,
                        is_system_user: bool = False,
                        skip_expansion: bool = False,
                        return_chat_history: bool = False,
                        non_interactive: Optional[bool] = None,
                        eligible_for_autoapproval: bool = False,
                        routing_projection: Optional[dict] = None,
                        chat_skills: Optional[list] = None,
                        invoked_skills: Optional[list] = None,
                        project_skills: Optional[list] = None,
                        output_schema: Optional[dict] = None,
                        project_capabilities: Optional[dict] = None,
                        ) -> dict:
        """
        LLM predict with dual behavior based on parameters

        Usage scenarios:
        1. API blocking call: sid=None, await_task_timeout>0 -> blocks and waits for result
        2. SIO streaming call: sid provided, await_task_timeout<=0 -> returns task_id with streaming

        Args:
            sid: Socket ID for SIO calls (None for API calls)
            data: LLM chat request data
            sio_event: SIO event name for communication
            start_event_content: Additional content for start event
            chat_project_id: Optional chat project ID
            await_task_timeout: -1 for SIO streaming, >0 for blocking API calls
            user_id: user id
            is_system_user: no real user behind the run (cron); implies skip_expansion
            skip_expansion: skip tool/configuration expand but keep the real user's identity
            output_schema: JSON schema of the answer (EL-7679): one structured model call, no agent.
                Server-side only, never taken from request data.
            project_capabilities: the discovery registry of a model-chat turn (#6748); server-side only.

        Returns:
            Dictionary with task_id (SIO) or result (API blocking)
        """
        if start_event_content is None:
            start_event_content = {}
        data['message_id'] = data.get('message_id', str(uuid4()))
        data['stream_id'] = data.get('stream_id', data['message_id'])

        # Determine call type and validate arguments
        is_blocking = await_task_timeout > 0
        # A live UI consumer only exists when a socket joined the event room,
        # which requires a real sid. No sid => nobody is listening => suppress
        # UI-only events regardless of whether the caller blocks for the result.
        if non_interactive is None:
            non_interactive = sid is None

        # Validate argument combinations
        if is_blocking and sid:
            raise ValueError("Blocking calls should not have sid (API calls use sid=None)")
        # if not is_blocking and not sid:
        #     raise ValueError("Non-blocking calls require sid (SIO calls)")

        try:
            parsed = LLMChatRequest.model_validate(data)
        except ValidationError as e:
            if sid:
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error=e.errors(),
                    stream_id=data.get("stream_id"),
                    message_id=data.get("message_id")
                )
            else:
                raise

        if sid and not auth.is_sio_user_in_project(sid, parsed.project_id):
            log.warning("Sid %s is not in project %s", sid, parsed.project_id)
            raise PermissionError(
                f"Socket session is not authorized for project {parsed.project_id}. "
                "Please refresh the page and try again."
            )

        room = get_event_room(
            event_name=sio_event,
            room_id=parsed.stream_id
        )

        if sid:
            # SIO-based call (non-blocking with streaming)
            self.context.sio.enter_room(sid, room)

            if sid not in auth.sio_users.keys():
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error='No such sid in sio users',
                    stream_id=data.get("stream_id"),
                    message_id=data.get("message_id")
                )

            current_user = auth.current_user(
                auth_data=auth.sio_users[sid]
            )
            user_id = current_user['id']

        # Load context_settings from conversation.meta if not provided (only if context_manager feature is enabled)
        if not parsed.context_settings:
            conversation_id = parsed.conversation_id or parsed.stream_id
            if get_context_manager_feature_flag(parsed.project_id):
                context_strategy = load_context_settings_from_conversation(parsed.project_id, conversation_id)
                if context_strategy:
                    from ..models.pd.chat import ContextStrategyModel
                    parsed.context_settings = ContextStrategyModel(**context_strategy)

        if user_id is None and not is_system_user:
            user_id = resolve_request_user_id()

        try:
            # The participants are prefetched whatever the governance mode: under enforce admission decides each with the
            # chat (#7228 follow-up), and in every mode the stored logins of the credentials nested in them (a pipeline
            # participant's own Dataverse toolkit) can only get their access tokens from the prefetched toolkits
            payload: dict = generate_predict_payload(parsed, user_id=user_id, sid=sid, is_system_user=is_system_user, skip_expansion=skip_expansion, return_chat_history=return_chat_history, chat_skills=chat_skills, invoked_skills=invoked_skills, project_skills=project_skills,
                                                     prefetch_participants=True)
            if routing_projection is not None:
                payload['routing_projection'] = routing_projection
            if output_schema:
                payload['output_schema'] = output_schema
        except PredictPayloadError as e:
            if sid:
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error=str(e),
                    stream_id=data.get("stream_id"),
                    message_id=data.get("message_id")
                )
            else:
                raise PredictPayloadError(str(e))

        # TODO probably better move to toolkits expand, check OpenAPI
        # Governed: a {{secret.*}} outside a credential configuration is noticed before it is resolved (#6946)
        free_form_secret = has_free_form_secret(self, payload)
        vc = VaultClient(parsed.project_id)
        # Checkpoint B before {{secret.*}} is resolved: a referenced project secret is not input (#6886)
        try:
            payload = inspect_and_unsecret(payload, vc, parsed.project_id, user_id)
        except InputGuardrailBlockedError as blocked_error:
            _raise_input_guardrail_blocked(
                self, blocked_error, sid, parsed, payload, chat_project_id, sio_event, start_event_content,
            )
        mark_free_form_secret(payload, free_form_secret)
        if project_capabilities is not None:
            # After {{secret.*}} is resolved: a name or description of the registry is text for the model, never a
            # place a project secret is put into (#6748)
            payload['project_capabilities'] = registry_of(project_capabilities, user_id)
            ranking_offer = ranking_offer_of(project_capabilities, user_id)
            if ranking_offer:
                payload[OFFER_KWARG] = ranking_offer

        # Prefetch pgvector connstr here (pre-fork, in the non-forked parent process)
        # so the indexer worker doesn't have to resolve DNS/vault itself inside a
        # forked worker process, which is exposed to a getaddrinfo hang (#6245).
        # Scoped strictly to this project_id — never shared across projects.
        try:
            payload['pgvector_connstr'] = get_pgvector_connection_string(parsed.project_id)
        except Exception as e:
            log.warning(
                "Failed to prefetch pgvector_connstr for project_id=%s: %s",
                parsed.project_id, e
            )

        # Plain LLM chat has no agent version, so governed admission refuses it (#6756)
        admission = admission_request_from(
            self, sid=sid, project_id=parsed.project_id, binding_project_id=parsed.project_id,
            version_row=None, run_kind="system" if is_system_user else "interactive",
            entry_point="chat_sio_llm",
        )
        try:
            task_id = self.task_node.start_task(
                "indexer_predict_agent",
                args=[parsed.stream_id, parsed.message_id],
                kwargs=payload,
                pool="agents",
                admission=admission,
                meta=add_trace_context_to_meta({
                    "task_name": "indexer_predict_agent",
                    "project_id": parsed.project_id,
                    "message_id": parsed.message_id,
                    "stream_id": parsed.stream_id,
                    "execution_generation": payload.get("execution_generation"),
                    "question_id": start_event_content.get('question_id') if start_event_content else None,
                    "sio_event": f'{sio_event}',
                    'chat_project_id': chat_project_id,
                    'user_context': {
                        "user_id": user_id,
                        "project_id": parsed.project_id,
                    },  # NOTE: needed for external providers to work!
                    'user_input_preview': user_input_preview(parsed.user_input),
                    'non_interactive': non_interactive,
                }),
            )
        except BudgetDoorClosedError as budget_error:
            # REST callers need the budget wire body, so only the SIO shape is translated here
            if sid:
                _report_budget_door_closed(
                    self, budget_error, parsed, payload, chat_project_id, sio_event, start_event_content,
                )
                # sid=None: the client already has the coded exception, a code-less error would override it;
                # still raised so chat_all.py's SioValidationError cleanup runs
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=None,
                    event=sio_event,
                    error=budget_error.message,
                    stream_id=parsed.stream_id,
                    message_id=(start_event_content.get('question_id') if start_event_content else None) or parsed.message_id,
                )
            raise
        except AdmissionDenied as denied:
            if sid:
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error={"code": denied.reason_code, "error": denied.message},
                    stream_id=parsed.stream_id,
                    message_id=(start_event_content.get('question_id') if start_event_content else None) or parsed.message_id,
                )
            return {"code": denied.reason_code, "error": denied.message}
        except InputGuardrailBlockedError as blocked_error:
            _raise_input_guardrail_blocked(
                self, blocked_error, sid, parsed, payload, chat_project_id, sio_event, start_event_content,
            )
        except MaintenanceInProgressError:
            error_payload = {
                "error": "maintenance_in_progress",
                "message": "The platform is currently in maintenance mode. Please try again later.",
            }
            if sid:
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    # content must be a string: emit_error() sends it verbatim and the
                    # frontend renders it as-is (raw dict crashes React error #31)
                    error=error_payload["message"],
                    stream_id=parsed.stream_id,
                    # question_id matches the client's placeholder; message_id (response uuid) never got sent to it
                    message_id=(start_event_content.get('question_id') if start_event_content else None) or parsed.message_id,
                )
            return error_payload

        # Handle pool saturation: start_task returns None when no workers available
        if task_id is None:
            log.warning(
                "Pool 'agents' saturated - no workers available for project_id=%s",
                parsed.project_id
            )
            raise PoolSaturationError(pool="agents", retry_after=5)

        # The row's task id, whoever started the run: Stop needs it, and a streaming row without one
        # past a short grace is a run that never started (EL-7385), same as predict_sio
        if sio_event == SioEvents.chat_predict.value:
            self.context.event_manager.fire_event('applications_predict_task_id', {
                "task_id": task_id,
                "project_id": parsed.project_id,
                "message_group_id": parsed.message_id,
            })
        # Send SIO events only for SIO calls
        if sid:
            self.stream_response(sio_event, {
                "type": "start_task",
                "stream_id": parsed.stream_id,
                "message_id": parsed.message_id,
                "sio_event": f'{sio_event}',
                "content": {'task_id': task_id, **start_event_content},
                'interaction_uuid': parsed.interaction_uuid
            })

        # Wait for result only for blocking calls
        if is_blocking:
            return _join_blocking(self, task_id, int(await_task_timeout), "predict_sio_llm")

        return {"task_id": task_id}

    @web.rpc('applications_get_application_count', "get_application_count")
    def applications_get_application_count(self, project_id: int, **kwargs) -> int:
        with db.with_project_schema_session(project_id) as session:
            return session.query(Application).count()

    @web.rpc('applications_get_search_options', 'applications_get_search_options')
    def applications_get_search_options(self, project_id: int, pipeline: bool = False) -> int:
        return get_search_options_one_entity(
            project_id,
            "application",
            Application,
            ApplicationVersion,
            MultipleApplicationSearchModel,
            ApplicationVersionTagAssociation,
            "pipeline" if pipeline else None,
            folder_entity_types=['pipeline'] if pipeline else ['agent'],
        )

    @web.rpc('applications_get_toolkit_search_options', 'applications_get_toolkit_search_options')
    def applications_get_toolkit_search_options(self, project_id: int, **kwargs) -> int:
        toolkit_type = kwargs.get('toolkit_type', None)
        if toolkit_type is None:
            toolkit_types = []
        else:
            toolkit_types = [toolkit_type]
        toolkits = toolkits_listing(
            project_id=project_id,
            query=kwargs.get('query', None),
            toolkit_type=toolkit_types,
            limit=kwargs.get('limit', 10),
            offset=kwargs.get('offset', 0),
            sort_by=kwargs.get('sort', 'created_at'),
            sort_order=kwargs.get('order', 'desc')
        )
        toolkits['rows'] = [
            {
                'id': t['id'],
                # Mirror the FE getToolkitDisplayName ordering: readable titles
                # before the sanitized toolkit_name identifier
                'name': t.get('name')
                        or t.get('settings', {}).get('elitea_title')
                        or t.get('settings', {}).get('configuration_title')
                        or t.get('toolkit_name'),
                'type': t.get('type'),
            } for t in toolkits['rows']
        ]
        return toolkits

    @web.rpc('applications_get_toolkits_by_settings', 'applications_get_toolkits_by_settings')
    def applications_get_toolkits_by_settings(self, project_id: int, **kwargs) -> int:
        """
        Get toolkits by its settings
        :param project_id: Project ID
        :param kwargs: filter settings
        :return: list of filtered toolkits

        Example:
            applications_get_toolkits_by_settings(
            project_id,
            toolkit_type='artifact',
            settings={'bucket': 'publictest'})
        """
        toolkit_type = kwargs.get('toolkit_type', None)
        if toolkit_type is None:
            toolkit_types = []
        else:
            toolkit_types = [toolkit_type]
        toolkits = toolkits_listing(
            project_id=project_id,
            query=kwargs.get('query', None),
            toolkit_type=toolkit_types,
            limit=kwargs.get('limit', 10),
            offset=kwargs.get('offset', 0),
            sort_by=kwargs.get('sort', 'created_at'),
            sort_order=kwargs.get('order', 'desc')
        )
        # search for settings in kwargs
        return [
            t for t in toolkits['rows']
            if all(
                t.get('settings', {}).get(k) == v
                for k, v in (kwargs.get('settings') or {}).items()
            )
        ]

    @web.rpc('applications_import_toolkit', 'applications_import_toolkit')
    def applications_import_toolkit(self, payload: dict, project_id: int, author_id: int) -> str:
        payload['user_id'] = payload['author_id'] = author_id
        payload['project_id'] = project_id
        payload['meta'] = drop_index_schedules(payload.get('meta'))
        try:
            toolkit_data = ToolImportModel.model_validate(payload)
            with db.get_session(project_id) as session:
                wrap_provider_hub_secret_fields(toolkit_data.type, toolkit_data.settings, project_id)
                store_secrets(toolkit_data.model_dump(), project_id)

                toolkit_new = EliteATool(
                    **serialize(toolkit_data),
                )
                session.add(toolkit_new)
                session.commit()

                result = ToolDetails.from_orm(toolkit_new)

                return result.model_dump(mode='json')
        except ValidationError as e:
            raise RuntimeError(str(e))
        except Exception as e:
            log.error(e)
            raise RuntimeError("Import function has been failed")

    @web.rpc('applications_toolkit_link', 'applications_toolkit_link')
    def applications_toolkit_link(self, project_id: int, toolkit_id: int, payload: dict):
        with db.get_session(project_id) as session:
            entity_version_id = payload['entity_version_id']
            entity_id = payload['entity_id']
            entity_type = ToolEntityTypes(payload['entity_type'])

            # Check if link already exists to avoid duplicate key violation
            existing_link = session.query(EntityToolMapping).filter(
                EntityToolMapping.tool_id == toolkit_id,
                EntityToolMapping.entity_version_id == entity_version_id,
                EntityToolMapping.entity_type == entity_type
            ).first()

            if existing_link:
                log.info(f"[IMPORT] Toolkit link already exists: toolkit_id={toolkit_id}, "
                         f"entity_version_id={entity_version_id}, entity_type={entity_type}")
                return

            application_tool_to_entity = EntityToolMapping(
                tool_id=toolkit_id,
                entity_version_id=entity_version_id,
                entity_id=entity_id,
                entity_type=entity_type
            )
            session.add(application_tool_to_entity)
            session.commit()

    @web.rpc('applications_import_application', 'applications_import_application')
    def applications_import_application(self, payload: dict, project_id: int, author_id: int) -> Tuple[
        str, list
    ]:
        errors = []

        if not payload:
            raise ValueError

        payload['owner_id'] = project_id

        def set_base(version_: dict):
            version_['name'] = 'base'

        with db.get_session(project_id) as session:
            try:
                versions = deepcopy(payload.get("versions", []))

                for version in versions:
                    meta = version.get('meta') or {}
                    if 'parent_author_id' in meta:
                        version["author_id"] = meta.get('parent_author_id')
                    else:
                        version["author_id"] = author_id
                    # Rename empty names and "latest" to "base"
                    if not version.get('name') or version.get('name') == 'latest':
                        set_base(version)

                # Deduplicate versions by name (keep first occurrence of each name)
                seen_names = set()
                deduplicated_versions = []
                for version in versions:
                    if version['name'] not in seen_names:
                        seen_names.add(version['name'])
                        deduplicated_versions.append(version)
                versions = deduplicated_versions

                if not any(v['name'] == 'base' for v in versions):
                    versions_with_dates = [v for v in versions if v.get('created_at')]
                    newest = sorted(versions_with_dates, key=lambda v: parser.parse(v['created_at']))[-1] \
                        if versions_with_dates else versions[-1]
                    log.info(f"[IMPORT] No 'base' version found for '{payload.get('name', '')}'. "
                             f"Renamed version '{newest['name']}' to 'base'.")
                    set_base(newest)
                    versions = [newest, *(v for v in versions if v is not newest)]

                payload['versions'] = versions

                payload['project_id'] = project_id
                payload['user_id'] = author_id

                starters_errors = import_starters_errors(payload.get('name', ''), versions)
                if starters_errors:
                    errors.extend(starters_errors)
                    return '', errors

                application_data = ApplicationImportModel.model_validate(payload)
            except ValidationError as e:
                errors.append(str(e))
                return '', errors

            try:
                application = create_application(application_data, session, project_id)
            except Exception:
                log.exception('[IMPORT] Failed to create application in project %s', project_id)
                errors.append('Import function has been failed')
                return '', errors

            # Stamp resolved model_project_id for versions that arrived with null.
            # validate_and_resolve_llm_settings returns a copy with model_project_id
            # filled in when the model is found; persisting it here fixes the
            # publish-time shared-LLM check for newly imported agents.
            for version in application.versions:
                ls = version.llm_settings
                if ls and isinstance(ls, dict) and ls.get('model_name') and ls.get('model_project_id') is None:
                    resolved = validate_and_resolve_llm_settings(project_id, ls)
                    if resolved and resolved.get('model_project_id') is not None:
                        version.llm_settings = resolved

            session.commit()

            # Explicitly load relationships for the first version since they are now lazy
            first_version = session.query(ApplicationVersion).filter(
                ApplicationVersion.id == application.versions[0].id
            ).options(
                selectinload(ApplicationVersion.tools),
                selectinload(ApplicationVersion.tool_mappings),
                selectinload(ApplicationVersion.variables),
                selectinload(ApplicationVersion.tags)
            ).first()

            result = ApplicationDetailModel.from_orm(application)
            result.version_details = ApplicationVersionDetailModel.from_orm(first_version)

        return result.model_dump(mode='json'), errors

    @web.rpc("applications_export_application", "export_application")
    def export_application(self, applications_grouped: dict, user_id: int, forked: bool = False) -> dict:
        result = {}

        for project_id, application_ids in applications_grouped.items():
            export_data = export_application(project_id, user_id, application_ids, forked=forked)
            if not export_data.pop('ok'):
                raise RuntimeError(export_data['msg'])
            result = deep_update(result, export_data)

        return result

    '''
    @web.rpc("applications_add_application_tool", "add_application_tool")
    def add_application_tool(self, data: dict, project_id: int, application_version_id: int, return_details: bool = False) -> dict:
        try:
            tool_data = ToolCreateModel.parse_obj(data)
        except ValidationError as e:
            return {"ok": False, "error": e.errors()}

        with db.get_session(project_id) as session:
            app_version = session.query(ApplicationVersion).filter(
                ApplicationVersion.id == application_version_id
            ).first()
            if not app_version:
                return {'ok': False, 'error': f'No such application version with id {application_version_id}'}

            wrap_provider_hub_secret_fields(tool_data.type, tool_data.settings, project_id)
            store_secrets(tool_data.dict(), project_id)

            application_tool = EliteATool(
                **serialize(tool_data),
            )
            session.add(application_tool)
            session.flush()
            application_tool_to_application = EntityToolMapping(
                tool_id=application_tool.id,
                entity_version_id=application_version_id,
                entity_id=app_version.application_id,
                entity_type=ToolEntityTypes.agent
            )
            session.add(application_tool_to_application)
            session.commit()

            if return_details:
                result = get_application_details(project_id, app_version.application_id)
                if not result['ok']:
                    return {'ok': False, 'error': result['msg']}
                return {'ok': True, 'details': result['data']}

            result = ToolDetails.from_orm(application_tool)
            result.fix_name(project_id)
            return {"ok": True, "details": json.loads(result.json())}
    '''

    @web.rpc("applications_delete_application", "delete_application")
    def application_delete(self, project_id: int, application_id: int) -> bool:
        with db.get_session(project_id) as session:
            if application := session.query(Application).get(application_id):
                return _delete_application(self, session, project_id, application)
        return False

    @web.rpc("applications_delete_by_kind")
    def applications_delete_by_kind(self, project_id: int, kind: str, time_budget: float = None) -> dict:
        """Bulk project data delete (#7242): every agent or every pipeline of the project.

        kind is 'agent' or 'pipeline'; an application with any pipeline version is a pipeline
        (the agents_type rule of the application list). Published or embedded ones are skipped.
        Stops once time_budget seconds have passed; the ones not reached are returned as remaining.
        """
        deadline = None if time_budget is None else time.monotonic() + time_budget
        deleted, failed, skipped, remaining = 0, 0, 0, 0
        with db.get_session(project_id) as session:
            application_ids = _application_ids_of_kind(session, kind)
            for index, application_id in enumerate(application_ids):
                if deadline is not None and time.monotonic() >= deadline:
                    remaining = len(application_ids) - index
                    break
                try:
                    application = session.query(Application).get(application_id)
                    if application is None:
                        continue
                    result = _delete_application(self, session, project_id, application, slim_event=True)
                    if result is True:
                        deleted += 1
                    else:
                        skipped += 1
                except Exception:
                    session.rollback()
                    failed += 1
                    log.exception(
                        "applications_delete_by_kind: failed to delete application %s of project %s",
                        application_id, project_id,
                    )
        return {'deleted': deleted, 'failed': failed, 'skipped': skipped, 'remaining': remaining}

    @web.rpc("elitea_core_project_data_counts")
    def project_data_counts(self, project_id: int) -> dict:
        """Counts for the bulk project data delete (#7242); blocked = published or embedded, to be skipped"""
        with db.get_session(project_id) as session:
            blocked_apps = _blocked_application_ids(session)
            counts = {}
            for type_name, kind in (('agents', 'agent'), ('pipelines', 'pipeline')):
                ids = _application_ids_of_kind(session, kind)
                counts[type_name] = {
                    'count': len(ids),
                    'blocked': sum(1 for app_id in ids if app_id in blocked_apps),
                }

            skill_ids = [row[0] for row in session.query(Skill.id).all()]
            blocked_skills = {
                row[0] for row in session.query(SkillVersion.skill_id).filter(
                    SkillVersion.status.in_((PublishStatus.published, PublishStatus.embedded))
                ).distinct().all()
            } | published_agent_skill_ids(session)
            counts['skills'] = {
                'count': len(skill_ids),
                'blocked': sum(1 for skill_id in skill_ids if skill_id in blocked_skills),
            }

            toolkits, mcps = 0, 0
            for tool_type, meta in session.query(EliteATool.type, EliteATool.meta).all():
                kind = toolkit_kind(tool_type, meta)
                if kind == 'mcp':
                    mcps += 1
                elif kind == 'toolkit':
                    toolkits += 1
            counts['toolkits'] = {'count': toolkits, 'blocked': 0}
            counts['mcps'] = {'count': mcps, 'blocked': 0}
        return counts

    @web.rpc("skills_delete_all")
    def skills_delete_all(self, project_id: int, time_budget: float = None) -> dict:
        """Bulk project data delete (#7242): every skill; those published or used by published agents are skipped.

        Stops once time_budget seconds have passed; the ones not reached are returned as remaining.
        """
        deadline = None if time_budget is None else time.monotonic() + time_budget
        deleted, failed, skipped, remaining = 0, 0, 0, 0
        with db.get_session(project_id) as session:
            skill_ids = [row[0] for row in session.query(Skill.id).all()]
        for index, skill_id in enumerate(skill_ids):
            if deadline is not None and time.monotonic() >= deadline:
                remaining = len(skill_ids) - index
                break
            try:
                delete_skill(project_id, skill_id)
                deleted += 1
            except (SkillPublishedError, SkillUsedByPublishedAgentsError):
                skipped += 1
            except SkillNotFoundError:
                continue
            except Exception:
                failed += 1
                log.exception("skills_delete_all: failed to delete skill %s of project %s", skill_id, project_id)
        return {'deleted': deleted, 'failed': failed, 'skipped': skipped, 'remaining': remaining}

    @web.rpc("toolkits_delete_by_kind")
    def toolkits_delete_by_kind(self, project_id: int, kind: str, time_budget: float = None) -> dict:
        """Bulk project data delete (#7242): every toolkit ('toolkit') or MCP server ('mcp') of the project.

        Agent-as-tool entries are left to their agent. Copies from other projects are deleted too.
        Stops once time_budget seconds have passed; the ones not reached are returned as remaining.
        """
        deadline = None if time_budget is None else time.monotonic() + time_budget
        deleted, failed, remaining = 0, 0, 0
        with db.get_session(project_id) as session:
            tool_ids = [
                tool_id for tool_id, tool_type, meta in
                session.query(EliteATool.id, EliteATool.type, EliteATool.meta).all()
                if toolkit_kind(tool_type, meta) == kind
            ]
            for index, tool_id in enumerate(tool_ids):
                if deadline is not None and time.monotonic() >= deadline:
                    remaining = len(tool_ids) - index
                    break
                try:
                    tool = session.query(EliteATool).get(tool_id)
                    if tool is None:
                        continue
                    toolkit_data = delete_toolkit(session, project_id, tool)
                    deleted += 1
                except Exception:
                    session.rollback()
                    failed += 1
                    log.exception(
                        "toolkits_delete_by_kind: failed to delete toolkit %s of project %s", tool_id, project_id,
                    )
                    continue
                # The toolkit is gone already: a failing handler is logged, it does not stop the rest
                try:
                    self.context.event_manager.fire_event(ApplicationEvents.toolkit_deleted.value, toolkit_data)
                except Exception:
                    log.exception(
                        "toolkits_delete_by_kind: toolkit_deleted handlers failed for toolkit %s of project %s",
                        tool_id, project_id,
                    )
        return {'deleted': deleted, 'failed': failed, 'skipped': 0, 'remaining': remaining}

    @web.rpc("applications_find_existing_fork", "find_existing_fork")
    def applications_find_existing_fork(
            self, target_project_id: int, parent_entity_id: int, parent_project_id: int
    ) -> tuple[int, int] | tuple[None, None]:
        with (db.get_session(target_project_id) as session):
            if parent_project_id == target_project_id:
                target_project_forked_application = session.query(Application).filter(
                    Application.id == parent_entity_id
                ).first()
                if target_project_forked_application:
                    target_forked_latest_version = target_project_forked_application.get_latest_version()
                    return target_project_forked_application.id, target_forked_latest_version.id
                else:
                    return None, None
            else:
                is_forked_subquery = (
                    session.query(ApplicationVersion.application_id)
                    .filter(ApplicationVersion.meta.op('->>')('parent_entity_id').isnot(None),
                            ApplicationVersion.meta.op('->>')('parent_project_id').isnot(None))
                    .subquery()
                )
                target_project_forked_applications = session.query(Application).filter(
                    Application.id.in_(is_forked_subquery)
                ).all()

            for forked_application in target_project_forked_applications:
                for version in forked_application.versions:
                    forked_version_meta = version.meta or {}
                    forked_version_parent_entity_id = forked_version_meta.get('parent_entity_id')
                    forked_version_parent_project_id = forked_version_meta.get('parent_project_id')
                    if parent_entity_id == forked_version_parent_entity_id \
                            and parent_project_id == forked_version_parent_project_id:
                        return forked_application.id, version.id
            return None, None

    @web.rpc("applications_update_tool_with_existing_fork", "update_tool_with_existing_fork")
    def applications_update_tool_with_existing_fork(
            self, target_project_id: int, input_tool: dict,
            tool_parent_entity_id: int, tool_parent_project_id: int
    ) -> Tuple[dict, str]:
        forked_application_id, forked_version_id = self.find_existing_fork(
            target_project_id, tool_parent_entity_id, tool_parent_project_id
        )
        if forked_application_id and forked_version_id:
            input_tool['settings'].pop('import_uuid', None)
            import_version_uuid = input_tool['settings'].pop('import_version_uuid')
            input_tool['settings'].update({
                'application_version_id': forked_version_id,
                'application_id': forked_application_id,
            })
            return input_tool, import_version_uuid
        else:
            return input_tool, str()

    @web.rpc("applications_get_stats", "get_stats")
    def get_stats(self, project_id: int, author_id: int):
        result = {}
        pipeline_only_query = Application.versions.any(
            ApplicationVersion.agent_type == AgentTypes.pipeline.value
        )
        with db.with_project_schema_session(project_id) as session:
            query = session.query(Application).filter(
                Application.versions.any(ApplicationVersion.author_id == author_id),
                ~pipeline_only_query
            )
            result['total_applications'] = query.count()
            query = query.filter(
                Application.versions.any(ApplicationVersion.status == PublishStatus.published),
                ~pipeline_only_query
            )
            result['public_applications'] = query.count()

        return result

    @web.rpc("applications_get_pipelines_stats", "get_pipeline_stats")
    def get_pipeline_stats(self, project_id: int, author_id: int):
        result = {}
        pipeline_only_query = Application.versions.any(
            ApplicationVersion.agent_type == AgentTypes.pipeline.value
        )
        with db.with_project_schema_session(project_id) as session:
            query = session.query(Application).filter(
                Application.versions.any(ApplicationVersion.author_id == author_id),
                pipeline_only_query
            )
            result['total_pipelines'] = query.count()
            query = query.filter(
                Application.versions.any(ApplicationVersion.status == PublishStatus.published),
                pipeline_only_query
            )
            result['public_pipelines'] = query.count()

        return result

    @web.rpc("applications_get_toolkits_stats", "get_toolkits_stats")
    def get_toolkits_stats(self, project_id: int, author_id: int):
        result = {}
        with db.with_project_schema_session(project_id) as session:
            query = session.query(EliteATool).filter(
                EliteATool.author_id == author_id
            )
            result['total_toolkits'] = query.count()

        return result

    @web.rpc("applications_get_application_ids_to_name", "get_application_ids_to_name")
    def get_application_ids_to_name(self, project_id: int, application_ids: List[int]):
        result = {
            "entity": {},
            "entity_versions": {}
        }
        with db.get_session(project_id) as session:
            applications = session.query(
                Application
            ).filter(
                Application.id.in_(application_ids),
            ).options(
                selectinload(Application.versions)
            ).all()

            for app in applications:
                result['entity'][app.id] = app.name
                result['entity_versions'].update({
                    version.id: version.name for version in app.versions
                })

        return result

    @web.rpc("applications_find_existing_toolkit_fork", "find_existing_toolkit_fork")
    def find_existing_toolkit_fork(
            self, target_project_id: int, parent_entity_id: int, parent_project_id: int
    ) -> int | None:
        with db.get_session(target_project_id) as session:
            result = session.query(EliteATool.id).where(
                EliteATool.meta['parent_entity_id'].astext.cast(Integer) == parent_entity_id,
                EliteATool.meta['parent_project_id'].astext.cast(Integer) == parent_project_id,
            ).first()
            return result[0] if result else None

    @web.rpc("applications_get_toolkit_by_id", "get_toolkit_by_id")
    def get_toolkit_by_id(self, project_id: int, toolkit_id: int) -> dict:
        with db.get_session(project_id) as session:
            toolkit = session.query(EliteATool).where(
                EliteATool.id == toolkit_id,
            ).first()
            return serialize(ToolDetails.from_orm(toolkit)) if toolkit else {}

    @web.rpc("applications_configuration_check_connection", "configuration_check_connection")
    def configuration_check_connection(self, type_: str, settings: dict) -> str | None:
        task_id = self.task_node.start_task(
            "indexer_configuration_check_connection",
            kwargs={
                "configuration_type": type_,
                "settings": settings
            },
            pool="indexer",
            meta={
                "task_name": "indexer_configuration_check_connection",
                "configuration_type": type_,
                "user_input_preview": f"check connection {type_}"[:100],
            },
        )
        return self.task_node.join_task(task_id, timeout=60)

    @web.rpc("applications_toolkit_settings_validator", "toolkit_settings_validator")
    def toolkit_settings_validator(self, settings: dict, type_: str, project_id: int, user_id: int) -> str | None:
        tk, external = find_toolkit_schema_by_type_everywhere(type_, project_id, user_id)
        if not tk:
            # Passthrough if no schema found
            return {"ok": True, "result": settings}
        if not external:
            if getattr(getattr(self, "governance_profile", None), "enabled", False) is True:
                # under enforce the validator task gets references, not values, and no resolved secret field
                # (#7281); the run itself still gets them only through its governed slots
                try:
                    settings = mask_schema_secrets(mask_credential_values(settings, is_credential_type), tk)
                except Exception as exc:  # pylint: disable=W0703
                    log.warning("toolkit settings validator: credential fields not masked (%s), not validated",
                                type(exc).__name__)
                    return {"ok": True, "result": settings}
            cache_key = make_validator_cache_key(type_, settings, tk)
            cached = toolkit_validator_cache.get(cache_key)
            if cached is not None:
                return {"ok": True, "result": cached}
            task_id = self.task_node.start_task(
                "indexer_validator",
                kwargs={
                    "toolkit_type": type_,
                    "settings": settings
                },
                pool="indexer",
                meta={
                    "task_name": "indexer_validator",
                    "llm_free": True,
                    "toolkit_type": type_,
                    "project_id": project_id,
                    "user_input_preview": f"validate toolkit {type_}"[:100],
                },
            )
            task_result = self.task_node.join_task(task_id, timeout=60)
            if "error" in task_result:
                return {"ok": False, "error": task_result['error']}

            toolkit_validator_cache.put(cache_key, task_result['result'])
            return {"ok": True, "result": task_result['result']}
        else:
            # TODO: validate by different rpc from external service
            return {"ok": True, "result": settings}

    @web.rpc("applications_configuration_validator", "configuration_validator")
    def configuration_validator(self, settings: dict, type_: str, ) -> str | None:
        task_id = self.task_node.start_task(
            "indexer_configuration_validator",
            kwargs={
                "configuration_type": type_,
                "settings": settings
            },
            pool="indexer",
            meta={
                "task_name": "indexer_configuration_validator",
                "configuration_type": type_,
                "user_input_preview": f"validate configuration {type_}"[:100],
            },
        )
        task_result = self.task_node.join_task(task_id, timeout=60)
        if "error" in task_result:
            raise ValueError(task_result['error'])

        return task_result['result']

    @web.rpc("applications_get_toolkit_available_tools", "get_toolkit_available_tools")
    def get_toolkit_available_tools(self, toolkit_type: str, settings: dict) -> dict:
        """
        Get available tools and per-tool JSON schemas for a toolkit instance.

        This is used by the UI when spec-dependent tool enumeration is needed
        (e.g. OpenAPI where tools depend on the spec provided in settings).

        Args:
            toolkit_type: toolkit type string (e.g. 'openapi')
            settings: persisted toolkit settings

        Returns:
            {
              "tools": [{"name": str, "description": str}],
              "args_schemas": {"tool_name": <json schema dict>}
            }
        """
        task_id = self.task_node.start_task(
            "indexer_toolkit_available_tools",
            kwargs={
                "toolkit_type": toolkit_type,
                "settings": settings,
            },
            pool="indexer",
            meta={
                "task_name": "indexer_toolkit_available_tools",
                "toolkit_type": toolkit_type,
                "user_input_preview": f"list tools {toolkit_type}"[:100],
            },
        )
        return self.task_node.join_task(task_id, timeout=60)

    @web.rpc("applications_discover_mcp_tools", "discover_mcp_tools")
    def discover_mcp_tools(self, toolkit_type: str, settings: dict) -> dict | str:
        """
        Discover tools from an MCP server by calling the SDK's check_connection.

        This is used by the "Load Tools" button for MCP toolkit configuration.
        The SDK connects to the MCP server and retrieves the list of available tools
        along with their input schemas.

        Args:
            toolkit_type: MCP toolkit type (e.g., 'mcp_github_copilot')
            settings: Toolkit settings (credentials, etc.)

        Returns:
            On success: {
                "tools": [{"name": str, "description": str, "inputSchema": dict}],
                "args_schemas": {"tool_name": <json schema dict>}
            }
            On error: str with error message
        """
        task_id = self.task_node.start_task(
            "indexer_configuration_check_connection",
            kwargs={
                "configuration_type": toolkit_type,
                "settings": settings,
            },
            pool="indexer",
            meta={
                "task_name": "indexer_configuration_check_connection",
                "toolkit_type": toolkit_type,
                "user_input_preview": f"discover MCP tools {toolkit_type}"[:100],
            },
        )
        return self.task_node.join_task(task_id, timeout=60)

    @web.rpc("applications_test_toolkit_tool_sio", "test_toolkit_tool_sio")
    def test_toolkit_tool_sio(self,
                              sid: str | None,
                              data: dict,
                              sio_event: str = "test_toolkit_tool",
                              start_event_content: Optional[dict] = None,
                              await_task_timeout: int = -1,
                              chat_project_id: Optional[int] = None,
                              platform_read: bool = False,
                              **kwargs
                              ) -> dict:
        """
        Test a single toolkit tool using the indexer_test_toolkit_tool method.

        Under governance the run is admitted as a development run of the caller (#7229): ``toolkit_test``, or
        ``index_on_demand`` for ``index_data``. ``platform_read``: the platform's own read of chat attachments (a built-in
        toolkit with no credential), set by ``utils/attachments.py`` only; the socket and REST handlers never pass it.

        Args:
            sid: Socket ID for real-time communication
            data: Test parameters containing:
                - toolkit_config: Toolkit initialization parameters (required)
                - tool_name: Name of the tool to test (required)
                - tool_params: Parameters to pass to the tool execution (optional, defaults to {})
                - project_id: Project ID (required)
                - llm_model: LLM model to use (optional)
                - llm_settings: LLM configuration settings (optional)
                - runtime_config: Runtime configuration (optional)
            sio_event: SIO event name for communication
            start_event_content: Additional content for start event
            await_task_timeout: Timeout for task completion (-1 for no wait)

        Returns:
            Dictionary with task_id and optionally result if awaited
        """
        if start_event_content is None:
            start_event_content = {}
        # the caller's data never carries what only Main sets on a dispatch (an envelope, its context, a run id, the
        # run token, the markers): a toolkit run runs only under the admission made for it (C9-SEC-32)
        removed = strip_platform_fields(data)
        if removed:
            log.warning("test_toolkit_tool_sio: platform fields removed from the caller's data: %s", removed)

        # Generate unique IDs for tracking
        data['message_id'] = data.get('message_id', str(uuid4()))
        data['stream_id'] = data.get('stream_id', data['message_id'])

        # Basic validation
        if not data.get('toolkit_config'):
            raise ValueError("toolkit_config is required")
        if not data.get('tool_name'):
            raise ValueError("tool_name is required")

        tool_name = data.get('tool_name')
        project_id = data.get('project_id')
        if not project_id:
            raise ValueError("project_id is required")
        data['chat_project_id'] = chat_project_id

        if sid and not auth.is_sio_user_in_project(sid, project_id):
            log.warning("Sid %s is not in project %s", sid, project_id)
            raise SioValidationError(
                sio=self.context.sio,
                sid=sid,
                event=sio_event,
                error='User is not authorized for this project',
                stream_id=data.get("stream_id"),
                message_id=data.get("message_id")
            )

        # Ensure tool_params is present (can be empty dict)
        if 'tool_params' not in data:
            data['tool_params'] = {}

        if sid:
            if sid not in auth.sio_users.keys():
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error='No such sid in sio users',
                    stream_id=data.get("stream_id"),
                    message_id=data.get("message_id")
                )

            current_user = auth.current_user(
                auth_data=auth.sio_users[sid]
            )
            data['user_id'] = current_user['id']
            log.debug(f"Got user_id from SID: {data['user_id']} (sid: {sid})")
        else:
            # For direct API calls without SID, try to get user from current session
            try:
                current_user = auth.current_user()
                if current_user and current_user.get('id'):
                    data['user_id'] = current_user['id']
                    log.debug(f"Got user_id from current session: {data['user_id']}")
                else:
                    log.warning("No user_id available from current session")
            except Exception as e:
                log.warning(f"Could not get current user for configuration resolution: {e}")
                log.debug(f"No SID provided and no current user session available")

        user_id = data.get('user_id')
        # The saved toolkit the run tests (its stored row is what admission holds the dispatch to), read before the
        # expansion below rewrites toolkit_config
        toolkit_id = (data.get('toolkit_config') or {}).get('toolkit_id')

        index_permission = INDEX_WRITE_TOOLS.get(tool_name)
        if index_permission:
            stored_toolkit = _stored_index_toolkit(project_id, data.get('toolkit_config') or {})
            denied = _index_write_refusal(project_id, sid, user_id, stored_toolkit, index_permission)
            if denied:
                log.info("Index write %s refused for user %s in project %s: %s",
                         tool_name, user_id, project_id, denied.reason_code)
                placeholder_id = (start_event_content or {}).get('question_id') or data.get('message_id')
                return _toolkit_run_refused(self, sid, sio_event, data, placeholder_id, denied)
            data['toolkit_config'] = stored_toolkit

        toolkit_config = data.get('toolkit_config') or {}
        local_mcp = _test_toolkit_is_local_mcp(project_id, user_id, toolkit_config)
        data['toolkit_config'] = {**toolkit_config, 'meta': with_local_mcp(toolkit_config.get('meta'), local_mcp)}

        try:
            if not (run_identity_applies(sid) and not platform_read):   # an admitted run uses the run token (#7229)
                require_internal_mcp_pat(data.get('toolkit_config', {}), user_id)
        except InternalMcpPatError as pat_err:
            log.info(f"[MCP] Blocking internal MCP tool test for user {user_id}: {pat_err.error_code}")
            raise SioValidationError(
                sio=self.context.sio,
                sid=sid,
                event=sio_event,
                error=str(pat_err),
                stream_id=data['stream_id'],
                message_id=data['message_id'],
            )

        log.debug("Expanding toolkit configurations: user_id=%s, project_id=%s", user_id, project_id)
        try:
            log.debug("Original toolkit_config: %s", _toolkit_config_log_summary(data.get('toolkit_config')))

            toolkit_config = data.get('toolkit_config', {})
            toolkit_type = toolkit_config.get('type', 'unknown_toolkit')

            toolkit_settings_expanded = toolkit_config.get('settings', {})
            if not local_mcp:
                toolkit_settings_expanded = expand_toolkit_settings(
                    toolkit_type, toolkit_settings_expanded, project_id=project_id, user_id=user_id
                )
                validation_result = self.toolkit_settings_validator(toolkit_settings_expanded, type_=toolkit_type, project_id=project_id, user_id=user_id)
                if not validation_result.get('ok'):
                    raise ValueError(f"Toolkit settings validation failed: {validation_result.get('error')}")

            data['toolkit_config'] = {
                'id': toolkit_config.get('toolkit_id', None),
                'type': toolkit_type,  # Preserve the toolkit type
                'toolkit_name': toolkit_config.get('toolkit_name', 'unknown_toolkit'),
                'settings': toolkit_settings_expanded,
                'meta': with_local_mcp({}, local_mcp),
            }

            log.debug("Expanded toolkit_config: %s", _toolkit_config_log_summary(data['toolkit_config']))
        except Exception as e:
            log.error(f"Error expanding toolkit configurations: {str(e)}")
            # Continue with original config if expansion fails
            log.warning("Continuing with original toolkit configuration")

        try:
            # admitted under enforce (#7229): an internal MCP toolkit gets the run token, like any admitted run
            resolve_internal_mcp_tools([data['toolkit_config']], user_id, project_id)
        except Exception as e:
            log.warning(f"Failed to resolve internal MCP toolkit for test: {e}")

        # A saved Microsoft/OAuth login answers the test like a browser token; the secrets never go to the runtime
        if not platform_read:
            inject_toolkit_run_logins(data, project_id, user_id)

        # Get project-specific auth_token from secrets (not exposed to user)
        try:
            data['project_auth_token'], data['auth_session'] = get_predict_token_and_session(
                project_id, data['user_id'], sid, run_identity=not platform_read)
            data['session_cookie_name'] = get_session_cookie_name() if data['auth_session'] else None
            data['deployment_url'] = get_predict_base_url(project_id)
            data['public_url'] = get_public_base_url()
        except Exception as e:
            log.warning(f"Failed to retrieve project secrets: {e}")

        # Resolve openai_compatible from the model registry and stamp it into llm_settings so the
        # SDK's get_llm picks the right provider (ChatOpenAI vs ChatAnthropic) for openai-compatible
        # models whose name contains "claude"/"anthropic". The model may be owned by the project or
        # shared into it from the public project (the test UI does not send model_project_id), so we
        # resolve against the same visibility set the UI offered: private models plus public models
        # with shared==True (configurations_get_models include_shared=True). A non-shared public
        # model is correctly invisible here. Best-effort: on failure or no match, leave llm_settings
        # as-is (get_llm defaults openai_compatible to False).
        try:
            llm_settings = data.get('llm_settings') or {}
            if 'openai_compatible' not in llm_settings:
                model_name = data.get('llm_model') or llm_settings.get('model_name')
                if model_name:
                    models_response = rpc_tools.RpcMixin().rpc.timeout(3).configurations_get_models(
                        project_id=project_id, section='llm', include_shared=True
                    ) or {}
                    for model in models_response.get('items', []):
                        if model.get('name') == model_name:
                            llm_settings['openai_compatible'] = bool(model.get('openai_compatible', False))
                            data['llm_settings'] = llm_settings
                            break
        except Exception as e:
            log.warning(f"Failed to resolve openai_compatible for test_toolkit_tool: {e}")

        # Add authentication parameters to the data (don't expose auth_token to user)

        # Get room for SIO communication
        room = get_event_room(
            event_name=sio_event,
            room_id=data['stream_id']
        )

        if sid:
            guard_test_stream(self, sid, sio_event, data)
            self.context.sio.enter_room(sid, room)

        # Log the parameters being passed to indexer for debugging
        log.debug(f"Testing toolkit tool: {tool_name} with toolkit_config keys: {list(data.get('toolkit_config', {}).keys())} and tool_params: {data.get('tool_params', {})}")

        # Governed (#7229): admitted from the authenticated caller, the entry point from the tool asked for; the
        # attachment read is not admitted and must carry no credential. None when governance is off
        admission = CREDENTIAL_FREE if platform_read else admission_request_from(
            self, sid=sid, project_id=project_id, binding_project_id=project_id, version_row=None,
            run_kind="interactive", entry_point=ENTRY_INDEX_ON_DEMAND if tool_name == 'index_data' else ENTRY_TOOLKIT_TEST,
            toolkit_id=toolkit_id,
        )
        # a {{secret.*}} outside a credential configuration would be resolved where no slot governs it: admission refuses
        free_form_secret = has_free_form_secret(self, {'project_id': project_id,
                                                       'tools': [data.get('toolkit_config') or {}]}) or (
            is_governed(self) and has_secret_template(data.get('tool_params')))

        # Prepare kwargs without stream_id and message_id since they're passed as args
        task_kwargs = {k: v for k, v in data.items() if k not in ['stream_id', 'message_id']}

        # Unsecret the entire task data once before creating the task; a governed run is reference-only: its credential
        # configurations are sealed at dispatch, and nothing else may carry a secret
        if not is_governed(self):
            try:
                VaultClient(project_id).unsecret(task_kwargs)
                log.debug("Unsecreted all task data including toolkit_config and tool_params")
            except Exception as e:
                log.warning(f"Failed to unsecret task data: {e}")
        mark_free_form_secret(data if tool_name == 'index_data' else task_kwargs, free_form_secret)

        # Start the test toolkit tool task
        meta_toolkit_config = redact_internal_mcp_secrets(task_kwargs.get('toolkit_config', {}))
        # A chat-hosted participant waits on its own question_id; the response uuid
        # was never sent to it, so an error addressed to that uuid leaves the entry
        # spinning (same resolution as predict_sio).
        client_placeholder_id = (
            start_event_content.get('question_id') if start_event_content else None
        ) or data.get('message_id')
        if tool_name == 'index_data':
            try:
                task_id = start_index_task(self.task_node, data, sio_event, admission=admission)
            except AdmissionDenied as denied:
                return _toolkit_run_refused(self, sid, sio_event, data, client_placeholder_id, denied)
            except (IndexRunInProgressError, IndexMetaLockTimeoutError) as e:
                # Nothing above catches errors on this socket path, so an unplumbed
                # dispatch refusal would kill the UI Reindex silently.
                log.info(f"Index dispatch refused for project {project_id}: {e}")
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error=str(e),
                    stream_id=data.get('stream_id'),
                    message_id=client_placeholder_id,
                )
            except (PoolSaturationError, MaintenanceInProgressError) as e:
                # These carry the platform's own status mapping — saturation is a 503 with
                # retry_after that clients back off on — so the typed exception must reach
                # REST/RPC callers unchanged, including the ones that pass a sid. The socket
                # has no other channel, so it gets a user-facing notice: constructing
                # SioValidationError emits it, and it is deliberately not raised. Their
                # str() names an internal pool/task and is for the log only.
                log.info(f"Index dispatch refused for project {project_id}: {e}")
                if sid:
                    SioValidationError(
                        sio=self.context.sio,
                        sid=sid,
                        event=sio_event,
                        error=(
                            'The service is busy processing other requests.'
                            ' Please try again in a few seconds.'
                            if isinstance(e, PoolSaturationError) else
                            'Indexing is unavailable while maintenance is in progress.'
                            ' Please try again shortly.'
                        ),
                        stream_id=data.get('stream_id'),
                        message_id=client_placeholder_id,
                    )
                raise
            except BudgetDoorClosedError as budget_error:
                if not sid:
                    raise
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error=budget_error.message,
                    stream_id=data.get('stream_id'),
                    message_id=client_placeholder_id,
                    code=RUN_NOT_STARTED_CODE,
                ) from budget_error
            except Exception as e:
                # A meta write that fails stops the worker it already dispatched, so an
                # unexpected error here aborts the run with no later event to report it.
                # Callers with no socket keep the original exception and its status mapping.
                log.exception(f"Index dispatch failed for project {project_id}: {e}")
                if not sid:
                    raise
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error="Failed to start indexing, please try again",
                    stream_id=data.get('stream_id'),
                    message_id=client_placeholder_id,
                    code=RUN_NOT_STARTED_CODE,
                ) from e
        else:
            try:
                task_id = self.task_node.start_task(
                    "indexer_test_toolkit_tool",
                    args=[data['stream_id'], data['message_id']],
                    kwargs=task_kwargs,
                    pool="agents",
                    admission=admission,
                    meta={
                        "task_name": "indexer_test_toolkit_tool",
                        "project_id": project_id,
                        'chat_project_id': chat_project_id,
                        "message_id": data['message_id'],
                        "stream_id": data['stream_id'],
                        "question_id": start_event_content.get('question_id') if start_event_content else None,
                        "sio_event": sio_event,
                        "toolkit_config": meta_toolkit_config,
                        "tool_name": task_kwargs.get('tool_name', ''),
                        "tool_params": task_kwargs.get('tool_params', {}),
                        "user_input_preview": f"test tool {task_kwargs.get('tool_name', '')}: {task_kwargs.get('tool_params', {})}"[:100],
                        "user_id": task_kwargs.get('user_id', ''),
                        "deployment_url": task_kwargs.get('deployment_url', ''),
                        "project_auth_token": task_kwargs.get('project_auth_token', ''),
                        "auth_session": task_kwargs.get('auth_session'),
                        "session_cookie_name": task_kwargs.get('session_cookie_name'),
                        "user_context": {
                            "user_id": task_kwargs.get("user_id", None),
                            "project_id": project_id,
                        },
                    },
                )
            except AdmissionDenied as denied:
                return _toolkit_run_refused(self, sid, sio_event, data, client_placeholder_id, denied)
            except BudgetDoorClosedError as budget_error:
                # REST callers and the attachment read (its chat turn reports the error itself) get the typed refusal
                if not sid or platform_read:
                    raise
                run = SimpleNamespace(
                    project_id=project_id, stream_id=data['stream_id'], message_id=data['message_id'],
                    interaction_uuid=data.get('interaction_uuid'),
                )
                _report_budget_door_closed(
                    self, budget_error, run, data, chat_project_id, sio_event, start_event_content,
                )
                # sid=None: the client already has the coded exception; still raised so chat_all.py cleans up
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=None,
                    event=sio_event,
                    error=budget_error.message,
                    stream_id=data['stream_id'],
                    message_id=client_placeholder_id,
                ) from budget_error

        # Handle pool saturation: start_task returns None when no workers available
        if task_id is None:
            log.warning(
                "Pool 'agents' saturated - no workers available for project_id=%s",
                project_id
            )
            raise PoolSaturationError(pool="agents", retry_after=5)

        # Send start event
        self.stream_response(sio_event, {
            "type": "start_task",
            "stream_id": data['stream_id'],
            "message_id": data['message_id'],
            "sio_event": sio_event,
            "content": {'task_id': task_id, **start_event_content},
        })

        # Wait for task completion if requested
        if await_task_timeout > 0:
            result = self.task_node.join_task(task_id, timeout=int(await_task_timeout))
            if result is not ...:
                return {"result": result}
            _cancel_abandoned_task(self, task_id, int(await_task_timeout), "test_toolkit_tool_sio")

        return {"task_id": task_id}

    @web.rpc("applications_test_mcp_connection_sio", "test_mcp_connection_sio")
    def test_mcp_connection_sio(self,
                                sid: str | None,
                                data: dict,
                                sio_event: str = "test_mcp_connection",
                                start_event_content: Optional[dict] = None,
                                await_task_timeout: int = -1,
                                chat_project_id: Optional[int] = None,
                                **kwargs
                                ) -> dict:
        """
        Test MCP server connection using protocol-level list_tools.

        This method verifies MCP server connectivity and authentication by calling
        the protocol-level tools/list JSON-RPC method (NOT executing a tool).
        This is ideal for auth checks as it validates the connection without
        requiring any tool execution.

        Args:
            sid: Socket ID for real-time communication
            data: Test parameters containing:
                - toolkit_config: MCP toolkit configuration (required, must have type='mcp')
                - project_id: Project ID (required)
                - mcp_tokens: MCP OAuth tokens (optional)
            sio_event: SIO event name for communication
            start_event_content: Additional content for start event
            await_task_timeout: Timeout for task completion (-1 for no wait)

        Returns:
            Dictionary with task_id and optionally result if awaited
        """
        if start_event_content is None:
            start_event_content = {}
        # as in test_toolkit_tool_sio: the caller never sets the run id or anything else only Main may set (#7191)
        removed = strip_platform_fields(data)
        if removed:
            log.warning("test_mcp_connection_sio: platform fields removed from the caller's data: %s", removed)

        # Generate unique IDs for tracking
        data['message_id'] = data.get('message_id', str(uuid4()))
        data['stream_id'] = data.get('stream_id', data['message_id'])

        # Basic validation
        if not data.get('toolkit_config'):
            raise ValueError("toolkit_config is required")

        toolkit_config = data.get('toolkit_config', {})
        toolkit_type = toolkit_config.get('type', 'unknown')
        if not toolkit_type.startswith('mcp'):
            raise ValueError(f"test_mcp_connection only works with MCP toolkits, got type: {toolkit_type}")

        project_id = data.get('project_id')
        if not project_id:
            raise ValueError("project_id is required")
        data['chat_project_id'] = chat_project_id

        if not sid:
            # Unchanged: a caller without a socket never got past the membership check here
            return
        ensure_sio_user_in_project(
            self.context.sio, sid, project_id, sio_event, data.get("stream_id"), data.get("message_id"),
        )

        if sid:
            if sid not in auth.sio_users.keys():
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error='No such sid in sio users',
                    stream_id=data.get("stream_id"),
                    message_id=data.get("message_id")
                )

            current_user = auth.current_user(
                auth_data=auth.sio_users[sid]
            )
            data['user_id'] = current_user['id']
            log.debug(f"Got user_id from SID: {data['user_id']} (sid: {sid})")
        else:
            # For direct API calls without SID, try to get user from current session
            try:
                current_user = auth.current_user()
                if current_user and current_user.get('id'):
                    data['user_id'] = current_user['id']
                    log.debug(f"Got user_id from current session: {data['user_id']}")
                else:
                    log.warning("No user_id available from current session")
            except Exception as e:
                log.warning(f"Could not get current user for configuration resolution: {e}")
                log.debug(f"No SID provided and no current user session available")

        user_id = data.get('user_id')
        local_mcp = _test_toolkit_is_local_mcp(project_id, user_id, toolkit_config)
        toolkit_config = {**toolkit_config, 'meta': with_local_mcp(toolkit_config.get('meta'), local_mcp)}
        data['toolkit_config'] = toolkit_config

        try:
            require_internal_mcp_pat(toolkit_config, user_id)
        except InternalMcpPatError as pat_err:
            log.info(f"[MCP] Blocking internal MCP connection test for user {user_id}: {pat_err.error_code}")
            raise SioValidationError(
                sio=self.context.sio,
                sid=sid,
                event=sio_event,
                error=str(pat_err),
                stream_id=data['stream_id'],
                message_id=data['message_id'],
            )

        try:

            toolkit_settings_expanded = toolkit_config.get('settings', {})
            if not local_mcp:
                toolkit_settings_expanded = expand_toolkit_settings(
                    toolkit_type, toolkit_settings_expanded, project_id=project_id, user_id=user_id
                )
                validation_result = self.toolkit_settings_validator(toolkit_settings_expanded, type_=toolkit_type, project_id=project_id, user_id=user_id)
                if not validation_result.get('ok'):
                    raise ValueError(f"Toolkit settings validation failed: {validation_result.get('error')}")

            data['toolkit_config'] = {
                'id': toolkit_config.get('toolkit_id', None),
                'type': toolkit_type,
                'toolkit_name': toolkit_config.get('toolkit_name', 'mcp_connection_test'),
                'settings': toolkit_settings_expanded,
                'meta': with_local_mcp({}, local_mcp),
            }

        except Exception as e:
            log.error(f"Error expanding MCP toolkit configurations: {str(e)}")
            log.warning("Continuing with original toolkit configuration")

        try:
            resolve_internal_mcp_tools([data['toolkit_config']], user_id, project_id, admitted_run=False)
        except Exception as e:
            log.warning(f"Failed to resolve internal MCP toolkit for test: {e}")

        # A saved MCP login (#7643) answers the test like a browser token; its secrets never go to the runtime
        login_payload = {'tools': [data['toolkit_config']], 'mcp_tokens': dict(data.get('mcp_tokens') or {})}
        # A (re-)login check must reach the sign-in, so the current saved login does not answer it
        if not data.pop('skip_stored_logins', False):
            # Not an admitted task: no credential decision is made, so nothing to wait for at dispatch
            inject_stored_logins(login_payload, project_id, user_id, defer=False)
        else:
            from ..utils.stored_oauth_tokens import strip_mcp_login_secrets  # pylint: disable=C0415
            strip_mcp_login_secrets(login_payload['tools'])
        data['mcp_tokens'] = login_payload['mcp_tokens']

        # Get project-specific auth_token from secrets
        try:
            data['project_auth_token'], data['auth_session'] = get_predict_token_and_session(project_id, data['user_id'], sid)
            data['session_cookie_name'] = get_session_cookie_name() if data['auth_session'] else None
            data['deployment_url'] = get_predict_base_url(project_id)
            data['public_url'] = get_public_base_url()
        except Exception as e:
            log.warning(f"Failed to retrieve project secrets: {e}")

        # Get room for SIO communication
        room = get_event_room(
            event_name=sio_event,
            room_id=data['stream_id']
        )

        if sid:
            guard_test_stream(self, sid, sio_event, data)
            self.context.sio.enter_room(sid, room)

        # Prepare kwargs without stream_id and message_id since they're passed as args
        task_kwargs = {k: v for k, v in data.items() if k not in ['stream_id', 'message_id']}

        # Unsecret the entire task data once before creating the task
        try:
            VaultClient(project_id).unsecret(task_kwargs)
            log.debug("Unsecreted all task data including toolkit_config")
        except Exception as e:
            log.warning(f"Failed to unsecret task data: {e}")

        # Start the test MCP connection task
        meta_toolkit_config = redact_internal_mcp_secrets(task_kwargs.get('toolkit_config', {}))
        task_id = self.task_node.start_task(
            "indexer_test_mcp_connection",
            args=[data['stream_id'], data['message_id']],
            kwargs=task_kwargs,
            pool="agents",
            meta={
                "task_name": "indexer_test_mcp_connection",
                "llm_free": True,  # lists the server's tools only, so a used-up budget does not refuse it
                "project_id": project_id,
                'chat_project_id': chat_project_id,
                "message_id": data['message_id'],
                "stream_id": data['stream_id'],
                "question_id": start_event_content.get('question_id') if start_event_content else None,
                "sio_event": sio_event,
                "user_input_preview": "test MCP connection",
                "toolkit_config": meta_toolkit_config,
                "user_id": task_kwargs.get('user_id', ''),
                "deployment_url": task_kwargs.get('deployment_url', ''),
                "project_auth_token": task_kwargs.get('project_auth_token', ''),
                "auth_session": task_kwargs.get('auth_session'),
                "session_cookie_name": task_kwargs.get('session_cookie_name'),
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

        # Send start event
        self.stream_response(sio_event, {
            "type": "start_task",
            "stream_id": data['stream_id'],
            "message_id": data['message_id'],
            "sio_event": sio_event,
            "content": {'task_id': task_id, **start_event_content},
        })

        # Wait for task completion if requested
        if await_task_timeout > 0:
            result = self.task_node.join_task(task_id, timeout=int(await_task_timeout))
            if result is not ...:
                return {"result": result}
            _cancel_abandoned_task(self, task_id, int(await_task_timeout), "test_mcp_connection_sio")

        return {"task_id": task_id}

    @web.rpc("applications_mcp_sync_tools_sio", "mcp_sync_tools_sio")
    def mcp_sync_tools_sio(self,
                           sid: str | None,
                           data: dict,
                           sio_event: str = "mcp_sync_tools",
                           start_event_content: Optional[dict] = None,
                           await_task_timeout: int = -1,
                           **kwargs
                           ) -> dict:
        """
        Sync/fetch tools from a remote MCP server.

        This method discovers available tools from a remote MCP server without
        requiring a saved toolkit. If the server requires OAuth authorization,
        it will emit an 'mcp_authorization_required' socket event.

        Args:
            sid: Socket ID for real-time communication
            data: Parameters containing:
                - url: MCP server HTTP URL (required)
                - headers: HTTP headers for authentication (optional)
                - timeout: Request timeout in seconds (optional, default 60)
                - mcp_tokens: MCP OAuth tokens (optional)
                - project_id: Project ID (required)
                - ssl_verify: Verify SSL (optional, default True)
            sio_event: SIO event name for communication
            start_event_content: Additional content for start event
            await_task_timeout: Timeout for task completion (-1 for no wait)

        Returns:
            Dictionary with task_id and optionally result if awaited
        """
        if start_event_content is None:
            start_event_content = {}
        # as in test_toolkit_tool_sio: the caller never sets the run id or anything else only Main may set (#7191)
        removed = strip_platform_fields(data)
        if removed:
            log.warning("mcp_sync_tools_sio: platform fields removed from the caller's data: %s", removed)

        # Generate unique IDs for tracking
        data['message_id'] = data.get('message_id', str(uuid4()))
        data['stream_id'] = data.get('stream_id', data['message_id'])

        # Basic validation
        if not data.get('url'):
            raise ValueError("MCP server URL is required")

        project_id = data.get('project_id')
        if not project_id:
            raise ValueError("project_id is required")

        if sid:
            if sid not in auth.sio_users.keys():
                raise SioValidationError(
                    sio=self.context.sio,
                    sid=sid,
                    event=sio_event,
                    error='No such sid in sio users',
                    stream_id=data.get("stream_id"),
                    message_id=data.get("message_id")
                )

            current_user = auth.current_user(
                auth_data=auth.sio_users[sid]
            )
            data['user_id'] = current_user['id']
            log.debug(f"Got user_id from SID: {data['user_id']} (sid: {sid})")
        else:
            # For direct API calls without SID, try to get user from current session
            try:
                current_user = auth.current_user()
                if current_user and current_user.get('id'):
                    data['user_id'] = current_user['id']
                    log.debug(f"Got user_id from current session: {data['user_id']}")
            except Exception as e:
                log.warning(f"Could not get current user: {e}")

        # Get room for SIO communication
        room = get_event_room(
            event_name=sio_event,
            room_id=data['stream_id']
        )

        if sid:
            self.context.sio.enter_room(sid, room)

        log.debug(f"MCP sync tools request: url={data.get('url')}, project_id={project_id}")

        login_reference = data.pop('mcp_login_configuration', None)
        if login_reference:
            data['mcp_tokens'] = mcp_tokens_with_saved_login(
                data['url'], login_reference, data.get('mcp_tokens'), project_id, data.get('user_id'),
                data.get('toolkit_type'),
            )

        # Prepare kwargs without stream_id and message_id since they're passed as args
        task_kwargs = {k: v for k, v in data.items() if k not in ['stream_id', 'message_id']}

        # Substitute {{secret.xxx}} placeholders in headers before dispatching the task
        try:
            VaultClient(project_id).unsecret(task_kwargs.get('headers', {}))
            log.debug("Unsecreted MCP headers")
        except Exception as e:
            log.warning(f"Failed to unsecret headers: {e}")

        # Start the MCP sync tools task
        task_id = self.task_node.start_task(
            "indexer_mcp_sync_tools",
            args=[data['stream_id'], data['message_id']],
            kwargs=task_kwargs,
            pool="agents",
            meta={
                "task_name": "indexer_mcp_sync_tools",
                "llm_free": True,  # lists the server's tools only, so a used-up budget does not refuse it
                "project_id": project_id,
                "message_id": data['message_id'],
                "stream_id": data['stream_id'],
                "sio_event": sio_event,
                "user_input_preview": f"sync MCP tools {data.get('url', '')}"[:100],
                "url": data.get('url', ''),
                "user_id": task_kwargs.get('user_id', ''),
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

        # Send start event
        self.stream_response(sio_event, {
            "type": "start_task",
            "stream_id": data['stream_id'],
            "message_id": data['message_id'],
            "sio_event": sio_event,
            "content": {'task_id': task_id, **start_event_content},
        })

        # Wait for task completion if requested
        if await_task_timeout > 0:
            result = self.task_node.join_task(task_id, timeout=int(await_task_timeout))
            if result is not ...:
                return {"result": result}
            _cancel_abandoned_task(self, task_id, int(await_task_timeout), "mcp_sync_tools_sio")

        return {"task_id": task_id}

    @web.rpc("applications_clone_version", "clone_version")
    def clone_version(self, project_id: int, application_id: str, version_id: int, new_version_name: str, author_id: int) -> dict:
        try:
            with db.get_session(project_id) as session:
                app_version: ApplicationVersion = session.query(ApplicationVersion).filter(
                    ApplicationVersion.id == version_id
                ).one_or_none()
                if not app_version:
                    return {
                        "error": f"Application version with id '{version_id}' not found"
                    }
                app_details = get_application_details(
                    project_id,
                    application_id,
                    app_version.name,
                    first_existing_version=False,
                    skip_like_details=True
                ).get('data')

                version_details = app_details.get('version_details', {})
                version_details['name'] = new_version_name
                version_details['project_id'] = project_id
                version_details['author_id'] = author_id
                version_details['user_id'] = author_id
                version_details['status'] = PublishStatus.draft
                new_version_pd = ApplicationVersionCloneModel.model_validate(version_details)
                application = session.query(Application).get(application_id)
                if not application:
                    return {
                        "error": f"Application with id '{application_id}' doesn't exist"
                    }
                version = create_version(
                    version_data=new_version_pd,
                    application=application,
                    session=session,
                    copy_skills_from_version_id=version_id,
                )
                session.commit()

                # Explicitly load relationships since they are now lazy
                version = session.query(ApplicationVersion).filter(
                    ApplicationVersion.id == version.id
                ).options(
                    selectinload(ApplicationVersion.tools),
                    selectinload(ApplicationVersion.tool_mappings),
                    selectinload(ApplicationVersion.variables),
                    selectinload(ApplicationVersion.tags)
                ).first()

                result = ApplicationVersionDetailModel.from_orm(version)
                return result.model_dump(mode='json')
        except Exception as e:
            log.error(f"Failed to clone application {version_id=}: {e}")
            return {"error": "Can't clone version, check logs for details"}

    @web.rpc("applications_check_version_in_use", "check_version_in_use")
    def check_version_in_use(self, project_id: int, version_id: int) -> dict:
        """
        Check if a version is referenced by any parent agents/pipelines.
        Returns info about referencing parents and available replacement versions.
        """
        with db.get_session(project_id) as session:
            version = session.query(ApplicationVersion).get(version_id)
            if not version:
                return {'error': 'Version not found'}

            if version.name == 'latest':
                return {'error': 'You cannot delete latest application version'}

            # Check if version is referenced by any parent agents/pipelines
            referencing_tools = session.query(EliteATool).filter(
                EliteATool.type == 'application',
                EliteATool.settings['application_version_id'].astext.cast(Integer) == version_id
            ).all()

            # Get detailed info about referencing parents
            referencing_parents = []
            for tool in referencing_tools:
                # Find all entity mappings for this tool to get parent info
                mappings = session.query(EntityToolMapping).filter(
                    EntityToolMapping.tool_id == tool.id
                ).all()

                for mapping in mappings:
                    # Get the parent application info
                    parent_version = session.query(ApplicationVersion).filter(
                        ApplicationVersion.id == mapping.entity_version_id
                    ).first()

                    if parent_version:
                        parent_app = session.query(Application).filter(
                            Application.id == parent_version.application_id
                        ).first()

                        if parent_app:
                            referencing_parents.append({
                                'application_id': parent_app.id,
                                'application_name': parent_app.name,
                                'application_type': parent_version.agent_type,
                                'version_id': parent_version.id,
                                'version_name': parent_version.name,
                                'tool_id': tool.id,
                            })

            # Get available versions for replacement (excluding the one being deleted)
            available_versions = session.query(ApplicationVersion).filter(
                ApplicationVersion.application_id == version.application_id,
                ApplicationVersion.id != version_id
            ).all()

            replacement_versions = [
                {
                    'id': v.id,
                    'name': v.name,
                    'created_at': v.created_at.isoformat() if v.created_at else None,
                }
                for v in available_versions
            ]

            return {
                # Only report in_use if there are actual valid parent references
                # Orphan tools (without valid mappings) will be cleaned up during delete
                'in_use': len(referencing_parents) > 0,
                'referencing_parents': referencing_parents,
                'replacement_versions': replacement_versions,
                'version_name': version.name,
                'application_id': version.application_id,
            }

    @web.rpc("applications_delete_application_version", "delete_application_version")
    def application_delete_version(
        self, project_id: int, version_id: int, replacement_version_id: int = None
    ) -> dict:
        """
        Delete an application version. If the version is in use and replacement_version_id
        is provided, update all references to the replacement version before deleting.
        """
        with db.get_session(project_id) as session:
            version = session.query(ApplicationVersion).get(version_id)
            if not version:
                return {'error': 'Version not found'}

            # Check if this version is marked as default
            if version.application.meta.get('default_version_id') == version_id:
                return {'error': 'You cannot delete the default application version'}

            if version.name == 'base':
                return {'error': 'You cannot delete base application version'}

            # Block deletion of published or embedded versions
            if version.status in (PublishStatus.published, PublishStatus.embedded):
                return {
                    'error': 'Cannot delete a published or embedded version. '
                             'Unpublish first.',
                    'blocked_status': version.status,
                }

            # Check if version is referenced by any parent agents/pipelines
            referencing_tools = session.query(EliteATool).filter(
                EliteATool.type == 'application',
                EliteATool.settings['application_version_id'].astext.cast(Integer) == version_id
            ).all()

            # Separate tools with valid parent mappings from orphan tools
            tools_with_parents = []
            orphan_tools = []

            for tool in referencing_tools:
                # Check if this tool has any valid parent mappings
                mappings = session.query(EntityToolMapping).filter(
                    EntityToolMapping.tool_id == tool.id
                ).all()

                has_valid_parent = False
                for mapping in mappings:
                    parent_version = session.query(ApplicationVersion).filter(
                        ApplicationVersion.id == mapping.entity_version_id
                    ).first()
                    if parent_version:
                        has_valid_parent = True
                        break

                if has_valid_parent:
                    tools_with_parents.append(tool)
                else:
                    orphan_tools.append(tool)

            # Delete orphan tools automatically (they have no valid parent)
            for orphan_tool in orphan_tools:
                session.delete(orphan_tool)

            if orphan_tools:
                log.info(f"Cleaned up {len(orphan_tools)} orphan tool references for version {version_id}")

            # Only require replacement if there are tools with valid parent mappings
            if tools_with_parents:
                if not replacement_version_id:
                    # Version is in use but no replacement provided - return error
                    return {
                        'error': 'Version is in use and no replacement version provided. '
                                 'Use check_version_in_use first to get replacement options.'
                    }

                # Verify the replacement version exists and belongs to the same application
                new_version = session.query(ApplicationVersion).get(replacement_version_id)
                if not new_version:
                    return {'error': f'Replacement version {replacement_version_id} not found'}

                if new_version.application_id != version.application_id:
                    return {'error': 'Replacement version must belong to the same application'}

                # Update all tools with valid parents to point to the new version
                updated_count = 0
                for tool in tools_with_parents:
                    new_settings = dict(tool.settings) if tool.settings else {}
                    new_settings['application_version_id'] = replacement_version_id
                    tool.settings = new_settings
                    updated_count += 1

                session.flush()
                log.info(f"Updated {updated_count} references from version {version_id} to {replacement_version_id}")

            # Capture version data before deletion for event
            version_data = {
                'id': version.id,
                'application_id': version.application_id,
                'project_id': project_id,
                'status': version.status,
                'meta': dict(version.meta) if version.meta else {},
            }

            # Delete the version
            detach_skills_for_entity_versions(session, [version_id])

            # Before the delete: the version foreign key sets schedule.version_id to NULL once the row is gone
            from ..utils.schedule_lifecycle import disable_version_schedules
            disabled_schedules = disable_version_schedules(session, [version_id])

            session.delete(version)
            session.commit()
            _notify_version_schedules_disabled(project_id, disabled_schedules)

            self.context.event_manager.fire_event(
                ApplicationEvents.application_version_deleted.value, version_data
            )

            return {
                'ok': True,
                'updated_references': len(tools_with_parents),
                'cleaned_orphans': len(orphan_tools)
            }

    @web.rpc("applications_batch_replace_version_references", "batch_replace_version_references")
    def batch_replace_version_references(
        self,
        project_id: int,
        old_version_id: int,
        new_version_id: int,
        delete_old_version: bool = True
    ) -> dict:
        """
        Replace all references to old_version_id with new_version_id across all parent agents/pipelines,
        then optionally delete the old version.
        """
        with db.get_session(project_id) as session:
            # Verify the new version exists
            new_version = session.query(ApplicationVersion).get(new_version_id)
            if not new_version:
                return {'error': f'Replacement version {new_version_id} not found'}

            old_version = session.query(ApplicationVersion).get(old_version_id)
            if not old_version:
                return {'error': f'Version {old_version_id} not found'}

            # Find all tools referencing the old version
            referencing_tools = session.query(EliteATool).filter(
                EliteATool.type == 'application',
                EliteATool.settings['application_version_id'].astext.cast(Integer) == old_version_id
            ).all()

            updated_count = 0
            for tool in referencing_tools:
                # Update the tool's settings to point to new version
                new_settings = dict(tool.settings) if tool.settings else {}
                new_settings['application_version_id'] = new_version_id
                tool.settings = new_settings
                updated_count += 1

            session.flush()

            # Optionally delete the old version
            disabled_schedules = []
            if delete_old_version:
                from ..utils.schedule_lifecycle import disable_version_schedules
                disabled_schedules = disable_version_schedules(session, [old_version_id])
                session.delete(old_version)

            session.commit()
            _notify_version_schedules_disabled(project_id, disabled_schedules)

            return {
                'ok': True,
                'updated_references': updated_count,
                'old_version_deleted': delete_old_version
            }

    @web.rpc("applications_get_application_version_details_expanded", "get_application_version_details_expanded")
    def get_application_version_details_expanded(
        self,
        project_id: int,
        application_id: int,
        version_id: int,
        user_id: int,
        llm_project_id: Optional[int] = None,
        **kwargs
    ) -> dict:
        try:
            version_details = get_application_version_details_expanded(
                project_id=project_id,
                application_id=application_id,
                version_id=version_id,
                user_id=user_id,
                llm_project_id=llm_project_id,
            )
        except (ApplicationVersionNonFoundError, ApplicationToolExpandedError) as e:
            return {'error': str(e)}
        except ValidationError as e:
            # Credential type and name only (EL-7011 US-09 R2.4); the input values may hold secrets
            from ..utils.schedule_prerun import credential_errors_of
            credential_errors = credential_errors_of(e)
            log.warning("Expansion of application version details failed: %s", credential_errors or e.error_count())
            if credential_errors:
                return {'error': 'A credential of the version cannot be used', 'credential_errors': credential_errors}
            return {'error': f'Can not get application details for {version_id=}'}
        except Exception as e:
            log.error("Expanssion of application version details failed")
            log.error(e)
            import traceback
            log.error(traceback.format_exc())
            return {'error': f'Can not get application details for {version_id=}'}

        return version_details

    @web.rpc("applications_get_toolkit_by_id_expanded", "get_toolkit_by_id_expanded")
    def get_toolkit_by_id_expanded(
        self,
        project_id: int,
        toolkit_id: int,
        user_id: int,
        **kwargs
    ) -> dict:
        with db.get_session(project_id) as session:
            toolkit = session.query(EliteATool).where(
                EliteATool.id == toolkit_id,
            ).first()
            if not toolkit:
                return {}
            toolkit_dict = toolkit.to_json()
            toolkit_dict['project_id'] = project_id
            toolkit_dict['user_id'] = user_id
            try:
                toolkit_details = ToolValidatedDetails.model_validate(toolkit_dict)
            except ApplicationToolExpandedError as ex:
                return {'error': str(ex)}
            except Exception as ex:
                log.error(ex)
                return {'error': f"Error expanding toolkit settings for {toolkit_id=}"}

            toolkit_details_expanded = serialize(toolkit_details)

            return toolkit_details_expanded

    @web.rpc("applications_stop_task", "stop_task")
    def stop_task(
            self,
            task_id: str
    ):
        # Parallel fan-out (#4993 Track 2): a parked parent spawns N independent
        # children whose task_ids the stop button never sees. Stop them first,
        # keyed by this parent task_id, and flag their epoch cancelled so the
        # reconcile gate won't re-invoke the parent. No-op for ordinary
        # single-agent chats. Best-effort — never block the parent stop.
        try:
            self.parallel_dispatch_stop_children(task_id)
        except Exception as e:  # pylint: disable=W0703
            log.warning('Parallel child stop fan-out failed')
            log.debug(f'Stop fan-out details {task_id}: {e}')
        try:
            self.task_node.stop_task(task_id)
        except Exception as e:
            log.warning(f'Task was stopped')
            log.debug(f'Task stopped details {task_id}: {e}')

#    # Uncomment when really used
#    @web.rpc("applications_detect_pipelines")
#    def detect_pipelines(self, project_id: int, application_ids: List[int]):
#        result = set()
#        with db.get_session(project_id) as session:
#            applications = session.query(
#                Application
#            ).filter(
#                Application.id.in_(application_ids),
#            ).options(
#                joinedload(Application.versions)
#            ).all()
#
#            for app in applications:
#                for version in app.versions:
#                    if version.name == 'latest':
#                        if version.agent_type == AgentTypes.pipeline:
#                            result.add(app.id)
#                        break
#
#        return list(result)

    @web.rpc("applications_get_supported_index_documents", "get_supported_index_documents")
    def get_supported_index_documents(self):
        return deepcopy(self.index_types.get('document_types', {}))

    @web.rpc("elitea_core_get_index_types", "get_index_types")
    def get_index_types(self):
        try:
            return deepcopy(self.index_types)
        except AttributeError:
            log.error("index_types not initialized in elitea_core module")
            return {"image_types": {}, "document_types": {}}
        except Exception as e:
            log.error(f"Failed to get index_types: {e}")
            return None
