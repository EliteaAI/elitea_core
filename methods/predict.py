import time

from opentelemetry import trace as otel_trace

from pylon.core.tools import log, web

from sqlalchemy.orm import joinedload

from tools import VaultClient, db, serialize

from ..models.pd.chat import ApplicationChatRequest, ContextStrategyModel
from ..utils.predict_utils import generate_predict_payload, load_context_settings_from_conversation, user_input_preview
from ..models.all import ApplicationVersion
from ..models.pd.admission import admission_request_from
from ..utils.budget_door import schema_may_use_llm
from ..utils.credential_slots import has_free_form_secret, mark_free_form_secret
from ..utils.governance import is_governed
from ..utils.mandate_admission import mandate_admission_request
from ..utils.trigger_principal import resolve_trigger_principal
from ..utils.utils import verify_signature
from ..utils.exceptions import VerifySignatureError, PoolSaturationError
from ..utils.api_run_history import open_api_run_conversation, should_record_api_run
from ..utils.run_id import task_run_id
from ..utils.pipeline_execution import TriggerType
from ..utils.input_guardrail import inspect_and_unsecret
from ..utils.vectorstore import get_pgvector_connection_string

class Method:

    @web.method()
    def do_predict(
        self,
        project_id: int,
        user_id: int,
        version_id: int,
        payload_in: dict,
        raw: bytes,
        webhook_signature=None,
        webhook_type="github",
        predict_wait=True,
        predict_timeout=float(60*60),  # 1 hour
        return_chat_history: bool = False,
        trigger_source: str = TriggerType.API,
    ):
        with db.get_session(project_id) as session:
            application_version = session.query(ApplicationVersion).options(
                joinedload(ApplicationVersion.application)
            ).get(version_id)

            if not application_version:
                return {
                    'error': f"Application version {version_id=} not found"
                }

            if webhook_signature is not None:
                secret = VaultClient(
                    project_id
                ).unsecret(application_version.application.webhook_secret)
                #
                if webhook_type == "github":
                    verify_signature(raw, secret, webhook_signature)
                elif webhook_type == "gitlab":
                    if webhook_signature != secret:
                        raise VerifySignatureError({"error": "x-gitlab-token token mismatch!"})
                elif webhook_type == "custom":
                    if ":" not in secret:
                        raise VerifySignatureError({"error": "format mismatch!"})
                    secret_header, secret_value = secret.split(":", 1)
                    if webhook_signature.get(secret_header) != secret_value:
                        raise VerifySignatureError({"error": "token mismatch!"})
                else:
                    raise VerifySignatureError({"error": "type mismatch!"})

            # Set entity context on the current OTEL span so that
            # the Flask tracing middleware records the application in audit events.
            try:
                span = otel_trace.get_current_span()
                if span and span.is_recording():
                    span.set_attribute('entity.type', 'application')
                    span.set_attribute('entity.id', str(application_version.application_id))
                    app_name = getattr(application_version.application, 'name', None)
                    if app_name:
                        span.set_attribute('entity.name', str(app_name))
            except Exception:
                pass

            # A governed webhook run belongs to the autonomous mandate of this agent version, whose owner it acts for.
            # The signature above is the proof the call is a real webhook; no mandate leaves it a system run, which
            # admission refuses (#6947). Governance off: no read, nothing changes.
            mandate_principal = None
            if webhook_signature is not None and is_governed(self):
                mandate_principal = resolve_trigger_principal(
                    session, trigger_kind="agent_webhook", project_id=project_id, version_id=version_id)
                if mandate_principal.kind == "mandate" and mandate_principal.owner_user_id is not None:
                    user_id = mandate_principal.owner_user_id
                else:
                    mandate_principal = None

            payload_in['project_id'] = project_id
            payload_in['version_id'] = version_id
            payload_in['application_id'] = application_version.application_id

            parsed = ApplicationChatRequest.parse_obj(payload_in)

            if not application_version.llm_settings:
                return {
                    'error':
                        f"Application version with id '{version_id}' "
                        f"was not found its settings, please provide it in request"
                }

            llm_free = not schema_may_use_llm(application_version.agent_type, application_version.instructions)
            application_version.project_id = project_id  # compatibility with pd model
            application_version_pd = ApplicationChatRequest.from_orm(
                application_version
            )

        parsed = application_version_pd.merge_update(parsed)

        # Set application_name AFTER merge to prevent client override (security)
        if version_id and application_version:
            parsed.application_name = application_version.application.name if application_version.application else None

        # Load context_settings from conversation.meta if not provided
        if not parsed.context_settings:
            conversation_id = parsed.conversation_id or parsed.stream_id
            context_strategy = load_context_settings_from_conversation(parsed.project_id, conversation_id)
            if context_strategy:
                parsed.context_settings = ContextStrategyModel(**context_strategy)

        # A REST or MCP run gets its own Run History row; it is bound before the payload so the worker
        # persists the answer into it (chat_predict), the same way a scheduled run does
        run_row = None
        if should_record_api_run(trigger_source, webhook_signature, payload_in,
                                 enabled=self.descriptor.config.get('record_api_runs', False)):
            run_row = open_api_run_conversation(
                project_id=project_id, version=application_version, user_id=user_id,
                user_input=payload_in.get('user_input'), trigger_source=trigger_source,
                entity_name=parsed.application_name,
            )
        if run_row is not None:
            parsed.stream_id = parsed.conversation_id = run_row.conversation_uuid
            parsed.message_id = run_row.response_message_id

        # Anything that refuses the run after the row is open (guardrail, admission, a saturated pool) drops it
        try:
            payload: dict = generate_predict_payload(parsed, user_id=user_id, eligible_for_autoapproval=True, return_chat_history=return_chat_history)
            # Same as predict_sio: inspect, resolve {{secret.*}} and hand the worker its pgvector connstr pre-fork
            free_form_secret = has_free_form_secret(self, payload)   # governed: noticed before it is resolved (#6946)
            payload = inspect_and_unsecret(payload, VaultClient(parsed.project_id), parsed.project_id, user_id)
            payload['trigger_source'] = trigger_source  # usage analytics groups runs by it (BUG-12)
            mark_free_form_secret(payload, free_form_secret)
            try:
                payload['pgvector_connstr'] = get_pgvector_connection_string(parsed.project_id)
            except Exception as e:  # pylint: disable=W0703
                log.warning(
                    "Failed to prefetch pgvector_connstr for project_id=%s: %s",
                    parsed.project_id, e
                )

            user_context = {
                'user_id': user_id,
                'project_id': parsed.project_id,
            }

            # Governed runs are admitted from the authenticated HTTP caller and the version row loaded above, never
            # from the user_id argument or the payload; a webhook has no person behind it. None when governance is off
            if mandate_principal is not None:
                admission = mandate_admission_request(
                    project_id=parsed.project_id, binding_project_id=project_id, version_row=application_version,
                    principal=mandate_principal, entry_point="webhook", trigger_ref=f"webhook:version:{version_id}",
                )
            else:
                admission = admission_request_from(
                    self, sid=None, project_id=parsed.project_id, binding_project_id=project_id,
                    version_row=application_version, run_kind="system" if webhook_signature is not None else "interactive",
                    entry_point="predict_api",
                )
            row_meta = {} if run_row is None else run_row.task_meta()
            task_id = self.task_node.start_task(
                "indexer_agent",
                args=[None, None] if run_row is None else [run_row.conversation_uuid, run_row.response_message_id],
                kwargs=payload,
                pool="agents",
                admission=admission,
                meta={
                    "task_name": "indexer_agent",
                    "project_id": parsed.project_id,
                    'user_context': serialize(user_context),
                    'user_input_preview': user_input_preview(payload.get("user_input")),
                    # Pure REST predict (webhook / async / blocking API) — never has a
                    # Socket.IO consumer, so suppress streaming/UI-only events.
                    'non_interactive': True,
                    'llm_free': llm_free,
                    **row_meta,
                }
            )
        except Exception:
            if run_row is not None:
                run_row.discard()
            raise

        # Handle pool saturation: start_task returns None when no workers available
        if task_id is None:
            log.warning(
                "Pool 'agents' saturated - no workers available for project_id=%s",
                parsed.project_id
            )
            if run_row is not None:
                run_row.discard()
            raise PoolSaturationError(pool="agents", retry_after=5)

        if run_row is not None:
            # Stop in the history view and the stuck-row reconcile both read the row's task id
            self.context.event_manager.fire_event('applications_predict_task_id', {
                "task_id": task_id,
                "project_id": project_id,
                "message_group_id": run_row.response_message_id,
            })

        if webhook_signature is not None or not predict_wait:
            result = {
                "message": "Task started",
                "task_id": task_id,
                "run_id": task_run_id(self.task_node, task_id),
            }
        else:
            started = time.monotonic()
            result = self.task_node.join_task(task_id, timeout=predict_timeout)
            if result is ...:
                self.task_node.stop_task(task_id)
                if run_row is not None:
                    run_row.time_out()
                return {"error": "Timeout"}
            if isinstance(result, dict) and result.get('parallel_parked'):
                # Fan-out parked the parent (#7960): wait for the reconcile within the same timeout
                from ..utils.parked_result import FINAL, PENDING, follow_parked, platform_park_io  # pylint: disable=C0415
                io = platform_park_io(self)
                deadline = io.clock() + predict_timeout - (time.monotonic() - started)
                outcome = follow_parked(result, task_id=task_id, deadline=deadline, io=io)
                if outcome.state == FINAL:
                    return outcome.result
                if outcome.state == PENDING:
                    # Same contract as the first join: a blocking call's timeout ends the run and its row
                    self.stop_task(task_id)
                    if outcome.task_id != task_id:
                        self.stop_task(outcome.task_id)
                    if run_row is not None:
                        run_row.time_out()
                    return {"error": "Timeout"}
                return outcome.error_body()

        return result
