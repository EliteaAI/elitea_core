import flask
import json
import uuid
from datetime import datetime
from hashlib import sha256
from typing import Optional, Union

from pylon.core.tools import log
from tools import VaultClient, db, serialize, this
from tools import auth, rpc_tools, VaultClient, serialize, context

from .artifact_files_utils import apply_artifact_files_settings
from .code_mode_utils import strip_code_mode
from .context_window import (
    BALANCED, budget_for_model_config, get_auto_model_limits, is_platform_admin, manual_context_tokens,
    manual_context_tokens_allowed, strategy_for_predict,
)
from .llm_settings import normalize_runtime_max_tokens
from .mcp_oauth import refresh_token
from .next_input_suggestion_utils import next_input_suggestion_config
from .chat_recap_utils import build_chat_recap_payload
from .skill_mentions import merge_disclosable_skills, merge_mention_candidates, strip_skill_bodies
from .skill_scratch import skill_scratch_for_run
from .skill_utils import SkillInvocationLimitError, consume_message_skills, merge_invoked_skills, resolve_runtime_skills
from .stored_login_store import load_login
from .credential_slots import STORED_LOGIN_USER_MARK
from .stored_login_grant import GRANTABLE_MARK
from .governance import is_governed
from .stored_oauth_tokens import (
    MCP_LOGIN_KEY, canonical_resource, collect_payload_tools, inject_stored_oauth_tokens, make_rotation_saver,
    saved_login_supported, strip_mcp_login_secrets,
)
from .subagent_prefetch import attach_subagent_prefetch, expand_version_for_runtime
from ..models.elitea_tools import EliteATool
from ..models.enums.all import AgentTypes
from ..models.pd.chat import ApplicationChatRequest, LLMChatRequest
from ..models.pd.tool import ToolDetails
from ..utils.application_tools import expand_toolkit_settings
from ..utils.internal_tools import resolve_internal_mcp_tools, dedupe_internal_mcp_tools, run_identity_applies


class PredictPayloadError(Exception):
    """Custom exception for errors in generating predict payload."""
    pass


def user_input_preview(source, limit: int = 100) -> Optional[str]:
    """Short text preview of a user message for the Active Tasks admin view.

    Handles both API strings and the UI's list of content blocks
    ({'type':'text','text':...}); skips the synthetic <runtime_context> block
    so only the real user text shows. Returns None when no text is present.
    """
    if isinstance(source, str):
        text = source
    elif isinstance(source, list):
        text = " ".join(
            b["text"] for b in source
            if isinstance(b, dict) and b.get("type") == "text" and b.get("text")
            and not b["text"].lstrip().startswith("<runtime_context>")
        )
    else:
        return None
    text = text.strip()
    return text[:limit] if text else None


def resolve_application_name(parsed: ApplicationChatRequest) -> Optional[str]:
    """Resolve application display name for downstream observability payloads.

    Returns formatted string: "Agent Name (version)" if both present,
    otherwise returns whichever is available.
    """
    application_name = parsed.application_name
    version_name = parsed.version_name

    if application_name and version_name:
        return f'{application_name} ({version_name})'

    return application_name or version_name


def get_system_user_token(project_id: int, create_if_not_exists: bool = True) -> Optional[str]:
    # admin owns the pick, so it cannot drift from what rotation keeps alive
    return rpc_tools.RpcMixin().rpc.timeout(2).admin_get_project_system_token(
        project_id, create_if_not_exists=create_if_not_exists,
    )


def get_user_token(user_id: int) -> Optional[str]:
    if user_id is None:
        return
    # list_tokens hides the platform-owned system token, so a real PAT still wins.
    for i in auth.list_tokens(user_id):
        if i.get('scope_projects') is not None or i.get('scope_operations') is not None:
            continue   # a scoped API token (#7336) is its holder's, never put on a payload
        expires = i.get('expires')
        if not expires or expires > datetime.now():
            return auth.encode_token(i['id'])
    # No usable PAT: fall back to the system token, creating it if it is missing.
    try:
        return auth.ensure_system_token(user_id)
    except Exception:  # pylint: disable=W0703
        log.warning('Could not ensure system token for user %s', user_id, exc_info=True)
        return None


def get_system_token(project_id: int) -> Optional[str]:
    """
    Used for the cases you don't need toolkit, configuration expanding, etc.
    Only system access to simple predict LLM models.
    Example: summarization LLM call (no tools, no configurations)
    :param project_id
    :return: system user token
    """
    system_token: str = get_system_user_token(
        project_id=project_id,
        create_if_not_exists=True
    )
    return system_token


def get_expansion_user_id(project_id: int, user_id: int, is_system_user: bool) -> int:
    # System-token runs expand as the project system user, exactly as the runtime's own fetch did
    if not is_system_user:
        return user_id
    system_user = rpc_tools.RpcMixin().rpc.timeout(2).admin_get_project_system_user(project_id)
    if not system_user:
        raise PredictPayloadError(f"Project {project_id} has no system user")
    return system_user['id']


def expand_top_level_version(parsed: ApplicationChatRequest, expansion_user_id: int) -> Optional[dict]:
    """Expanded details for a request that names a version but carries none, so the runtime needn't fetch them."""
    if parsed.version_details or not (parsed.application_id and parsed.version_id):
        return None
    expanded = expand_version_for_runtime(
        parsed.project_id, parsed.application_id, parsed.version_id, expansion_user_id,
    )
    if 'error' in expanded:
        raise PredictPayloadError(expanded['error'])
    return expanded


def get_session_cookie_name() -> Optional[str]:
    try:
        return auth.get_session_cookie_name()
    except Exception:
        log.exception('Failed to resolve session cookie name')
        return None


def resolve_request_user_id() -> Optional[int]:
    """Real user behind a non-SIO predict, taken from the live request."""
    if not flask.has_request_context():
        return None
    g_auth = getattr(flask.g, 'auth', None)
    if getattr(g_auth, 'type', None) != 'user':
        return None
    return getattr(g_auth, 'id', None)


def resolve_auth_session(user_id: int, sid: str = None) -> Optional[str]:
    # SIO handshake first, then the live HTTP request (covers request-bound callers with no sid).
    _context = auth.sio_users.get('' if sid is None else sid)
    if _context and _context.type == 'user' and _context.user.get('id') == user_id:
        return _context.reference
    if not flask.has_request_context():
        return None
    g_auth = getattr(flask.g, 'auth', None)
    reference = getattr(g_auth, 'reference', None)
    if getattr(g_auth, 'type', None) != 'user' or not reference or reference == '-':
        return None
    return reference if getattr(g_auth, 'id', None) == user_id else None


def get_predict_token_and_session(  # pylint: disable=W0613
        project_id: int, user_id: int, sid: str = None, run_identity: bool = False, mandate_run: bool = False,
) -> tuple[Optional[str], Optional[str]]:
    """ Returns the real user's PAT if they have one, otherwise their auth session reference. ``run_identity``: the
    caller dispatches an admitted run, which under enforce carries the run token only (#7229): nothing is looked up.
    ``mandate_run``: that run is admitted under an autonomous mandate (scheduled or webhook): not even its owner's
    token is looked up or created """
    # (called without the keyword when it does not apply: the callers that stub it predate it)
    if run_identity and (run_identity_applies(sid, mandate=True) if mandate_run else run_identity_applies(sid)):
        return None, None
    token: str = get_user_token(user_id)
    if token:
        return token, None
    auth_session = resolve_auth_session(user_id, sid)
    if not auth_session:
        raise PredictPayloadError("User token not found. Please create user_token")
    return None, auth_session


def get_predict_base_url(project_id: int) -> str:
    from tools import this, constants as c  # pylint: disable=E0401,C0415

    base_url = this.descriptor.config.get("base_url", c.APP_HOST)
    if base_url in ('http://localhost', 'http://127.0.0.1'):
        base_url = 'http://pylon_main:8080'

    return base_url


def get_public_base_url() -> Optional[str]:
    """User-facing host for links the runtime hands back; get_predict_base_url may be in-cluster only (#6985)."""
    from tools import constants as c  # pylint: disable=E0401,C0415

    return c.APP_HOST.rstrip('/') if c.APP_HOST else None


def load_context_settings_from_conversation(project_id: int, conversation_id: str) -> Optional[dict]:
    """
    Load context_settings from conversation.meta.context_strategy.

    Args:
        project_id: Project ID for database session
        conversation_id: Conversation UUID

    Returns:
        context_strategy dict or None if not found
    """
    if not conversation_id:
        return None

    # Callers fall back to stream_id, which is only sometimes a conversation uuid: the evaluation
    # runner mints synthetic ids like 'eval_agent_<hex>'. Comparing those against a uuid column
    # aborts the transaction, so filter them out before touching the database.
    try:
        uuid.UUID(str(conversation_id))
    except (ValueError, AttributeError, TypeError):
        return None

    try:
        from ..models.conversation import Conversation
        with db.get_session(project_id) as session:
            conversation = session.query(Conversation).filter(
                Conversation.uuid == str(conversation_id)
            ).first()

            if conversation and conversation.meta:
                # Pre-release chats with only the old max_context_tokens default follow Balanced (#6898)
                return strategy_for_predict(conversation.meta.get('context_strategy'))
    except Exception as e:
        log.debug(f"Could not load context_settings from conversation {conversation_id}: {e}")

    return None


def load_context_meta(project_id: int, conversation_id) -> dict:
    """The stored context_strategy and context_budget of a conversation, in one read."""
    try:
        uuid.UUID(str(conversation_id))
    except (ValueError, AttributeError, TypeError):
        return {}
    try:
        from ..models.conversation import Conversation
        with db.get_session(project_id) as session:
            row = session.query(Conversation.meta).filter(Conversation.uuid == str(conversation_id)).first()
        meta = (row[0] if row else None) or {}
    except Exception as e:
        log.debug(f"Could not load context meta for conversation {conversation_id}: {e}")
        return {}
    return {'context_strategy': meta.get('context_strategy') or {}, 'context_budget': meta.get('context_budget')}


def allowed_manual_context_tokens(strategy: Optional[dict]) -> Optional[int]:
    """Admin-set summarization trigger, only while the platform toggle is on (no checks without a stored value)."""
    manual = manual_context_tokens(strategy)
    if not manual or not manual_context_tokens_allowed() or not is_platform_admin((strategy or {}).get('manual_set_by')):
        return None
    return manual


def apply_context_budget(
        context_settings, model_configuration: dict, llm_max_tokens=None, manual_max_context_tokens=None,
        window_source: Optional[str] = None,
) -> Optional[dict]:
    """Resolve the window mode against the request's model and set the SDK summarization trigger."""
    if context_settings is None:
        return None
    mode = getattr(context_settings, 'context_window_mode', None)
    legacy_trigger = getattr(context_settings, 'max_context_tokens', None)
    budget = budget_for_model_config(
        mode or BALANCED, model_configuration, normalize_runtime_max_tokens(llm_max_tokens), window_source)
    if mode is None and legacy_trigger:
        log.warning('context_settings.max_context_tokens without context_window_mode is deprecated')
        context_settings.max_context_tokens = min(int(legacy_trigger), budget['usable_input'])
    else:
        context_settings.context_window_mode = budget['window_mode']
        if manual_max_context_tokens:
            context_settings.max_context_tokens = min(int(manual_max_context_tokens), budget['usable_input'])
        else:
            context_settings.max_context_tokens = budget['compaction_threshold']
        context_settings.count_overhead_in_trigger = True
    context_settings.effective_window = budget['effective_window']
    context_settings.reserved_output = budget['reserved_output']
    context_settings.safety_margin = budget['safety_margin']
    return budget


def store_context_budget(project_id: int, conversation_id, budget: Optional[dict], stored: Optional[dict] = None) -> None:
    """Keep the latest resolved budget on the conversation for the context status API (skipped when unchanged)."""
    if not budget or not conversation_id or budget == stored:
        return
    try:
        uuid.UUID(str(conversation_id))
    except (ValueError, AttributeError, TypeError):
        return
    try:
        from sqlalchemy import literal
        from sqlalchemy.dialects.postgresql import JSONB
        from ..models.conversation import Conversation
        with db.get_session(project_id) as session:
            session.query(Conversation).filter(Conversation.uuid == str(conversation_id)).update(
                {Conversation.meta: Conversation.meta.op('||')(
                    literal({'context_budget': budget}, type_=JSONB))},
                synchronize_session=False,
            )
            session.commit()
    except Exception as e:
        log.warning(f"Could not store context budget for conversation {conversation_id}: {e}")


def _discovered_token_endpoints(server_url: str) -> set:
    from .mcp_saved_login import discovered_token_endpoints  # pylint: disable=C0415
    return discovered_token_endpoints(server_url)


def inject_stored_logins(payload: dict, project_id: int, expansion_user_id: int, allowed_uuids=None,
                         defer: bool = True) -> None:
    """Stored OAuth logins (Microsoft toolkits, MCP logins, OAuth-app credentials) for runs without a browser token.

    Under enforce a token goes only to a credential the credential-use decision allowed, so the injection is deferred
    to dispatch (`defer`): here the payload gets the mark and its login secrets are stripped.
    """
    try:
        if defer and allowed_uuids is None and is_governed(this.module):
            strip_mcp_login_secrets(collect_payload_tools(payload))
            payload[STORED_LOGIN_USER_MARK] = expansion_user_id
            return
        rpc = rpc_tools.RpcMixin().rpc.timeout(5)
        inject_stored_oauth_tokens(
            payload, this.module.get_redis_client(), refresh_token,
            lambda uuid_, type_: load_login(project_id, expansion_user_id, uuid_, type_, rpc),
            save_fn=make_rotation_saver(rpc),
            discover_fn=_discovered_token_endpoints,
            allowed_uuids=allowed_uuids,
            grant_scope=(project_id, expansion_user_id),
        )
    except Exception as e:  # pylint: disable=W0703
        log.warning("Stored OAuth token injection skipped: %s", type(e).__name__)


def inject_toolkit_run_logins(data: dict, project_id: int, user_id: int) -> None:
    """Stored logins for a run of one toolkit tool. Call it after `strip_platform_fields`, which removes the marks."""
    if not isinstance(data.get('toolkit_config'), dict):
        return
    login_payload = {'project_id': project_id, 'tools': [data['toolkit_config']],
                     'mcp_tokens': dict(data.get('mcp_tokens') or {})}
    inject_stored_logins(login_payload, project_id, user_id)
    for key in ('mcp_tokens', STORED_LOGIN_USER_MARK, GRANTABLE_MARK):
        if key in login_payload:
            data[key] = login_payload[key]


def mcp_tokens_with_saved_login(url: str, login_reference: dict, mcp_tokens: Optional[dict], project_id: int,
                                user_id: int, toolkit_type: Optional[str] = None) -> dict:
    """Browser tokens plus the saved login's token for this server; without a usable login, the browser tokens alone."""
    if toolkit_type and not saved_login_supported({'type': toolkit_type}):
        return mcp_tokens or {}
    try:
        settings = expand_toolkit_settings(
            'mcp', {'url': url, MCP_LOGIN_KEY: login_reference}, project_id=project_id, user_id=user_id)
    except Exception as e:  # pylint: disable=W0703
        log.warning("Saved MCP login not used to load tools: %s", type(e).__name__)
        return mcp_tokens or {}
    tokens = dict(mcp_tokens or {})
    if toolkit_type and tokens.get(toolkit_type):
        # The browser keeps a pre-configured server's token by type; by URL it gets the saved login as its fallback
        tokens[canonical_resource(url)] = tokens.pop(toolkit_type)
    payload = {'tools': [{'type': 'mcp', 'settings': settings}], 'mcp_tokens': tokens}
    inject_stored_logins(payload, project_id, user_id, defer=False)
    return payload['mcp_tokens']


def generate_predict_payload(
    parsed: Union[LLMChatRequest, ApplicationChatRequest],
    user_id: int, sid: str = None, is_system_user: bool = False,
    eligible_for_autoapproval: bool = False,
    return_chat_history: bool = False,
    skip_expansion: bool = False,
    chat_skills: Optional[list] = None,
    invoked_skills: Optional[list] = None,
    project_skills: Optional[list] = None,
    skill_argument: Optional[str] = None,
    auto_approve_sensitive_actions: bool | list[tuple[str, str]] = False,
    mandate_run: bool = False,
    prefetch_participants: bool = False,
    artifact_files: bool = True,
) -> dict:
    """
    :param artifact_files: the run may offer the model the built-in Artifact Files tool, if the platform allows it
    :param prefetch_participants: a plain chat: its participants are prefetched as an agent's sub-agents are, so
        admission decides each with the run and leaves out one that cannot run (#7228 follow-up), and the stored logins
        of the credentials nested in them get their access tokens
    :param mandate_run: the run is admitted under an autonomous mandate (its ticket was taken): under enforce no token
        of its owner is looked up or put on the payload; the run token is its identity
    :param parsed: payload
    :param user_id: User ID
    :param sid: Socket.IO session id
    :param is_system_user: no real user behind the run (cron); implies skip_expansion
    :param skip_expansion: skip internal MCP resolution of request tools, but keep the real user's identity
    :return:
    """
    vault_client = VaultClient(parsed.project_id)
    skip_expansion = skip_expansion or is_system_user

    expansion_user_id = user_id
    if isinstance(parsed, ApplicationChatRequest) and parsed.application_id:
        expansion_user_id = get_expansion_user_id(parsed.project_id, user_id, is_system_user)
        expanded = expand_top_level_version(parsed, expansion_user_id)
        if expanded is not None:
            # Same shape chat sends: tools travel inside version_details, not the raw ORM rows
            parsed.version_details = expanded
            parsed.tools = []

    session_cookie_name = None
    if is_system_user:
        # a trigger run admitted under an autonomous mandate (C9-SEC-47): under enforce the run token minted at its
        # admission is its only platform identity, so the project's system token is neither read nor created for it
        token = None if mandate_run and run_identity_applies(None, mandate=True) else get_system_token(parsed.project_id)
        auth_session = None
    else:
        token, auth_session = get_predict_token_and_session(parsed.project_id, user_id, sid, run_identity=True,
                                                            mandate_run=mandate_run)
        if auth_session:
            session_cookie_name = get_session_cookie_name()

    base_url = get_predict_base_url(parsed.project_id)

    # Get model configuration
    llm_project_id = getattr(parsed.llm_settings, 'model_project_id', None) or parsed.project_id
    if parsed.llm_settings is None:
        raise PredictPayloadError("llm_settings is required")
    selection = getattr(parsed.llm_settings, 'selection', None)
    is_auto = getattr(selection, 'mode', None) == 'auto'
    if is_auto:
        from ..models.pd.llm import validate_model_selection_surface
        validate_model_selection_surface(parsed.llm_settings,
            agent_type=(getattr(parsed, 'version_details', None) or {}).get('agent_type'))
        availability = rpc_tools.RpcMixin().rpc.call.configurations_get_auto_routing_settings(parsed.project_id)
        if not availability['enabled']:
            raise PredictPayloadError('Auto model selection is disabled for this project')
        llm_model_configuration = {}
    else:
        if not parsed.llm_settings.model_name:
            raise PredictPayloadError("llm_settings with model_name is required")
        llm_model_configuration = rpc_tools.RpcMixin().rpc.call.configurations_get_configuration_model(
            llm_project_id, parsed.llm_settings.model_name
        )

    # Build model parameters, excluding incompatible ones based on model capabilities
    supports_reasoning = llm_model_configuration.get('supports_reasoning', False)
    model_parameters = {}

    for param in ["max_tokens", "temperature", "reasoning_effort", "model_project_id"]:
        param_value = getattr(parsed.llm_settings, param, None)
        if param == "max_tokens":
            param_value = normalize_runtime_max_tokens(param_value)
        if param_value is None:
            continue
        # Skip temperature for reasoning models, skip reasoning_effort for non-reasoning models
        if (param == "temperature" and supports_reasoning) or (param == "reasoning_effort" and not supports_reasoning):
            continue

        model_parameters[param] = param_value

    if parsed.context_settings is not None:
        context_conversation_id = getattr(parsed, 'conversation_id', None) or parsed.stream_id
        context_meta = load_context_meta(parsed.project_id, context_conversation_id)
        # Auto: the smallest limits among the models it can pick; model parameters stay the Gateway's
        context_model_limits = get_auto_model_limits(parsed.project_id, user_id) if is_auto else llm_model_configuration
        context_budget = apply_context_budget(
            parsed.context_settings, context_model_limits, getattr(parsed.llm_settings, 'max_tokens', None),
            allowed_manual_context_tokens(context_meta.get('context_strategy')),
            window_source='auto' if is_auto else None)
        store_context_budget(
            parsed.project_id, context_conversation_id, context_budget, context_meta.get('context_budget'))

    model_max_output_tokens = llm_model_configuration.get('max_output_tokens')
    if model_max_output_tokens is not None:
        model_parameters['max_output_tokens'] = model_max_output_tokens

    if supports_reasoning:
        for capability in ("thinking_type", "supported_efforts", "default_effort"):
            capability_value = llm_model_configuration.get(capability)
            if capability_value is not None:
                model_parameters[capability] = capability_value

    if is_auto:
        model_parameters['selection'] = selection.model_dump()
        model_parameters['routing_surface'] = getattr(parsed, 'routing_surface', None) or (
            'agent' if isinstance(parsed, ApplicationChatRequest) else 'chat')
    chat_history = [i.dict() for i in parsed.chat_history]
    user_input = parsed.user_input or 'continue'

    supports_vision = llm_model_configuration.get('supports_vision', True)
    openai_compatible = llm_model_configuration.get('openai_compatible', False)

    # try:
    #     from tools import worker_client  # pylint: disable=E0401,C0415
    #     chat_history = worker_client.limit_tokens(
    #         data=chat_history,
    #         token_limit=None, # todo: problem with token_limit, need to cut chat history on litellm side
    #         max_tokens=parsed.llm_settings.max_tokens,
    #     )
    #
    # except:
    #     from pylon.core.tools import log
    #     log.exception('limit_tokens')

    all_secrets = vault_client.get_all_secrets()
    nis_config = next_input_suggestion_config(parsed.project_id)

    #
    payload = {
        "routing_principal": {"project_id": parsed.project_id, "user_id": user_id},
        "llm": {
            "kwargs": {
                "base_url": base_url,
                "public_url": get_public_base_url(),
                "model": parsed.llm_settings.model_name,
                "api_key": token,
                "auth_session": auth_session,
                "session_cookie_name": session_cookie_name,
                "project_id": parsed.project_id,
                "openai_compatible": openai_compatible,
                **model_parameters,
                #
                "stream": True,  # hardcoded
                "api_extra_headers": {
                    'X-Project-Id': str(parsed.project_id),
                    # Runtime execution is already audited by the tracing plugin
                    # (LangChain/Langfuse generation spans) - tells the LLM proxy
                    # not to emit a second audit event for the same call
                    'X-Elitea-Audited': '1',
                }
            }
        },
        "chat_history": chat_history,
        "user_input": user_input,
        "thread_id": parsed.thread_id,
        "checkpoint_id": parsed.checkpoint_id,
        'debug': False,
        'tools': parsed.tools,
        'application': {
            'instructions': parsed.instructions,
        },
        'internal_tools': strip_code_mode(parsed.internal_tools or [], parsed.project_id),
        'project_context': getattr(parsed, 'project_context', None),
        'builder': getattr(parsed, 'builder', None),
        'steps_limit': parsed.steps_limit if isinstance(parsed, LLMChatRequest) else None,
        'mcp_tokens': parsed.mcp_tokens or {},
        'ignored_mcp_servers': parsed.ignored_mcp_servers or [],
        'user_declined_mcp_servers': getattr(parsed, 'user_declined_mcp_servers', None) or [],
        'should_continue': parsed.should_continue,
        'truncated_content': getattr(parsed, 'truncated_content', '') or '',
        'hitl_resume': bool(getattr(parsed, 'hitl_resume', False)),
        'hitl_action': getattr(parsed, 'hitl_action', None),
        'hitl_value': getattr(parsed, 'hitl_value', None),
        'hitl_decisions': getattr(parsed, 'hitl_decisions', None),
        'mcp_auth_resume': bool(getattr(parsed, 'mcp_auth_resume', False)),
        'mcp_auth_action': getattr(parsed, 'mcp_auth_action', None),
        'mcp_auth_decisions': getattr(parsed, 'mcp_auth_decisions', None),
        'authorization_request_id': getattr(parsed, 'authorization_request_id', None),
        'execution_generation': getattr(parsed, 'execution_generation', None),
        'is_regenerate': getattr(parsed, 'is_regenerate', False),
        'meta': parsed.meta,
        'conversation_id': getattr(parsed, 'conversation_id', None) or parsed.stream_id,  # For planning toolkit scoping (fallback to stream_id)
        'skill_scratch': skill_scratch_for_run(
            parsed.project_id, getattr(parsed, 'conversation_id', None) or parsed.stream_id, user_id,
        ),
        'persona': getattr(parsed, 'persona', 'generic'),  # Default persona for chat
        'context_settings': parsed.context_settings.dict() if parsed.context_settings else {},
        'supports_vision': supports_vision,
        'return_chat_history': return_chat_history,
        'invoked_skills': invoked_skills or [],
        # Non-interactive predicts (scheduled/webhook/blocking REST) pass sid=None,
        # so bool(sid) alone gates this off for them without a separate flag.
        'next_input_suggestion': {
            **nis_config,
            'enabled': bool(sid) and nis_config['enabled'],
            'sid': sid,
        },
        'chat_recap': build_chat_recap_payload(
            parsed.project_id, getattr(parsed, 'conversation_id', None) or parsed.stream_id, sid,
        ),
    }

    # Elitea Builder (#7383): a run with no socket (scheduled, webhook, blocking REST) has no one to answer its cards
    if payload['builder'] and not sid:
        payload['builder'] = {**payload['builder'], 'interactive': False}

    if chat_skills and not isinstance(parsed, ApplicationChatRequest):
        payload['attached_skills'] = merge_disclosable_skills([], chat_skills)
    if project_skills and not isinstance(parsed, ApplicationChatRequest):
        payload['project_skills'] = strip_skill_bodies(project_skills)

    # Only the raw LLM chat shape stops here; every agent-backed shape reaches
    # the branch below, which recomputes this.
    payload['applied_skills'] = [
        {
            'skill_id': s.get('skill_id'),
            'name': s.get('name'),
            'icon_meta': s.get('icon_meta'),
        }
        for s in payload['invoked_skills']
        if isinstance(s, dict) and s.get('name')
    ]

    # Scheduled run allowed to skip approval (EL-7011): the caller decided, no secret check here.
    if auto_approve_sensitive_actions:
        payload['auto_approve_sensitive_actions'] = auto_approve_sensitive_actions

    # Auto-approve sensitive actions for API requests when project secret is set.
    # Only honor the explicit server-side argument, never a client-provided model field.
    if eligible_for_autoapproval:
        try:
            secret_value = str(all_secrets.get('sensitive_tools_autoapproval_api', '')).strip().lower()
            if secret_value in ('true', '1', 'yes'):
                payload['auto_approve_sensitive_actions'] = True
                log.debug('[SENSITIVE] Auto-approve sensitive actions enabled for API request (project secret sensitive_tools_autoapproval_api)')
        except Exception as e:
            log.warning(f'[SENSITIVE] Failed to check sensitive_tools_autoapproval_api secret: {e}')

    if isinstance(parsed, ApplicationChatRequest):
        configurations = []
        # if user_id:
        #     configurations = this.context.rpc_manager.timeout(2).configurations_get_filtered_personal(
        #         user_id=user_id,
        #         include_shared=True
        #     )
        # TODO: configurations not needed anymore, remove soon
        payload['llm']['kwargs']['configurations'] = configurations
        #
        payload_variables = None
        if parsed.variables:
            payload_variables = {v.name: v.dict() for v in parsed.variables}
        #
        version_details = dict(parsed.version_details) if parsed.version_details else {}
        payload['application'] = {
            "id": parsed.application_id,
            "name": resolve_application_name(parsed),
            "version_id": parsed.version_id,
            "variables": payload_variables,
            "version_details": version_details,
        }

        attached_skills = version_details.get('skills') or []
        chat_skills = chat_skills or []
        project_skills = project_skills or []
        is_pipeline = version_details.get('agent_type') == AgentTypes.pipeline.value

        own_disclosable_skills = resolve_runtime_skills(version_details)
        disclosable_skills = merge_disclosable_skills(own_disclosable_skills, chat_skills)

        mention_candidates = merge_mention_candidates(attached_skills, chat_skills, project_skills)
        try:
            payload['user_input'], message_skills = consume_message_skills(payload.get('user_input'), mention_candidates)
            # A resume also carries the skills of the message being resumed.
            payload['invoked_skills'] = merge_invoked_skills(message_skills, invoked_skills)
        except SkillInvocationLimitError as e:
            raise PredictPayloadError(str(e)) from e

        # Message-invoked only: an instruction-referenced skill counts as applied
        # only when the model actually loads it (folded in by the indexer).
        payload['applied_skills'] = [
            {
                'skill_id': s.get('skill_id'),
                'name': s.get('name'),
                'icon_meta': s.get('icon_meta'),
            }
            for s in payload['invoked_skills']
            if s.get('name')
        ]

        # Pipelines are excluded so deterministic nodes gain no autonomous tool.
        if (attached_skills or chat_skills) and not is_pipeline:
            if disclosable_skills:
                payload['attached_skills'] = disclosable_skills
            dropped = len(attached_skills) - len(own_disclosable_skills)
            if dropped:
                log.debug(
                    '[Skills] Progressive disclosure dropped %d of %d attached skills '
                    '(blank-instructions/missing-name)',
                    dropped, len(attached_skills),
                )
        if project_skills and not is_pipeline:
            payload['project_skills'] = strip_skill_bodies(project_skills)

        # Merge version_details tools (including nested agents) with request-level tools
        if parsed.version_details and parsed.version_details.get('tools'):
            version_tools = parsed.version_details.get('tools', [])
            request_tools = payload.get('tools') or []
            payload['tools'] = version_tools + request_tools
        if parsed.version_details:
            llm_settings = dict(payload['application']['version_details']['llm_settings'])
            payload['application']['version_details']['llm_settings'] = llm_settings
            llm_settings['model_name'] = parsed.llm_settings.model_name
            llm_settings['model_project_id'] =  parsed.llm_settings.model_project_id
            llm_settings['max_tokens'] = normalize_runtime_max_tokens(parsed.llm_settings.max_tokens)
            llm_settings['max_output_tokens'] = model_max_output_tokens
            llm_settings['openai_compatible'] = openai_compatible
            llm_settings['temperature'] =  parsed.llm_settings.temperature
            llm_settings['reasoning_effort'] =  parsed.llm_settings.reasoning_effort

            # Normalize against the model's actual capability using the shared helper
            # (issue #5821) instead of a reasoning-only ad-hoc check -- this also clears a
            # stale reasoning_effort for a non-reasoning model, which the previous inline
            # check never handled.
            from ..models.pd.llm import _normalize_llm_settings_family  # pylint: disable=C0415
            if is_auto:
                llm_settings['selection'] = selection.model_dump()
            else:
                llm_settings.pop('selection', None)
                llm_settings.update(_normalize_llm_settings_family(llm_settings, supports_reasoning))

    # Serialize first so request-level tools (Pydantic ToolChatModel) become plain dicts before
    # dedupe/resolve run — otherwise those tools are skipped and never get {project_id}/PAT filled.
    payload = serialize(payload)

    inspected = getattr(parsed, 'input_guardrail_inspected', None)
    if inspected:
        # Accepted history (#6886): without it checkpoint B re-inspects those turns
        payload['input_guardrail_inspected'] = list(inspected)
    if skill_argument:
        payload['skill_argument'] = skill_argument

    if not skip_expansion:
        try:
            application = payload.get('application')
            version_details_tools = application.get('version_details', {}).get('tools') if isinstance(application, dict) else None
            for tool_list in (payload.get('tools'), version_details_tools):
                if tool_list is None:
                    continue
                dedupe_internal_mcp_tools(tool_list)
                resolve_internal_mcp_tools(tool_list, user_id, parsed.project_id)
        except Exception as e:
            log.warning(f"Failed to resolve internal MCP toolkits in predict payload: {e}")

    # #7580: a version saved with code_mode has no effect once the gate is closed; the runtime reads both metas
    if isinstance(payload.get('meta'), dict) and payload['meta'].get('internal_tools'):
        payload['meta'] = {**payload['meta'], 'internal_tools': strip_code_mode(
            payload['meta']['internal_tools'], parsed.project_id,
        )}
    application = payload.get('application')
    version_details = application.get('version_details') if isinstance(application, dict) else None
    if (isinstance(version_details, dict) and isinstance(version_details.get('meta'), dict)
            and version_details['meta'].get('internal_tools')):
        version_details['meta'] = {**version_details['meta'], 'internal_tools': strip_code_mode(
            version_details['meta'].get('internal_tools'), parsed.project_id,
        )}

    # elitea_issues#7590: the platform's Artifact Files settings (admin configuration) travel with the run
    apply_artifact_files_settings(payload, artifact_files)

    if isinstance(parsed, ApplicationChatRequest):
        attach_subagent_prefetch(payload, parsed.project_id, expansion_user_id)
    elif prefetch_participants:
        attach_subagent_prefetch(payload, parsed.project_id, user_id)

    inject_stored_logins(payload, parsed.project_id, expansion_user_id)

    return payload


def get_toolkit_config(project_id: int, user_id: int, toolkit_id: int):
    # load toolkit config
    with db.with_project_schema_session(project_id) as session:
        toolkit_config = session.query(EliteATool).filter(
            EliteATool.id == toolkit_id
        ).first()
        if not toolkit_config:
            return {'error': f'No such toolkit with id {toolkit_id}'}
        toolkit_config = ToolDetails.from_orm(toolkit_config)
        toolkit_config.fix_name(project_id)
        toolkit_config.set_online(project_id)
        toolkit_config.set_agent_meta_and_fields(project_id)
        toolkit_config = toolkit_config.model_dump(mode='json')
    # expand toolkit settings
    toolkit_settings_expanded = expand_toolkit_settings(
        toolkit_config["type"], toolkit_config.get('settings', {}), project_id=project_id, user_id=user_id
    )
    toolkit_config['settings'] = toolkit_settings_expanded
    #
    return toolkit_config


def get_project_context(project_id: int) -> dict:
    try:
        config = rpc_tools.RpcMixin().rpc.timeout(5).configurations_get_first_filtered_project(
            project_id=project_id,
            filter_fields={'type': 'project_context'},
        )
        if config:
            data = config.get('data') or {}
            content = str(data.get('content') or '')
            activation_description = ' '.join(
                str(data.get('activation_description') or '').split()
            ) or None
            return {
                'content': content,
                'enabled': data.get('enabled', True),
                'activation_description': activation_description,
                'revision': sha256(content.encode('utf-8')).hexdigest(),
            }
    except Exception:
        log.exception('Failed to fetch project context')
    return {
        'content': '',
        'enabled': False,
        'activation_description': None,
        'revision': None,
    }


def default_tool_llm_settings(model_name, model_project_id, plain_model_temperature: Optional[float] = None) -> dict:
    """The worker reads only top-level llm_model/llm_settings; without them the SDK picks a model itself."""
    if not model_name:
        return {}
    settings = {"model_name": model_name, "model_project_id": model_project_id, "max_tokens": 1024}
    try:
        configuration = rpc_tools.RpcMixin().rpc.call.configurations_get_configuration_model(
            model_project_id, model_name
        ) or {}
        settings["openai_compatible"] = bool(configuration.get("openai_compatible", False))
        if plain_model_temperature is not None and not configuration.get("supports_reasoning"):
            settings["temperature"] = plain_model_temperature
    except Exception as e:  # pylint: disable=W0703
        log.warning(f"Failed to resolve openai_compatible for default model {model_name!r}: {e}")
    return settings


EXPLICIT_MODEL_TEST_LLM_SETTINGS = {"max_tokens": 1024, "temperature": 0.1}


def resolve_test_tool_llm(project_id: int, llm_model: Optional[str], llm_settings: Optional[dict]) -> tuple:
    requested = llm_settings or {}
    if llm_model or requested.get("model_name") or requested.get("selection"):
        return llm_model, dict(EXPLICIT_MODEL_TEST_LLM_SETTINGS) if llm_settings is None else llm_settings
    caller_chose_sampling = requested.get("temperature") is not None or requested.get("reasoning_effort") is not None
    default_model = this.for_module('configurations').module.get_default_model(project_id)
    resolved = default_tool_llm_settings(
        default_model.get("model_name"), default_model.get("model_project_id"),
        plain_model_temperature=None if caller_chose_sampling else EXPLICIT_MODEL_TEST_LLM_SETTINGS["temperature"],
    )
    return resolved.get("model_name"), {**resolved, **requested}


def generate_test_tool_payload(project_id: int, user_id: int, toolkit_id: int, tool_name: str, tool_params: dict, sid: str = None) -> dict:
    token, auth_session = get_predict_token_and_session(project_id, user_id, sid, run_identity=True)
    base_url = get_predict_base_url(project_id)
    llm_settings = this.for_module('configurations').module.get_default_model(project_id)
    tool_llm_settings = default_tool_llm_settings(llm_settings.get("model_name"), llm_settings.get("model_project_id"))
    #
    # use default model settings
    llm_settings["max_tokens"] = 1024
    llm_settings["temperature"] = 0.7
    #
    payload = {
        "llm_model": tool_llm_settings.get("model_name"),
        "llm_settings": tool_llm_settings,
        "llm": {
            "kwargs": {
                "model": llm_settings.get("model_name"),#llm_settings.model_name,
                **llm_settings,
                #
                "stream": True,  # hardcoded
            }
        },
        "deployment_url": base_url,
        "public_url": get_public_base_url(),
        "project_auth_token": token,
        "auth_session": auth_session,
        "session_cookie_name": get_session_cookie_name() if auth_session else None,
        "project_id": project_id,
        "toolkit_config": get_toolkit_config(project_id, user_id, toolkit_id),
        "tool_name": tool_name,
        "tool_params": tool_params,
    }
    #
    return serialize(payload)
