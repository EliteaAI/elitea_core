"""Mid-run access token of a stored login (#7916): the run proves its grant, Main refreshes; secrets stay in Main."""

from typing import Callable, Optional

from pylon.core.tools import log

from .stored_login_grant import check_grant, token_fp, within_rate

REQUEST_KEYS = ("run_id", "grant", "configuration_uuid", "rejected_token_fp", "caller")


class _RateLimited(Exception):
    passthrough = True   # get_access_token re-raises it instead of reporting a provider failure


def _refused(code: str) -> dict:
    return {"ok": False, "reason_code": code}


def access_token(redis, run_id, grant, configuration_uuid, rejected_token_fp, caller, *,
                 load_fn: Callable, refresh_fn: Callable, save_fn: Optional[Callable] = None,
                 validate_fn: Optional[Callable] = None) -> dict:
    """`{"ok": True, "access_token"}` or `{"ok": False, "reason_code"}`; never raises, never logs a token."""
    from .stored_oauth_tokens import LOGIN_RESOLVERS, StoredLoginExpired, get_access_token  # pylint: disable=C0415
    held, code = check_grant(redis, run_id, grant, configuration_uuid)
    if held is None:
        log.warning("Stored-login refresh refused for credential %s: %s", configuration_uuid, code)
        return _refused(code)
    if held.get("context_ref"):
        # A governed run: its admission must still stand, exactly as for a credential release
        if validate_fn is None:
            return _refused("STALE_CONTEXT")
        verdict = validate_fn(held["project_id"], held["context_ref"], caller)
        if not isinstance(verdict, dict) or verdict.get("ok") is not True:
            return _refused((verdict or {}).get("reason_code") or "STALE_CONTEXT")
    if rejected_token_fp is not None and not isinstance(rejected_token_fp, str):
        return _refused("NO_GRANT")
    config = None
    try:
        config = _login_of(held, configuration_uuid, load_fn)
        if config is None:
            return _refused("LOGIN_EXPIRED")
        login = LOGIN_RESOLVERS[config["settings_key"]](config)
        if not login or login.get("mcp"):   # MCP logins refresh through their own fallback token path
            return _refused("NOT_ADMITTED")
        rejected_fp = rejected_token_fp or token_fp(None)

        def limited_refresh(**kwargs):   # a cache hit never counts; only a call to the provider does
            if not within_rate(redis, run_id, configuration_uuid):
                raise _RateLimited()
            return refresh_fn(**kwargs)

        token = get_access_token(redis, config, login, limited_refresh, save_fn=save_fn, rejected_fp=rejected_fp)
    except _RateLimited:
        return _refused("RATE_LIMITED")
    except StoredLoginExpired:
        return _refused("LOGIN_EXPIRED")
    except Exception as e:  # pylint: disable=W0703
        log.warning("Stored-login refresh failed for credential %s: %s", configuration_uuid, type(e).__name__)
        return _refused("REFRESH_FAILED")
    finally:
        for field in ("refresh_token", "client_secret"):
            (config or {}).pop(field, None)
    if not token:
        return _refused("REFRESH_FAILED")
    log.info("Stored-login token served mid-run for credential %s (fp %s)", configuration_uuid, token_fp(token))
    return {"ok": True, "access_token": token}


def _login_of(held: dict, configuration_uuid: str, load_fn: Callable) -> Optional[dict]:
    # The type is the one Main recorded at dispatch, never the worker's
    credential_type = held["uuids"][configuration_uuid]
    config = load_fn(held.get("project_id"), held.get("user_id"), configuration_uuid, credential_type)
    if config and config.get("refresh_token") and config.get("configuration_uuid") == configuration_uuid:
        return {**config, "settings_key": f"{credential_type}_configuration"}
    return None


def register_handler(worker_client, handler) -> None:
    """Worker bus `stored_login_access_token`, in every governance mode: the run's grant is the proof."""
    try:
        worker_client.rpc_node.register(handler, name="stored_login_access_token")
    except Exception:  # pylint: disable=W0703
        log.exception("Failed to register stored_login_access_token")


def serve(module, kwargs: dict) -> dict:
    """The worker-bus handler body, wired to the real store, refresh and admission check."""
    try:
        from tools import rpc_tools  # pylint: disable=C0415,E0401
        from .admission import validate_context  # pylint: disable=C0415
        from .mcp_oauth import refresh_token  # pylint: disable=C0415
        from .stored_login_store import load_login, rotation_saver  # pylint: disable=C0415
        rpc = rpc_tools.RpcMixin().rpc.timeout(5)
        return access_token(
            module.get_redis_client(), **{key: kwargs.get(key) for key in REQUEST_KEYS},
            load_fn=lambda project_id, user_id, uuid_, type_: load_login(project_id, user_id, uuid_, type_, rpc),
            refresh_fn=refresh_token, save_fn=rotation_saver(rpc),
            validate_fn=lambda project_id, context_ref, caller: validate_context(
                module, project_id, context_ref, caller, touch=False))
    except Exception as e:  # pylint: disable=W0703
        log.warning("Stored-login refresh unavailable: %s", type(e).__name__)
        return _refused("DEPENDENCY_UNAVAILABLE")


def issue_dispatch_grant(module, call_kwargs: dict) -> None:
    """Mid-run refresh grant for the stored logins this dispatch got tokens for; never fails a dispatch."""
    from .stored_login_grant import GRANT_KWARG, GRANTABLE_MARK, issue_grant  # pylint: disable=C0415
    payload = call_kwargs.get("kwargs")
    if not isinstance(payload, dict):
        return
    envelope = payload.get("envelope") if isinstance(payload.get("envelope"), dict) else {}
    try:
        from .run_id import PREDICT_RUN_ID_KWARGS_KEY  # pylint: disable=C0415
        issue_grant(module.get_redis_client(), payload, payload.get(PREDICT_RUN_ID_KWARGS_KEY),
                    context_ref=envelope.get("context_ref"))
    except Exception as e:  # pylint: disable=W0703
        payload.pop(GRANTABLE_MARK, None)
        payload.pop(GRANT_KWARG, None)   # never a half-issued grant
        log.warning("Stored-login refresh grant not issued: %s", type(e).__name__)

