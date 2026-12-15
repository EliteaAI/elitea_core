"""Run grants (#7916): which stored logins a dispatched run may ask Main to refresh mid-run."""

import hashlib
import json
import secrets
import contextvars
from typing import Optional

GRANT_PREFIX = "oauth:stored:grant:"
GRANT_KWARG = "stored_login_grant"
GRANT_TTL_SECONDS = 86400   # a run's longest lifetime (admission.MAX_RUN_LIFETIME_S)
RUN_PREFIX = "oauth:stored:grantrun:"   # hash {uuid: type} granted to the run; Main's own child dispatches inherit it
RUN_META_KEY = "_run_meta"   # hash field with the run's project and user
RATE_PREFIX = "oauth:stored:rate:"
RATE_WINDOW_SECONDS = 60
RATE_LIMIT = 10

# Main-internal, out of band: a caller can never put these on a payload
_INHERITS = contextvars.ContextVar("stored_login_inherits", default=False)   # only inside Main's fan-out start_task


def token_fp(token: Optional[str]) -> str:
    """Same fingerprint the SDK sends for a rejected token; never reversible to the token."""
    return hashlib.sha256((token or "").encode()).hexdigest()[:16]


def _key(run_id: str, secret: str) -> str:
    # One grant per dispatch: a sub-agent's dispatch never replaces its parent's
    return f"{GRANT_PREFIX}{run_id}:{hashlib.sha256(secret.encode()).hexdigest()}"


GRANTABLE_MARK = "_stored_login_grantable"   # payload key: a random nonce; the logins it names stay in Redis
MARK_PREFIX = "oauth:stored:mark:"
MARK_TTL_SECONDS = 900   # injection to dispatch; a payload never dispatched just lets it lapse


def mark_grantable(redis, payload: dict, project_id, user_id, configuration_uuid: str, credential_type: str) -> None:
    """Record, in Redis, a stored login whose token went on this payload, so its dispatch can grant the refresh."""
    nonce = payload.get(GRANTABLE_MARK)
    mark = _read_mark(redis, nonce) if isinstance(nonce, str) else None
    if mark is None:
        nonce, mark = secrets.token_urlsafe(24), {"project_id": project_id, "user_id": user_id, "uuids": {}}
    mark["uuids"][configuration_uuid] = credential_type
    redis.setex(f"{MARK_PREFIX}{nonce}", MARK_TTL_SECONDS, json.dumps(mark))
    payload[GRANTABLE_MARK] = nonce


def _read_mark(redis, nonce) -> Optional[dict]:
    if not isinstance(nonce, str) or not nonce:
        return None
    try:
        mark = json.loads(redis.get(f"{MARK_PREFIX}{nonce}") or "null")
    except (TypeError, ValueError):
        return None
    return mark if isinstance(mark, dict) and isinstance(mark.get("uuids"), dict) else None


def take_mark(redis, payload: dict) -> Optional[dict]:
    """The logins Main recorded for this payload; a nonce a caller invented finds nothing. Used once."""
    nonce = payload.pop(GRANTABLE_MARK, None)
    mark = _read_mark(redis, nonce)
    if mark is not None:
        redis.delete(f"{MARK_PREFIX}{nonce}")
    return mark


class inheriting:  # pylint: disable=C0103,R0903
    """`with inheriting():` around Main's own start_task of a fan-out child or reconcile."""

    def __enter__(self):
        self._token = _INHERITS.set(True)  # pylint: disable=W0201

    def __exit__(self, *exc):
        _INHERITS.reset(self._token)   # restores the outer value, never a blanket False


def _mint(redis, payload: dict, run_id: str, uuids: dict, project_id, user_id, context_ref) -> str:
    secret = secrets.token_urlsafe(32)
    grant = {"uuids": uuids, "project_id": project_id, "user_id": user_id, "context_ref": context_ref}
    redis.setex(_key(run_id, secret), GRANT_TTL_SECONDS, json.dumps(grant))
    payload[GRANT_KWARG] = secret
    return secret


def issue_grant(redis, payload: dict, run_id, context_ref=None) -> Optional[str]:
    """Grant the run a refresh of the stored logins it got tokens for; the worker gets the secret, Redis its hash."""
    payload.pop(GRANT_KWARG, None)   # only minted here, never taken from what the caller built
    mark = take_mark(redis, payload)
    if not isinstance(run_id, str) or not run_id:
        return None
    if mark and mark.get("uuids"):
        run_key = f"{RUN_PREFIX}{run_id}"
        # A hash: parallel dispatches of one run add their logins without overwriting each other
        redis.hset(run_key, mapping={**mark["uuids"], RUN_META_KEY: json.dumps(
            {"project_id": mark.get("project_id"), "user_id": mark.get("user_id")})})
        redis.expire(run_key, GRANT_TTL_SECONDS)
        return _mint(redis, payload, run_id, mark["uuids"], mark.get("project_id"), mark.get("user_id"), context_ref)
    if _INHERITS.get():
        return _inherit(redis, payload, run_id, context_ref)
    return None


def _inherit(redis, payload: dict, run_id: str, context_ref) -> Optional[str]:
    """Main's child or reconcile dispatch carries the parent's tokens: grant only what the run already holds."""
    run = redis.hgetall(f"{RUN_PREFIX}{run_id}") or {}
    try:
        meta = json.loads(run.pop(RUN_META_KEY, None) or "null")
    except (TypeError, ValueError):
        meta = None
    tokens = set(payload.get("mcp_tokens") or {})
    if not isinstance(meta, dict) or not run or not tokens:
        return None
    uuids = {u: t for u, t in run.items() if any(key.startswith(f"{u}:") for key in tokens)}
    if not uuids:
        return None
    return _mint(redis, payload, run_id, uuids, meta.get("project_id"), meta.get("user_id"), context_ref)


def check_grant(redis, run_id, secret, configuration_uuid) -> tuple:
    """(grant, None) when this run's grant covers the credential, else (None, reason_code)."""
    if not all(isinstance(v, str) and v for v in (run_id, secret, configuration_uuid)):
        return None, "NO_GRANT"
    raw = redis.get(_key(run_id, secret))
    try:
        grant = json.loads(raw) if raw else None
    except (TypeError, ValueError):
        grant = None
    if not isinstance(grant, dict):
        return None, "NO_GRANT"
    if not isinstance(grant.get("uuids"), dict) or configuration_uuid not in grant["uuids"]:
        return None, "NOT_ADMITTED"
    return grant, None


def within_rate(redis, run_id: str, configuration_uuid: str) -> bool:
    key = f"{RATE_PREFIX}{run_id}:{configuration_uuid}"
    redis.set(key, 0, nx=True, ex=RATE_WINDOW_SECONDS)   # the window is set before counting: never a counter without TTL
    return redis.incr(key) <= RATE_LIMIT
