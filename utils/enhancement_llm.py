"""The model call shared by Enhance with AI and Analyze with AI: settings, one structured call, JSON.

Each function returns ``(value, None)`` or ``(None, (body, status))``. ``label`` names the calling
endpoint in the logs. The model's text is never logged: Analyze's answer can quote private chats.
"""

import json

from pylon.core.tools import log  # pylint: disable=E0611,E0401
from tools import rpc_tools  # pylint: disable=E0401

from .draft_llm_utils import (
    describe_predict_failure, extract_answer, finish_reasons, is_truncated_json, timeout_response,
)
from .exceptions import PoolSaturationError
from .predict_utils import PredictPayloadError
from .utils import extract_json_from_text


def resolve_llm_settings(project_id: int, requested, *, label: str, max_tokens: int):
    """The request's model, or the project default with the request's other settings on top."""
    if requested and requested.model_name:
        return requested.model_dump(exclude_none=True), None

    try:
        llm_settings = rpc_tools.RpcMixin().rpc.timeout(5).configurations_get_default_model(
            project_id, section="llm"
        )
    except Exception:  # pylint: disable=W0703
        log.exception("%s: failed to get default model", label)
        return None, ({"error": "Failed to resolve project default LLM model"}, 400)

    if not llm_settings or not llm_settings.get("model_name"):
        return None, ({"error": "No default LLM model configured for this project"}, 400)
    if requested:
        llm_settings.update(requested.model_dump(exclude_none=True, exclude={"model_name"}))

    # Low: the answer quotes existing instruction text back as patch anchors, and a creative
    # paraphrase of an anchor is a patch that cannot apply.
    llm_settings.setdefault("temperature", 0.2)
    llm_settings.setdefault("max_tokens", max_tokens)
    return llm_settings, None


def call_llm_json(module, project_id: int, user_id, system_prompt: str, llm_settings: dict, *,
                  label: str, output_schema: dict, timeout: int, max_tokens: int):
    """One blocking model call answering with a JSON object of ``output_schema``."""
    try:
        result = module.predict_sio_llm(
            sid=None,
            data={
                "project_id": project_id,
                "user_input": "Analyse the gaps above and return the JSON proposal.",
                "instructions": system_prompt,
                "llm_settings": llm_settings,
                "await_task_timeout": timeout,
            },
            await_task_timeout=timeout,
            output_schema=output_schema,
            user_id=user_id,
            is_system_user=True,
            return_chat_history=True,
        )
    except PredictPayloadError as exc:
        return None, ({"error": str(exc)}, 400)
    except PoolSaturationError as exc:
        return None, ({
            "error": "temporarily_unavailable",
            "message": "The service is busy. Please try again in a few seconds.",
            "retry_after": exc.retry_after,
        }, 503)
    except Exception:  # pylint: disable=W0703
        log.exception("%s: LLM call failed", label)
        return None, ({"error": "LLM analysis failed"}, 500)

    raw_text = extract_answer(result)
    if not raw_text:
        reason = "timed out" if timeout_response(result, timeout) else describe_predict_failure(result)
        log.warning("%s: empty response, reason=%s, finish_reasons=%s", label, reason, finish_reasons(result))
        return None, ({"error": "LLM returned an empty response"}, 500)

    try:
        parsed = json.loads(extract_json_from_text(raw_text))
    except json.JSONDecodeError as exc:
        log.warning("%s: LLM output is not valid JSON (%s chars): %s; reason=%s",
                    label, len(raw_text), exc, describe_predict_failure(result))
        # Reported distinctly because the fix is a setting the caller controls, not a retry.
        if is_truncated_json(raw_text):
            return None, ({
                "error": (
                    "LLM response was truncated. Increase max_tokens in llm_settings "
                    f"(recommended: {max_tokens}+)."
                )
            }, 422)
        return None, ({"error": "LLM returned unparseable output", "parse_error": str(exc)}, 422)

    if not isinstance(parsed, dict):
        return None, ({"error": "LLM returned a JSON value that is not an object"}, 422)
    return parsed, None
