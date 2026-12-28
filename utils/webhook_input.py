"""The run input and the conversation preview of a webhook delivery (#7454); the body is never stored."""
import json

from .input_guardrail import redacted_input

PREVIEW_LIMIT = 500
PROMPT_PREVIEW_LIMIT = 2000
# Redacted before the cut; wider than the guardrail's longest match (16 KB), so no value is cut in half
REDACT_WINDOW = 32_768
# Indented output grows with depth squared, so deeper bodies are kept raw
MAX_NESTING = 100


def parse_body(payload: bytes) -> str:
    """The body as indented JSON; `{"raw_payload": text}` when it is not JSON or too deeply nested to write back."""
    text = (payload or b'').decode('utf-8', errors='replace')
    try:
        value = json.loads(text)
        if not _too_deep(value):
            return json.dumps(value, indent=2)
    except (ValueError, RecursionError):
        pass
    return json.dumps({'raw_payload': text}, indent=2)


def _too_deep(value) -> bool:
    stack = [(value, 1)]
    while stack:
        item, depth = stack.pop()
        if isinstance(item, (dict, list)):
            if depth > MAX_NESTING:
                return True
            stack.extend((child, depth + 1) for child in (item.values() if isinstance(item, dict) else item))
    return False


def shape_input(prompt: str, body_json: str) -> str:
    """The prompt plus the body as a fenced JSON block, or the body alone when there is no prompt."""
    if not (prompt or '').strip():
        return body_json
    return f'{prompt}\n\n```json\n{body_json}\n```'


def _preview(text: str, limit: int) -> str:
    preview = redacted_input(text[:REDACT_WINDOW])
    cut = len(preview) > limit or len(text) > REDACT_WINDOW
    return preview[:limit] + '...' if cut else preview


def payload_preview(body_json: str) -> str:
    return _preview(body_json, PREVIEW_LIMIT)


def trigger_message(webhook_type: str, body_json: str, prompt: str = '') -> str:
    """The trigger message of the run conversation; the filled prompt and the payload are both redacted and cut."""
    start = f'Starting input:\n{_preview(prompt, PROMPT_PREVIEW_LIMIT)}\n\n' if (prompt or '').strip() else ''
    return f'[Webhook triggered: {webhook_type}]\n\n{start}Payload:\n```json\n{payload_preview(body_json)}\n```'
