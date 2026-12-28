"""Run correlation (#7191): one log line per dispatch, tying the platform run id to the task id."""

import re

from pylon.core.tools import log, web  # pylint: disable=E0611,E0401

MAX_ID_LENGTH = 512  # a sub-agent thread id is long, and its distinguishing part is last
_UNSAFE = re.compile(r"[^A-Za-z0-9_.:-]")


def _clean(value):
    """Some ids come from the caller: one must not add a field or a line."""
    if value is None or value == "":
        return "-"
    return _UNSAFE.sub("_", str(value))[:MAX_ID_LENGTH]


def _dict(value):
    return value if isinstance(value, dict) else {}


def _conversation(conversation_id, stream_id):
    """A toolkit participant's payload has the conversation's row id; its stream id is the conversation uuid."""
    if stream_id and (not conversation_id or str(conversation_id).isdigit()):
        return stream_id
    return conversation_id


def run_log_fields(call_args, call_kwargs):
    """The ids a ``start_task`` call carries, in the order they are logged."""
    payload, meta = _dict(call_kwargs.get("kwargs")), _dict(call_kwargs.get("meta"))
    application = _dict(payload.get("application"))
    stream_id, message_id = (list(call_kwargs.get("args") or []) + [None, None])[:2]
    stream_id = stream_id or meta.get("stream_id") or payload.get("stream_id")
    return {
        "task_name": call_args[0] if call_args else call_kwargs.get("name"),
        "project_id": meta.get("project_id") or payload.get("project_id"),
        "conversation_id": _conversation(payload.get("conversation_id"), stream_id),
        "stream_id": stream_id,
        "message_id": message_id or meta.get("message_id") or payload.get("message_id"),
        "application_id": application.get("id") or payload.get("application_id"),
        "version_id": application.get("version_id") or payload.get("version_id"),
        "thread_id": payload.get("thread_id"),
        "parent_thread_id": meta.get("parent_thread_id"),
    }


class Method:  # pylint: disable=E1101,R0903
    """Called by the start_task wrapper in module.py."""

    @web.method()
    def log_run_started(self, call_args, call_kwargs, task_id):
        """``task_id`` is None when no worker took the task."""
        try:
            run_id = _clean(_dict(call_kwargs.get("meta")).get("platform_run_id"))
            fields = " ".join(f"{key}={_clean(value)}" for key, value in run_log_fields(call_args, call_kwargs).items())
            log.info("[RUN] task_started run_id=%s task_id=%s %s", run_id, task_id, fields)
        except Exception as exc:  # pylint: disable=W0703
            log.debug("run_log: start line skipped (%s)", type(exc).__name__)
