"""Live agent execution for offline-batch runs — EVAL-H4 (design §14.2, §17.1, §8.1).

Closes the §14.2 measurement gap: an offline-batch case stores only an ``input`` (and optional
``expected_output``) — there is no recorded ``output`` to score. This module runs the run's
**pinned** ``ApplicationVersion`` over each case's input to produce that output, so the AI/code
engines score a real agent response instead of an empty string.

Every ``agent_type`` runs through the tool-full single-turn ``predict_sio`` path the chat surface
already uses (``openai``/``react``/``elitea``/``pipeline``/… — the same primitive the judge rides,
but with the *real* version_details, so the agent's own tools and instructions drive the response).
Pipelines were deferred in H4 and are supported since #7015: the indexer records their node spans
in the envelope, and a HITL node pause fails the case like an agent's (``fail_case``).
:data:`UNSUPPORTED_AGENT_TYPES` stays for a future type that cannot run as one turn: such an agent
yields a clear per-case *unsupported* outcome, never a crash, and the run's machine bindings become
error rows (E4 fail-closed, handled by the orchestrator).

Split of responsibility (mirrors :mod:`llm_judge`):
  * pure builders (:func:`build_agent_predict_data`, :func:`merge_case_variables`,
    :func:`extract_agent_output`, :func:`agent_type_supported`) carry no I/O and are unit-tested
    without a live model;
  * :func:`run_agent` binds ``this.module.predict_sio`` (injectable for tests) and returns a
    **structured outcome dict** — it NEVER raises for an execution-level failure, so one bad case
    cannot sink a batch run (the E4 contract H5 relies on).

Outcome dict shape::

    {'status': 'ok'|'unsupported'|'timeout'|'predict_exception'|'predict_error'|'empty'
               |'guardrail_paused'|'parked'|'budget_blocked'|'guardrail_blocked',
     'output': <assistant text> | None,   # set only when status == 'ok'
     'error':  <str> | None,              # set when status != 'ok'
     'execution': {...},                  # trajectory + counters, see :mod:`evaluation_execution`
     'usage': {...}}                      # tokens per model, see :mod:`evaluation_usage`

``status='budget_blocked'`` (with ``budget_scope``: ``project`` | ``member``) is a call refused by
the project/member budget gate at dispatch. The run stops on it (``stop_reason=gate_closed``).

``status='guardrail_blocked'`` is a case whose input the input guardrail refused at dispatch
(#6886): no model ran. Only that case fails; the run goes on.
"""
import copy
import math
import time
from typing import Callable, List, Optional
from uuid import uuid4

# agent_type values that DO NOT fit the single-turn input->output contract (§8.1). Kept as a literal
# set so the pure core needs no ORM/enum import. Empty since pipelines became supported (#7015).
UNSUPPORTED_AGENT_TYPES = frozenset()

DEFAULT_AGENT_TIMEOUT = 120  # agents run tools + may chain steps, so more headroom than the judge
_ASSISTANT_ROLES = ('assistant', 'ai')
_ERROR_TRUNCATE = 500
# The SDK's fixed text for a run that finished without an answer (langraph_agent.py). It is
# not agent output, so it must score ``empty`` rather than pass as a non-blank reply.
_SDK_NO_OUTPUT_SENTINEL = 'Assistant run has been completed, but output is None.'


def agent_type_supported(version_details: dict) -> bool:
    """True when the version's ``agent_type`` can run as a single input→output turn (§8.1). Unknown
    /missing agent_type is treated as supported (defaults to the conversational path); only a type
    listed in :data:`UNSUPPORTED_AGENT_TYPES` is refused."""
    agent_type = (version_details or {}).get('agent_type')
    return agent_type not in UNSUPPORTED_AGENT_TYPES


def agent_structure_snapshot(version_details: dict) -> dict:
    """The "agent structure" evidence (§19.4 evidence_scope.structure): the pinned version's
    configuration, not its output — ``agent_type``, ``instructions``, ``llm_settings``, ``tools``,
    ``skills``, ``meta``. Computed once per run in :func:`evaluation_run_orchestration._make_agent_runner`
    and frozen onto every case so a ``structure``-scoped binding sees exactly what the agent was
    configured with when it produced the case's output."""
    vd = version_details or {}
    return {
        'agent_type': vd.get('agent_type'),
        'instructions': vd.get('instructions'),
        'llm_settings': vd.get('llm_settings'),
        'tools': vd.get('tools'),
        'skills': vd.get('skills'),
        'meta': vd.get('meta'),
    }


def merge_case_variables(version_variables, case_variables: Optional[dict]) -> List[dict]:
    """Overlay a case's ``variables`` dict onto the version's variable list (§17.1).

    Version variables are a list of ``{'name', 'value'}`` dicts; a case supplies a flat
    ``{name: value}`` map. A case value overrides the matching version variable; unmatched case
    keys are appended. Returns a fresh list (never mutates the version's own definitions)."""
    merged: List[dict] = []
    seen = set()
    for var in (version_variables or []):
        if not isinstance(var, dict):
            continue
        name = var.get('name')
        new_var = dict(var)
        if case_variables and name in case_variables:
            new_var['value'] = case_variables[name]
        merged.append(new_var)
        seen.add(name)
    for name, value in (case_variables or {}).items():
        if name not in seen:
            merged.append({'name': name, 'value': value})
    return merged


def build_agent_predict_data(
    project_id: int,
    version_details: dict,
    user_input,
    case_variables: Optional[dict] = None,
    *,
    stream_key: str = 'eval_agent',
    step_limit: Optional[int] = None,
) -> dict:
    """Assemble the ``predict_sio`` payload for one case (pure; no I/O).

    Uses the run's *real* frozen ``version_details`` (agent_type, instructions, llm_settings,
    tools, skills, meta) so the agent responds exactly as it would in chat — unlike the judge,
    which injects a synthetic tool-less prompt. Case variables are overlaid (§17.1). ``user_input``
    falls back to ``'continue'`` when empty, matching the chat path's guard.

    ``step_limit`` is the suite's frozen ``steps_limit`` (design §4.5). It goes into
    ``version_details['meta']['step_limit']``, which ``indexer_agent`` reads as the run's recursion
    limit; None leaves the agent's own setting (SDK default 25)."""
    vd = copy.deepcopy(version_details or {})
    if case_variables:
        vd['variables'] = merge_case_variables(vd.get('variables'), case_variables)
    if step_limit is not None:
        vd['meta'] = {**(vd.get('meta') or {}), 'step_limit': step_limit}

    uid = uuid4().hex[:12]
    text = user_input if (isinstance(user_input, str) and user_input.strip()) else 'continue'
    return {
        'project_id': project_id,
        'user_input': text,
        'llm_settings': vd.get('llm_settings') or {},
        'version_details': vd,
        'chat_history': [],
        'tools': vd.get('tools') or [],
        'internal_tools': (vd.get('meta') or {}).get('internal_tools') or [],
        'stream_id': f'{stream_key}_{uid}',
        'message_id': f'{stream_key}_{uid}',
    }


def extract_agent_output(predict_result) -> Optional[str]:
    """Last non-empty assistant/ai message text from a ``predict_sio`` result, else None.

    Mirrors :func:`llm_judge._extract_chat_response` but unwraps the outer ``result`` envelope the
    RPC returns, so the same extraction serves the agent path. Kept local to stay import-light."""
    inner = predict_result.get('result', predict_result) if isinstance(predict_result, dict) else {}
    if not isinstance(inner, dict):
        return None
    chat_history = inner.get('chat_history')
    if not isinstance(chat_history, list) or not chat_history:
        return None
    for msg in reversed(chat_history):
        if not isinstance(msg, dict):
            continue
        if msg.get('role', '') in _ASSISTANT_ROLES or msg.get('type', '') == 'ai':
            content = msg.get('content', '')
            if isinstance(content, str) and content.strip() and not content.startswith(_SDK_NO_OUTPUT_SENTINEL):
                return content
    return None


def _predict_error_text(result) -> Optional[str]:
    """Truncated error string if predict_sio surfaced an error envelope, else None (mirrors
    :func:`llm_judge._predict_error_text`)."""
    if not isinstance(result, dict):
        return None
    for container in (result, result.get('result')):
        if isinstance(container, dict) and container.get('error'):
            text = str(container['error'])
            if len(text) > _ERROR_TRUNCATE:
                text = text[:_ERROR_TRUNCATE] + '…'
            return text
    return None


def _run_failed_text(result) -> Optional[str]:
    """Why the run failed when it ended on a failed step with no answer, else None.

    The indexer sets ``run_failed`` in the task result; the reply of such a run is the error notice
    (a failed model call, a blocked step), not an answer. Absent from an indexer that predates it.
    """
    if not isinstance(result, dict):
        return None
    for container in (result, result.get('result')):
        if isinstance(container, dict) and container.get('run_failed'):
            notice = extract_agent_output(result)
            text = str(container['run_failed'])
            if notice and notice not in text:
                text = f'{text} {notice}'
            return text[:_ERROR_TRUNCATE] + '…' if len(text) > _ERROR_TRUNCATE else text
    return None


def run_agent(
    project_id: int,
    version_details: dict,
    case: dict,
    *,
    user_id: Optional[int] = None,
    timeout: int = DEFAULT_AGENT_TIMEOUT,
    predict: Optional[Callable[..., dict]] = None,
    platform_run_id: Optional[str] = None,
    usage_entity: Optional[dict] = None,
    step_limit: Optional[int] = None,
    case_index: Optional[int] = None,
    store_tool_outputs: bool = True,
    dispatch_io=None,
    should_cancel: Optional[Callable[[], bool]] = None,
) -> dict:
    """Run the pinned agent over one case's input and return a structured outcome (never raises).

    ``predict`` defaults to ``this.module.predict_sio`` (the same RPC the judge uses) and is
    injectable so tests exercise extraction/error-mapping against a stub. An unsupported
    ``agent_type`` short-circuits to ``status='unsupported'`` without dispatching.

    ``user_id`` must be passed explicitly: a batch run executes on the ``eval_runs`` pool, so
    ``predict_sio`` has neither a sid nor a live request to recover the acting user from, and
    without it every case fails with 'User token not found'.

    A run that paused for human review (``guardrail_paused``) fails the case even when text
    preceded the pause: nobody can answer the prompt in a batch run, so that text is not the
    agent's answer (design §4.5).

    A run that parks on a dispatched sub-agent fan-out is waited for inside the same time limit
    (#7015, :mod:`evaluation_dispatch`): the reconcile's answer is the case's output, and the
    evidence covers the parent, every child and the reconcile. A fan-out that does not finish in
    time is stopped and ends as ``timeout`` with the partial evidence; one stopped by the run's
    cancel (``should_cancel``) ends as ``cancelled``, a failed reconcile as ``predict_error``, and
    a fan-out that cannot be followed (no epoch, too many waves) as ``parked``. ``dispatch_io`` is
    the platform I/O for that wait; it defaults to this module's task node and Redis when
    ``predict`` is not injected, and without it a parked run stays ``parked``.

    ``case_index`` with ``platform_run_id`` makes the stream id, which the ledger keeps as the
    row's ``conversation_id``, name this case, so settlement can find its ledger rows.

    ``store_tool_outputs`` is the suite's frozen opt-out (design Q-S5): False keeps tool names and
    masked inputs in the trajectory but not the outputs."""
    # Lazy: keeps this module importable with no package context (sibling preloaded in tests).
    from .evaluation_execution import extract_execution, is_parked, pause_details
    from .evaluation_usage import ROLE_AGENT, case_stream_key, envelope_usage, not_applicable_usage

    def _outcome(status, output, error, result=None, latency_ms=None, evidence_status=None):
        # evidence_status reads an envelope a no-envelope status (a dispatch timeout) would drop
        evidence_status = evidence_status or status
        return {'status': status, 'output': output, 'error': error,
                'execution': extract_execution(result, status=evidence_status, latency_ms=latency_ms,
                                               error=error or _predict_error_text(result),
                                               store_tool_outputs=store_tool_outputs),
                'usage': (not_applicable_usage('unsupported') if status == 'unsupported'
                          else envelope_usage(result, status=evidence_status))}

    if not agent_type_supported(version_details):
        agent_type = (version_details or {}).get('agent_type')
        return _outcome('unsupported', None,
                        f"agent_type '{agent_type}' is not supported for live batch execution")

    if predict is None:
        from tools import this
        predict = this.module.predict_sio
        if dispatch_io is None:
            dispatch_io = _platform_dispatch_io(this.module)

    data = build_agent_predict_data(project_id, version_details, case.get('input'),
                                    case.get('variables'), step_limit=step_limit,
                                    stream_key=case_stream_key(ROLE_AGENT, platform_run_id, case_index))
    started = time.monotonic()
    try:
        result = predict(sid=None, data=data, await_task_timeout=timeout,
                         user_id=user_id, skip_expansion=True, return_chat_history=True,
                         platform_run_id=platform_run_id, usage_entity=usage_entity)
    except Exception as exc:  # noqa: BLE001 - execution-level failure is a value, not a raise
        latency_ms = int((time.monotonic() - started) * 1000)
        if getattr(exc, 'type', None) == 'budget_exceeded':
            # BudgetDoorClosedError: the gate refused the call before any model ran (§5.4).
            outcome = _outcome('budget_blocked', None, str(exc), latency_ms=latency_ms)
            outcome['budget_scope'] = getattr(exc, 'scope', None)
            outcome['execution']['metrics']['budget_scope'] = outcome['budget_scope']
            return outcome
        if getattr(exc, 'type', None) == 'input_guardrail_blocked':
            # InputGuardrailBlockedError: the message names categories only, never the value
            return _outcome('guardrail_blocked', None, str(getattr(exc, 'message', '') or exc),
                            latency_ms=latency_ms)
        return _outcome('predict_exception', None, str(exc), latency_ms=latency_ms)
    latency_ms = int((time.monotonic() - started) * 1000)

    # Task timeout — predict_sio returns {"task_id": ...} without a "result" (matches run_llm_judge).
    if isinstance(result, dict) and 'task_id' in result and 'result' not in result:
        try:
            from tools import this
            this.module.stop_task(result['task_id'])
        except Exception:
            pass
        return _outcome('timeout', None, f'agent timed out after {timeout}s', latency_ms=latency_ms)

    dispatch = None
    if is_parked(result) and dispatch_io is not None:
        from .evaluation_dispatch import RECONCILED, await_dispatch
        # What is left of the case's limit, on the clock the wait runs on
        remaining = timeout - (time.monotonic() - started)
        try:
            dispatch = await_dispatch(result, deadline=dispatch_io.clock() + remaining, io=dispatch_io,
                                      should_cancel=should_cancel)
        except Exception as exc:  # noqa: BLE001 - await_dispatch never raises; a backstop all the same
            dispatch = {'state': 'dispatch_error', 'result': result, 'waves': 0, 'children': 0,
                        'error': str(exc)}
        latency_ms = int((time.monotonic() - started) * 1000)
        if dispatch['state'] != RECONCILED:
            status, error = _dispatch_failure(dispatch, timeout)
            outcome = _outcome(status, None, error, dispatch['result'], latency_ms,
                               evidence_status='parked')
            return _with_dispatch(outcome, dispatch)
        result = dispatch['result']

    if is_parked(result):
        return _outcome('parked', None,
                        'agent parked on a sub-agent fan-out, which a batch run cannot resume',
                        result, latency_ms)
    pause = pause_details(result)
    if pause is not None:
        what = pause.get('tool_name') or pause.get('node_name') or pause.get('guardrail_type') or 'a guardrail'
        return _with_dispatch(_outcome('guardrail_paused', None,
                                       f'agent paused for human review at {what}; batch runs fail the case',
                                       result, latency_ms), dispatch)

    # Checked before the reply: a failed model call comes back as the agent's reply, so the error text
    # would otherwise be scored as an answer (#7943)
    err = _predict_error_text(result) or _run_failed_text(result)
    if err:
        return _with_dispatch(_outcome('predict_error', None, err, result, latency_ms), dispatch)

    output = extract_agent_output(result)
    if output is not None:
        return _with_dispatch(_outcome('ok', output, None, result, latency_ms), dispatch)
    return _with_dispatch(_outcome('empty', None, 'agent produced no assistant output', result, latency_ms),
                          dispatch)


def _dispatch_failure(dispatch: dict, timeout) -> tuple:
    """``(status, error)`` of a case whose fan-out did not reconcile. Only the time limit is a
    ``timeout``: that one is an outcome of the agent and scored on performance (§3.2)."""
    from .evaluation_dispatch import CANCELLED, RECONCILE_FAILED, TIMED_OUT
    state = dispatch['state']
    if state == TIMED_OUT:
        return 'timeout', f"agent's sub-agent fan-out did not finish within {timeout}s ({state})"
    if state == CANCELLED:
        return 'cancelled', f'run cancelled while the sub-agent fan-out was running ({state})'
    if state == RECONCILE_FAILED:
        return 'predict_error', f"agent's sub-agent fan-out failed to reconcile ({state})"
    detail = f": {dispatch['error']}" if dispatch.get('error') else ''
    return 'parked', f"agent's sub-agent fan-out could not be followed ({state}{detail})"


def _with_dispatch(outcome: dict, dispatch: Optional[dict]) -> dict:
    """Record how a dispatched fan-out went in the case's metrics (no-op for a plain run)."""
    if dispatch is not None:
        outcome['dispatch_state'] = dispatch['state']
        outcome['execution'].setdefault('metrics', {}).update(
            dispatch_state=dispatch['state'], dispatch_waves=dispatch['waves'],
            dispatch_children=dispatch['children'])
    return outcome


def _platform_dispatch_io(module):
    """The :class:`evaluation_dispatch.DispatchIO` of a live pylon_main."""
    from .evaluation_dispatch import DispatchIO

    def _join(task_id, timeout):
        result = module.task_node.join_task(task_id, timeout=max(math.ceil(timeout), 1))
        return ... if result is ... else {'result': result}

    def _task_result(task_id):
        result = module.task_node.get_task_result(task_id)
        return None if result is ... else {'result': result}

    return DispatchIO(
        pointer=module.parallel_dispatch_reconcile_pointer,
        epoch_children=module.parallel_dispatch_epoch_children,
        join=_join,
        task_result=_task_result,
        # stop_task also stops the children of a reconcile that parked again
        stop_task=module.stop_task,
        stop_epoch=module.parallel_dispatch_stop_epoch,
    )
