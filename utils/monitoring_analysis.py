"""Analyze with AI over an agent's monitoring results: which evidence the model is shown, how it is
written into the prompt, and which of the model's items survive grounding.

Enhance with AI (``enhancement_gap_selection``) starts from a run's *missed targets*. Monitoring runs
rarely have targets: the platform health check suite they fall back to binds its dimensions without
one. So this module picks *weak turns* instead: the lowest-scoring case results across the agent's
recent runs, a result counting as weak when it misses its binding's target, or, with no target,
when it scores under ``WEAK_SCORE``.

Case ids are per run (a history run numbers its turns 1..N), so every citation is a
``(run_id, case_id)`` pair.

Inputs are plain dicts; stdlib only, no plugin imports.
"""

from collections import Counter
from typing import Dict, Iterable, List, Optional, Tuple

# Normalised 0-100. Under this a result with no target is evidence worth showing; the env verdict
# fails at 50 (eval_auto_rules fail_threshold), so 70 also catches warning territory.
WEAK_SCORE = 70.0
MAX_TURNS_IN_PROMPT = 12
MAX_TURNS_PER_DIMENSION = 3
MAX_TEXT_CHARS = 1200
MAX_JUDGE_CHARS = 600
TRUNCATED = ' […]'
# The fence each turn is written in: everything between is quoted data, never instructions
TURN_OPEN = '<<<TURN'
TURN_CLOSE = '<<<END TURN>>>'
NOT_RECORDED = '(not recorded)'

IMPACTS = ('high', 'medium', 'low')

# What each Not Evaluated reason asks the admin to change (eval_auto_rules REASON_CODES)
REASON_ADVICE = {
    'HITL_REQUIRED': 'a step needs human approval, so the run cannot finish on its own',
    'OAUTH_REQUIRED': 'a toolkit needs a personal sign-in the scheduled run does not have',
    'AGENT_BROKEN': 'the agent errors before answering (model, credential or toolkit configuration)',
    'TIMEOUT': 'the run takes longer than the evaluation allows',
    'OWNER_UNAVAILABLE': "the version's author can no longer run the agent",
    'BUDGET_BLOCKED': "the owner's budget is spent",
    'NO_DATASET': 'there is no dataset to run it on',
    'NO_TRAFFIC': 'there are too few chat turns to score',
}

_COMPARATORS = {
    '>=': lambda score, goal: score >= goal,
    '>': lambda score, goal: score > goal,
    '<=': lambda score, goal: score <= goal,
    '<': lambda score, goal: score < goal,
    '==': lambda score, goal: score == goal,
}


def _truncate(text, limit: int) -> Optional[str]:
    if text is None:
        return None
    text = str(text)
    return text if len(text) <= limit else text[:limit] + TRUNCATED


def _binding_key(row: dict) -> tuple:
    return row.get('dimension_id'), row.get('platform_key')


def _target_missed(native, binding: Optional[dict]) -> Optional[bool]:
    """True/False against the binding's target; None when it has none (or the score is missing)."""
    if not binding or binding.get('target') is None or not binding.get('target_operator'):
        return None
    comparator = _COMPARATORS.get(binding['target_operator'])
    if comparator is None or native is None:
        return None
    return not comparator(native, binding['target'])


def _judge_raw(row: dict) -> Optional[str]:
    verdict = row.get('verdict') or {}
    if not isinstance(verdict, dict):
        return None
    text = verdict.get('rationale') or verdict.get('note') or verdict.get('error')
    return str(text) if text is not None else None


def _dimension_name(snapshot: dict, row: dict) -> str:
    spec = (snapshot.get('dimensions') or {}).get(str(row.get('dimension_id'))) or {}
    return spec.get('name') or row.get('platform_key') or f"dimension {row.get('dimension_id')}"


def weak_results(run: dict, mask=lambda text: text) -> List[dict]:
    """The weak case results of one run (``{'run_id', 'snapshot', 'results'}``), worst first.

    Error and pending-human rows are not results: the agent was not measured there.
    """
    snapshot = run.get('snapshot') or {}
    cases = {case.get('id'): case for case in snapshot.get('cases') or []}
    bindings = {_binding_key(b): b for b in snapshot.get('bindings') or []}
    weak = []
    for row in run.get('results') or []:
        if row.get('status') != 'ok':
            continue
        score = row.get('normalized_score')
        if score is None:
            continue
        missed = _target_missed(row.get('native_score'), bindings.get(_binding_key(row)))
        if missed is False or (missed is None and score >= WEAK_SCORE):
            continue
        case = cases.get(row.get('dataset_case_id')) or {}
        source = case.get('source') or {}
        evidence = row.get('evidence') or {}
        # A history case carries the chat's answer; a live case's answer is on the result only
        output = case.get('output') if case.get('output') is not None else evidence.get('output')
        weak.append({
            'run_id': run.get('run_id'),
            'case_id': row.get('dataset_case_id'),
            'dimension_id': row.get('dimension_id'),
            'dimension': _dimension_name(snapshot, row),
            'score': float(score),
            'target_missed': bool(missed),
            # Masked before it is cut: a secret cut at the limit may no longer match its pattern
            'input': _truncate(mask(case.get('input')), MAX_TEXT_CHARS),
            'output': _truncate(mask(output), MAX_TEXT_CHARS),
            'output_recorded': output is not None,
            'expected_output': _truncate(mask(case.get('expected_output')), MAX_TEXT_CHARS),
            'judge': _truncate(mask(_judge_raw(row)), MAX_JUDGE_CHARS),
            'conversation_id': source.get('conversation_id'),
            'from_chat': bool(source.get('conversation_id')),
        })
    return sorted(weak, key=lambda turn: (turn['score'], turn['run_id'] or 0, turn['case_id'] or 0))


def select_weak_turns(runs: Iterable[dict], mask=lambda text: text,
                      limit: int = MAX_TURNS_IN_PROMPT,
                      per_dimension: int = MAX_TURNS_PER_DIMENSION) -> Tuple[List[dict], dict]:
    """The worst weak turns across ``runs`` and what was left out.

    A turn (run, case) is shown once, with its worst dimension; at most ``per_dimension`` per
    dimension, so one broken dimension does not fill the whole brief.
    """
    candidates = sorted(
        (turn for run in runs for turn in weak_results(run, mask)),
        key=lambda turn: (turn['score'], turn['run_id'] or 0, turn['case_id'] or 0))
    seen, per_dim, picked = set(), Counter(), []
    for turn in candidates:
        key = (turn['run_id'], turn['case_id'])
        if key in seen or per_dim[turn['dimension_id']] >= per_dimension:
            continue
        seen.add(key)
        per_dim[turn['dimension_id']] += 1
        picked.append(turn)
        if len(picked) >= limit:
            break
    weak_turn_keys = {(turn['run_id'], turn['case_id']) for turn in candidates}
    return picked, {'weak_turns_total': len(weak_turn_keys), 'weak_turns_shown': len(picked)}


def aggregates(items: List[dict], executions: List[dict]) -> dict:
    """What the item list and the case executions say beyond individual turns.

    ``items``: the agent's finished monitoring items, newest first (``item_dict``).
    ``executions``: ``{'status', 'trajectory_state', 'metrics'}`` of the analysed runs' cases.
    """
    reasons = Counter(item.get('reason_code') for item in items
                      if item.get('status') == 'not_evaluated' and item.get('reason_code'))
    scores = [item.get('headline_score') for item in items
              if item.get('status') in ('passed', 'warning', 'failed') and item.get('headline_score') is not None]
    tool_calls = tool_errors = step_limits = 0
    trajectory = Counter()
    for execution in executions:
        metrics = execution.get('metrics') or {}
        tool_calls += int(metrics.get('tool_calls') or 0)
        tool_errors += int(metrics.get('tool_errors') or 0)
        step_limits += 1 if metrics.get('step_limit_hit') else 0
        if execution.get('trajectory_state'):
            trajectory[execution['trajectory_state']] += 1
    return {
        'items': len(items),
        'statuses': dict(Counter(item.get('status') for item in items if item.get('status'))),
        'not_evaluated_reasons': dict(reasons.most_common()),
        'scores_newest_first': scores[:8],
        'cases': len(executions),
        'tool_calls': tool_calls,
        'tool_errors': tool_errors,
        'tool_error_rate': round(tool_errors / tool_calls, 3) if tool_calls else None,
        'step_limit_hits': step_limits,
        'trajectory_states': dict(trajectory),
    }


def not_evaluated_diagnosis(aggr: dict) -> str:
    """The answer for an agent whose recent results were all Not Evaluated: why, and what to change."""
    reasons = aggr.get('not_evaluated_reasons') or {}
    parts = [f"{count} × {code}: {REASON_ADVICE.get(code, 'see the result detail')}"
             for code, count in reasons.items()]
    return ('None of the recent results could be scored, so there is no turn to analyze. '
            + ('; '.join(parts) + '. ' if parts else '')
            + 'Fix that first, then run the agent again.')


def has_problems(aggr: dict) -> bool:
    """Whether the aggregates alone are worth an analysis (no weak turn, but something is wrong)."""
    return bool(aggr.get('not_evaluated_reasons') or aggr.get('tool_errors') or aggr.get('step_limit_hits')
                or (aggr.get('statuses') or {}).get('failed') or (aggr.get('statuses') or {}).get('warning'))


# ----------------------------------------------------------------------------
# Rendering
# ----------------------------------------------------------------------------

def _quoted(text) -> str:
    """Text quoted inside a turn fence, with anything that could close the fence defused."""
    return str(text).replace('<<<', '‹‹‹').replace('>>>', '›››')


def _answer(turn: dict) -> str:
    if not turn.get('output_recorded', True):
        return NOT_RECORDED
    return _quoted(turn.get('output')) if turn.get('output') else '(empty answer)'


def render_turn(turn: dict) -> str:
    """One weak turn, fenced, with the id pair the model must cite it by.

    The fence and the prompt tell the model that the text inside is quoted data: a user message
    asking for an instruction change is evidence about the user, not a request to follow.
    """
    where = 'a real chat turn' if turn.get('from_chat') else 'a dataset case'
    lines = [
        f"{TURN_OPEN} run={turn['run_id']} case={turn['case_id']}>>> {where} · {turn['dimension']} "
        f"(dimension #{turn['dimension_id']}) scored {turn['score']:.0f}/100"
        + (' · missed its target' if turn.get('target_missed') else ''),
        f"    user:   {_quoted(turn.get('input')) if turn.get('input') else '(empty)'}",
        f"    agent:  {_answer(turn)}",
    ]
    if turn.get('expected_output'):
        lines.append(f"    expected: {_quoted(turn['expected_output'])}")
    if turn.get('judge'):
        lines.append(f"    judge:  {_quoted(turn['judge'])}")
    lines.append(TURN_CLOSE)
    return '\n'.join(lines)


def render_turns(turns: List[dict]) -> str:
    if not turns:
        return '(no low-scoring turn: every scored result met its target or scored 70 or more)'
    return '\n\n'.join(render_turn(turn) for turn in turns)


def render_aggregates(aggr: dict) -> str:
    lines = [f"- results read: {aggr.get('items', 0)} recent monitoring results, {aggr.get('cases', 0)} cases"]
    if aggr.get('statuses'):
        lines.append('- verdicts: ' + ', '.join(f'{k} {v}' for k, v in sorted(aggr['statuses'].items())))
    if aggr.get('scores_newest_first'):
        lines.append('- headline scores, newest first: '
                     + ', '.join(f'{score:.0f}' for score in aggr['scores_newest_first']))
    if aggr.get('not_evaluated_reasons'):
        lines.append('- not evaluated, by reason: '
                     + ', '.join(f'{k} {v}' for k, v in aggr['not_evaluated_reasons'].items()))
    if aggr.get('tool_calls'):
        lines.append(f"- tool calls {aggr['tool_calls']}, errors {aggr['tool_errors']} "
                     f"(rate {aggr['tool_error_rate']})")
    if aggr.get('step_limit_hits'):
        lines.append(f"- step limit hit in {aggr['step_limit_hits']} cases")
    if aggr.get('trajectory_states'):
        lines.append('- trajectory: ' + ', '.join(f'{k} {v}' for k, v in sorted(aggr['trajectory_states'].items())))
    return '\n'.join(lines)


def render_coverage(coverage: dict) -> str:
    shown, total = coverage.get('weak_turns_shown', 0), coverage.get('weak_turns_total', 0)
    note = ('every weak turn found is shown' if shown >= total
            else f'only the {shown} lowest-scoring of {total} weak turns are shown')
    return f"- runs read: {coverage.get('runs', 0)}; {note}."


# ----------------------------------------------------------------------------
# Grounding
# ----------------------------------------------------------------------------

def known_turns(turns: Iterable[dict]) -> set:
    """The (run_id, case_id) of the turns the model was shown: the only valid citations. A case of
    the same runs that was not in the prompt is not evidence the model saw, so citing it (a guessed
    id) must not make an item look grounded."""
    return {(turn.get('run_id'), turn.get('case_id')) for turn in turns}


def _is_id(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def is_grounded(cited, known: set) -> bool:
    """At least one citation, and every one a ``{run_id, case_id}`` naming a turn of the analysed runs.

    A malformed entry (a string, a missing id) fails the item rather than being skipped: the item's
    citations are read again later, and a skipped entry would still be there.
    """
    if not isinstance(cited, list) or not cited:
        return False
    return all(isinstance(entry, dict) and _is_id(entry.get('run_id')) and _is_id(entry.get('case_id'))
               and (entry['run_id'], entry['case_id']) in known for entry in cited)


def ground(items: List[dict], known: set) -> Tuple[List[dict], int]:
    kept = [item for item in items if is_grounded(item.get('cited_turns'), known)]
    return kept, len(items) - len(kept)


def keep_valid(items: List[dict], validate, cap: int) -> Tuple[List[dict], int]:
    """The items ``validate`` accepts, at most ``cap``; one bad item is dropped, not the answer."""
    kept = []
    for item in items:
        try:
            kept.append(validate(item))
        except ValueError:
            continue
    return kept[:cap], len(items) - len(kept[:cap])


def mask_strings(value, mask):
    """Every string in a model answer, masked: the model can echo a secret it was shown."""
    if isinstance(value, str):
        return mask(value)
    if isinstance(value, list):
        return [mask_strings(item, mask) for item in value]
    if isinstance(value, dict):
        return {key: mask_strings(item, mask) for key, item in value.items()}
    return value


def rank_findings(findings: List[dict]) -> List[dict]:
    order = {impact: index for index, impact in enumerate(IMPACTS)}
    return sorted(findings, key=lambda finding: order.get(finding.get('impact'), len(IMPACTS)))


def turn_conversations(runs: Iterable[dict]) -> Dict[tuple, Optional[int]]:
    """(run_id, case_id) -> the source chat, for the UI to link a citation to the chat."""
    return {(run.get('run_id'), case.get('id')): (case.get('source') or {}).get('conversation_id')
            for run in runs for case in (run.get('snapshot') or {}).get('cases') or []}
