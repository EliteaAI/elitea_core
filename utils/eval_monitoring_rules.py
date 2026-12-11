"""Decision rules of project agent monitoring, as pure functions.

A project admin picks agents to monitor, each with its own mode and sampling. The picks ride the
environment-wide scheduled evaluation (:mod:`eval_auto_rules`): a monitored agent is queued as an
ordinary item whose ``meta`` says it came from monitoring and carries the agent's settings. This
module decides what those settings are, which slot pool an item is claimed into, how the
environment's candidates and the monitored ones merge, and how the Monitoring view's rows, tiles and
trend are built.

Inputs are plain dicts and lists, never ORM rows. Stdlib only, no plugin imports.
"""

from datetime import datetime, timedelta
from typing import Dict, Iterable, List, Optional, Tuple

MODE_LIVE = 'live'
MODE_HISTORY = 'history'
MODE_HYBRID = 'hybrid'
MODES = (MODE_LIVE, MODE_HISTORY, MODE_HYBRID)

PASSED = 'passed'
WARNING = 'warning'
FAILED = 'failed'
NOT_EVALUATED = 'not_evaluated'
STATUSES = (PASSED, WARNING, FAILED, NOT_EVALUATED)

POLICY_DEFAULT = 'default'
POLICY_TAG = 'tag'
VERSION_POLICIES = (POLICY_DEFAULT, POLICY_TAG)

SOURCE_KEY = 'source'
SOURCE_MONITORING = 'monitoring'
OVERRIDES_KEY = 'overrides'
# Set on a hybrid item with no consent or traffic; mirrors eval_auto_service.LIVE_FALLBACK_KEY.
LIVE_FALLBACK_KEY = 'live_fallback'

# Shown for a monitored agent that has no finished item yet; never stored on an item.
NEVER_RUN = 'NEVER_RUN'
# Why a manual queue entry was made: an admin's Run now re-runs an agent whatever its last result.
WHY_MANUAL = 'manual'

# The per-agent settings an admin may set, and their bounds (the same as the environment's).
AGENT_SETTING_BOUNDS = {
    'history_window_days': (1, 90),
    'history_max_turns': (1, 50),
}
AGENT_SETTING_KEYS = ('mode',) + tuple(AGENT_SETTING_BOUNDS)
MAX_TAG_LENGTH = 128

TREND_POINTS = 8
RUN_NOW_COOLDOWN = timedelta(minutes=5)
# The whole project's Run now: one request per minute, however the agents are split across calls
PROJECT_RUN_NOW_COOLDOWN = timedelta(minutes=1)
# A version run (the version Analyze with AI just forked): per version, and a cap per agent per day
VERSION_RUN_COOLDOWN = timedelta(minutes=5)
VERSION_RUNS_PER_DAY = 10
# How far back the Run now limits look
RUN_NOW_WINDOW = timedelta(days=1)
WHY_VERSION = 'version'


# ----------------------------------------------------------------------------
# The selection
# ----------------------------------------------------------------------------

def invalid_agent_settings(settings) -> List[str]:
    """The keys of an admin save that are of the wrong type or not an allowed choice.

    Unknown keys are listed too: a typo must not read as "inherit the environment's value".
    """
    if not isinstance(settings, dict):
        return ['settings']
    invalid = []
    for key, value in settings.items():
        if key == 'mode':
            if value not in MODES:
                invalid.append(key)
        elif key in AGENT_SETTING_BOUNDS:
            if isinstance(value, bool) or not isinstance(value, int):
                invalid.append(key)
        else:
            invalid.append(key)
    return sorted(invalid)


def clean_agent_settings(settings) -> dict:
    """The stored per-agent settings with unknown keys dropped and numbers clamped. Never raises."""
    if not isinstance(settings, dict):
        return {}
    clean = {}
    if settings.get('mode') in MODES:
        clean['mode'] = settings['mode']
    for key, (low, high) in AGENT_SETTING_BOUNDS.items():
        value = settings.get(key)
        if isinstance(value, bool) or not isinstance(value, int):
            continue
        clean[key] = min(max(value, low), high)
    return clean


def selection_error(version_policy, version_tag) -> Optional[str]:
    """Why a version choice is not valid, or None."""
    if version_policy not in VERSION_POLICIES:
        return f'version_policy must be one of: {", ".join(VERSION_POLICIES)}'
    if version_policy == POLICY_TAG:
        if not isinstance(version_tag, str) or not version_tag.strip():
            return 'version_tag is required when version_policy is tag'
        if len(version_tag.strip()) > MAX_TAG_LENGTH:
            return f'version_tag is longer than {MAX_TAG_LENGTH} characters'
    return None


def over_limit(current: int, adding: int, limit: int) -> bool:
    return current + adding > limit


def pick_tagged_versions(versions: List[dict], tag: str) -> Tuple[Optional[dict], List[int]]:
    """``(newest, ids)`` of the versions carrying ``tag`` (``{'id', 'tags': [names], 'created_at'}``).

    The live run evaluates the newest one; history pools the chats of all of them.
    """
    wanted = (tag or '').strip().lower()
    tagged = [v for v in versions if wanted and wanted in {str(t).strip().lower() for t in v.get('tags') or []}]
    if not tagged:
        return None, []
    newest = max(tagged, key=lambda v: (v.get('created_at') or datetime.min, v['id']))
    return newest, sorted(v['id'] for v in tagged)


# ----------------------------------------------------------------------------
# Queue and claim
# ----------------------------------------------------------------------------

def item_overrides(agent_settings: dict, version_ids: Optional[List[int]] = None) -> dict:
    """What a monitored agent's queue item carries in ``meta.overrides``."""
    overrides = clean_agent_settings(agent_settings)
    if version_ids:
        overrides['history_version_ids'] = sorted(int(v) for v in version_ids)
    return overrides


def item_settings(settings: dict, meta: Optional[dict]) -> dict:
    """The environment's settings with the item's own monitoring settings over them.

    Only the per-agent keys can be overridden; caps, thresholds and the window stay the
    environment's. ``history_min_turns`` stays bounded by the (maybe lower) maximum.
    """
    overrides = clean_agent_settings((meta or {}).get(OVERRIDES_KEY))
    merged = {**settings, **overrides}
    version_ids = ((meta or {}).get(OVERRIDES_KEY) or {}).get('history_version_ids')
    if isinstance(version_ids, list) and version_ids:
        merged['history_version_ids'] = [int(v) for v in version_ids if isinstance(v, int) and not isinstance(v, bool)]
    if 'history_min_turns' in merged and 'history_max_turns' in merged:
        merged['history_min_turns'] = min(merged['history_min_turns'], merged['history_max_turns'])
    return merged


def desired_mode(meta: Optional[dict], env_mode: str) -> str:
    """The mode an item is evaluated in: its own, else the environment's."""
    mode = ((meta or {}).get(OVERRIDES_KEY) or {}).get('mode')
    return mode if mode in MODES else env_mode


def claim_pool(meta: Optional[dict], env_mode: str) -> str:
    """The slot pool (``live`` or ``history``) a pending item is claimed into.

    History needs no agent worker and has its own cap. A hybrid item tries history first and is
    claimed into a live slot only once it fell back (no consent or no traffic).
    """
    mode = desired_mode(meta, env_mode)
    if mode == MODE_LIVE:
        return MODE_LIVE
    if mode == MODE_HISTORY:
        return MODE_HISTORY
    return MODE_LIVE if (meta or {}).get(LIVE_FALLBACK_KEY) else MODE_HISTORY


def reevaluate_days(mode: str, settings: dict) -> int:
    """History changes while the version doesn't, so history modes re-score on their own cadence."""
    return settings['reevaluate_after_days'] if mode == MODE_LIVE else settings['history_reevaluate_after_days']


def merge_candidates(environment: List[dict], monitored: List[dict]) -> List[dict]:
    """One candidate per agent: a monitored agent replaces the environment's entry for it.

    The project admin's settings win over the Super Admin's for an agent both pick.
    """
    picked = {(c['project_id'], c['application_id']) for c in monitored}
    return [c for c in environment if (c['project_id'], c['application_id']) not in picked] + list(monitored)


def joinable(candidates: List[dict], in_job: Iterable[Tuple[int, int]]) -> List[dict]:
    """The candidates an open job does not hold yet (an item is unique per job and agent)."""
    held = set(in_job)
    return [c for c in candidates if (c['project_id'], c['application_id']) not in held]


def cooldown_left(last_manual_at: Optional[datetime], now: datetime,
                  cooldown: timedelta = RUN_NOW_COOLDOWN) -> int:
    """Seconds until the next Run now is allowed after one at ``last_manual_at``; 0 when it is."""
    if last_manual_at is None:
        return 0
    left = (last_manual_at + cooldown) - now
    return max(int(left.total_seconds() + 0.999), 0)


def _newest(items: Iterable[dict]) -> Optional[datetime]:
    return max((item['created_at'] for item in items), default=None)


def project_run_now_wait(manual: List[dict], now: datetime) -> int:
    """Seconds until the project's next Run now. ``manual``: its recent manual monitoring items
    (``{'application_id', 'application_version_id', 'created_at', 'why'}``)."""
    return cooldown_left(_newest(i for i in manual if i.get('why') != WHY_VERSION), now, PROJECT_RUN_NOW_COOLDOWN)


def agent_run_now_wait(manual: List[dict], application_id: int, now: datetime) -> int:
    """Seconds until the agent's next Run now; a version run does not count against it."""
    return cooldown_left(_newest(i for i in manual if i['application_id'] == application_id
                                 and i.get('why') != WHY_VERSION), now)


def version_run_wait(manual: List[dict], application_id: int, version_id: int, now: datetime) -> Tuple[int, Optional[str]]:
    """``(seconds, reason)`` until ``version_id`` of the agent may be run; ``(0, None)`` when it may.

    A version is run again after ``VERSION_RUN_COOLDOWN`` at the earliest, and an agent gets at most
    ``VERSION_RUNS_PER_DAY`` version runs a day: each one is a paid live run on its author's budget.
    """
    runs = [i for i in manual if i['application_id'] == application_id and i.get('why') == WHY_VERSION
            and i['created_at'] >= now - RUN_NOW_WINDOW]
    if len(runs) >= VERSION_RUNS_PER_DAY:
        oldest = min(i['created_at'] for i in runs)
        return cooldown_left(oldest, now, RUN_NOW_WINDOW), 'daily_limit'
    wait = cooldown_left(_newest(i for i in runs if i['application_version_id'] == version_id), now,
                         VERSION_RUN_COOLDOWN)
    return (wait, 'cooldown') if wait else (0, None)


def join_refusal(candidates: int, already: int, deferred: int) -> str:
    """Why a join added nothing: every agent was held, the job was full, or nothing was due."""
    if candidates and already == candidates:
        return 'already_in_job'
    if deferred:
        return 'job_full'
    return 'nothing_due' if not candidates else 'already_in_job'


def project_may_monitor(project_id: int, settings: dict) -> bool:
    """Whether the Super Admin lets this project's picks be evaluated.

    A pick is the project's own opt-in, so an allow list (which only says what the environment job
    covers) does not exclude it; a deny list does, since it names projects kept out on purpose.
    """
    if settings.get('project_scope_mode') == 'deny':
        return project_id not in set(settings.get('project_ids') or [])
    return True


# ----------------------------------------------------------------------------
# The Monitoring view
# ----------------------------------------------------------------------------

def trend(points: List[dict]) -> dict:
    """``{points, modes, delta, delta_mode}`` from an agent's items, newest first
    (``{'headline_score', 'status', 'mode'}``).

    Only scored items count. ``delta`` is the newest score minus the latest earlier score of the
    same mode: a live run and a history score measure different things (the agent's answers to the
    dataset, against its answers to real users), so putting one against the other says nothing
    about a change. None when there is no earlier score of that mode.
    """
    scored = [p for p in points
              if p.get('status') in (PASSED, WARNING, FAILED) and p.get('headline_score') is not None]
    scored = scored[:TREND_POINTS]
    delta = delta_mode = None
    if scored:
        newest = scored[0]
        previous = next((p for p in scored[1:] if p.get('mode') == newest.get('mode')), None)
        if previous is not None:
            delta = round(newest['headline_score'] - previous['headline_score'], 1)
            delta_mode = newest.get('mode')
    return {'points': [p['headline_score'] for p in reversed(scored)],
            'modes': [p.get('mode') for p in reversed(scored)], 'delta': delta, 'delta_mode': delta_mode}


def build_rows(selection: List[dict], agents: Dict[int, dict], latest: Dict[int, dict],
               active: Dict[int, dict], trends: Dict[int, dict]) -> List[dict]:
    """One row per monitored agent that still exists.

    ``agents``: application id → ``{name, version_id, version_name, owner_id, is_pipeline}``.
    ``latest``: application id → its newest finished item (``eval_auto_service.item_dict``).
    ``active``: application id → its pending or running item, if any.
    """
    rows = []
    for pick in selection:
        app_id = pick['application_id']
        agent = agents.get(app_id)
        if agent is None:
            continue
        last = latest.get(app_id) or {}
        settings = clean_agent_settings(pick.get('settings'))
        row = {
            'application_id': app_id,
            'agent_name': agent.get('name') or last.get('agent_name'),
            'version_policy': pick.get('version_policy') or POLICY_DEFAULT,
            'version_tag': pick.get('version_tag'),
            # The version the next evaluation runs, and the one the last result is for (they differ
            # once the default changes or a newer version gets the tag).
            'version_id': agent.get('version_id'),
            'version_name': agent.get('version_name'),
            'evaluated_version_id': last.get('application_version_id'),
            'owner_id': agent.get('owner_id') or last.get('owner_id'),
            'settings': settings,
            'status': last.get('status') or NOT_EVALUATED,
            'reason_code': last.get('reason_code') if last else NEVER_RUN,
            'reason_detail': last.get('reason_detail'),
            'headline_score': last.get('headline_score'),
            'coverage': last.get('coverage'),
            'dataset_tier': last.get('dataset_tier'),
            'history': last.get('history'),
            # The mode the last result was scored in; ``configured_mode`` is what the admin picked
            # (None: the environment's).
            'mode': last.get('mode') or settings.get('mode'),
            'configured_mode': settings.get('mode'),
            'trigger': last.get('trigger'),
            'finished_at': last.get('finished_at'),
            'eval_run_id': last.get('eval_run_id'),
            'item_id': last.get('id'),
            'state': (active.get(app_id) or {}).get('state'),
            'trend': trends.get(app_id) or {'points': [], 'modes': [], 'delta': None, 'delta_mode': None},
        }
        rows.append(row)
    return sorted(rows, key=lambda r: ((r['agent_name'] or '').lower(), r['application_id']))


def tiles(rows: List[dict]) -> dict:
    counts = {status: 0 for status in STATUSES}
    for row in rows:
        counts[row['status'] if row['status'] in counts else NOT_EVALUATED] += 1
    return {'monitored': len(rows), **counts}


def filter_rows(rows: List[dict], search: Optional[str] = None, status: Optional[str] = None,
                reason: Optional[str] = None, mode: Optional[str] = None) -> List[dict]:
    """``search`` matches the agent name, or the agent id when it is a number."""
    term = (search or '').strip().lower()
    picked = []
    for row in rows:
        if status and row['status'] != status:
            continue
        if reason and row['reason_code'] != reason:
            continue
        # Matched by the mode of its last result or the mode it is set to, so an agent that has not
        # run yet is found too.
        if mode and mode not in (row['mode'], row.get('configured_mode')):
            continue
        if term and term not in (row['agent_name'] or '').lower() and not (
                term.isdigit() and int(term) == row['application_id']):
            continue
        picked.append(row)
    return picked
