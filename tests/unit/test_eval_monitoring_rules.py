"""Unit tests for ``utils/eval_monitoring_rules.py``: per-agent settings, the claim pool, merging the
environment's candidates with the monitored ones, and the Monitoring view's rows, tiles and trend.
The module is stdlib-only, so it is loaded by path."""
import importlib.util
import pathlib
from datetime import datetime, timedelta

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load(name, filename):
    spec = importlib.util.spec_from_file_location(name, PLUGIN_ROOT / 'utils' / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope='module')
def rules():
    return _load('eval_monitoring_rules_under_test', 'eval_monitoring_rules.py')


@pytest.fixture(scope='module')
def env(rules):
    return _load('eval_auto_rules_for_monitoring', 'eval_auto_rules.py').effective_config({})


# --- the selection -----------------------------------------------------------

def test_agent_settings_reject_unknown_keys_and_wrong_types(rules):
    assert rules.invalid_agent_settings({'mode': 'history', 'history_max_turns': 5}) == []
    assert rules.invalid_agent_settings({'mode': 'batch'}) == ['mode']
    assert rules.invalid_agent_settings({'history_max_turns': '5', 'history_window_days': True}) == [
        'history_max_turns', 'history_window_days']
    # A typo must not silently mean "inherit the environment's value".
    assert rules.invalid_agent_settings({'history_max_turn': 5}) == ['history_max_turn']
    assert rules.invalid_agent_settings(['mode']) == ['settings']


def test_agent_settings_are_clamped_to_the_environment_bounds(rules):
    assert rules.clean_agent_settings({'mode': 'hybrid', 'history_max_turns': 500, 'history_window_days': 0}) == {
        'mode': 'hybrid', 'history_max_turns': 50, 'history_window_days': 1}
    assert rules.clean_agent_settings({'mode': 'nope', 'x': 1}) == {}
    assert rules.clean_agent_settings(None) == {}


def test_the_tag_policy_needs_a_tag(rules):
    assert rules.selection_error('default', None) is None
    assert rules.selection_error('tag', 'prod') is None
    assert 'required' in rules.selection_error('tag', '  ')
    assert 'longer' in rules.selection_error('tag', 'x' * 129)
    assert 'one of' in rules.selection_error('latest', None)


def test_the_limit_counts_only_new_agents(rules):
    assert not rules.over_limit(24, 1, 25)
    assert rules.over_limit(25, 1, 25)
    assert not rules.over_limit(25, 0, 25)


def test_a_tag_picks_the_newest_tagged_version_and_pools_all_of_them(rules):
    day = datetime(2026, 12, 1)
    versions = [
        {'id': 3, 'tags': ['Prod'], 'created_at': day},
        {'id': 7, 'tags': ['prod', 'beta'], 'created_at': day + timedelta(days=2)},
        {'id': 5, 'tags': ['beta'], 'created_at': day + timedelta(days=5)},
    ]
    newest, ids = rules.pick_tagged_versions(versions, ' prod ')
    assert newest['id'] == 7 and ids == [3, 7]
    assert rules.pick_tagged_versions(versions, 'gone') == (None, [])


# --- queue and claim ---------------------------------------------------------

def test_item_settings_override_only_the_agent_keys(rules, env):
    meta = {'overrides': {'mode': 'history', 'history_max_turns': 2, 'max_concurrent_runs': 40,
                          'history_version_ids': [7, 3]}}
    merged = rules.item_settings(env, meta)
    assert merged['mode'] == 'history' and merged['history_max_turns'] == 2
    assert merged['max_concurrent_runs'] == env['max_concurrent_runs']
    # The environment minimum (3) cannot exceed the agent's lower maximum.
    assert merged['history_min_turns'] == 2
    assert merged['history_version_ids'] == [7, 3]
    assert rules.item_settings(env, None) == env


def test_item_overrides_carry_the_tagged_version_ids(rules):
    assert rules.item_overrides({'mode': 'live'}, [9, 4]) == {'mode': 'live', 'history_version_ids': [4, 9]}
    assert rules.item_overrides({'mode': 'live'}) == {'mode': 'live'}


@pytest.mark.parametrize('meta, env_mode, pool', [
    (None, 'live', 'live'),
    (None, 'history', 'history'),
    (None, 'hybrid', 'history'),
    ({'live_fallback': True}, 'hybrid', 'live'),
    ({'overrides': {'mode': 'history'}}, 'live', 'history'),
    ({'overrides': {'mode': 'live'}}, 'history', 'live'),
    ({'overrides': {'mode': 'hybrid'}}, 'live', 'history'),
    ({'overrides': {'mode': 'hybrid'}, 'live_fallback': True}, 'live', 'live'),
    # A stale fallback flag means nothing outside hybrid.
    ({'overrides': {'mode': 'history'}, 'live_fallback': True}, 'live', 'history'),
    ({'overrides': {'mode': 'bogus'}}, 'live', 'live'),
])
def test_an_item_is_claimed_into_its_own_modes_pool(rules, meta, env_mode, pool):
    assert rules.claim_pool(meta, env_mode) == pool


def test_history_modes_use_their_own_cadence(rules, env):
    assert rules.reevaluate_days('live', env) == env['reevaluate_after_days']
    assert rules.reevaluate_days('hybrid', env) == env['history_reevaluate_after_days']


def test_a_monitored_agent_replaces_the_environments_entry(rules):
    environment = [{'project_id': 1, 'application_id': 5, 'why': 'stale'},
                   {'project_id': 1, 'application_id': 6, 'why': 'new'},
                   {'project_id': 2, 'application_id': 5, 'why': 'new'}]
    monitored = [{'project_id': 1, 'application_id': 5, 'why': 'fresh', 'monitoring': True}]
    merged = rules.merge_candidates(environment, monitored)
    assert len(merged) == 3
    assert [c for c in merged if (c['project_id'], c['application_id']) == (1, 5)] == monitored


def test_an_open_job_takes_only_the_agents_it_does_not_hold(rules):
    candidates = [{'project_id': 1, 'application_id': a} for a in (5, 6)]
    assert rules.joinable(candidates, [(1, 5), (2, 6)]) == [{'project_id': 1, 'application_id': 6}]


def test_run_now_cooldown(rules):
    now = datetime(2026, 12, 7, 12, 0)
    assert rules.cooldown_left(None, now) == 0
    assert rules.cooldown_left(now - timedelta(minutes=6), now) == 0
    assert rules.cooldown_left(now - timedelta(minutes=4), now) == 60
    assert rules.cooldown_left(now - timedelta(seconds=299, microseconds=500), now) == 1


# --- the view ----------------------------------------------------------------

def test_the_trend_uses_scored_items_only(rules):
    points = [{'headline_score': 80.0, 'status': 'passed'},
              {'headline_score': None, 'status': 'not_evaluated'},
              {'headline_score': 72.5, 'status': 'warning'},
              {'headline_score': 60.0, 'status': 'failed'}]
    assert rules.trend(points) == {'points': [60.0, 72.5, 80.0], 'delta': 7.5}
    assert rules.trend(points[:1]) == {'points': [80.0], 'delta': None}
    many = [{'headline_score': float(i), 'status': 'passed'} for i in range(20)]
    assert len(rules.trend(many)['points']) == rules.TREND_POINTS


def _pick(app_id, **settings):
    return {'application_id': app_id, 'version_policy': 'default', 'version_tag': None, 'settings': settings}


def test_rows_show_never_run_agents_and_skip_deleted_ones(rules):
    agents = {5: {'name': 'H-Traffic', 'version_id': 50, 'version_name': 'base', 'owner_id': 1},
              6: {'name': 'h-quiet', 'version_id': 60, 'version_name': 'v2', 'owner_id': 2}}
    latest = {5: {'id': 9, 'status': 'passed', 'reason_code': None, 'headline_score': 81.0, 'mode': 'history',
                  'trigger': 'scheduled', 'eval_run_id': 58, 'application_version_id': 50, 'owner_id': 1,
                  'finished_at': '2026-12-06T02:50:00'}}
    rows = rules.build_rows([_pick(5, mode='history'), _pick(6, mode='live'), _pick(7)], agents, latest,
                            {6: {'state': 'pending'}}, {5: {'points': [70.0, 81.0], 'delta': 11.0}})
    # By name, case-blind; agent 7 is gone from the project.
    assert [r['application_id'] for r in rows] == [6, 5]
    quiet, traffic = rows
    assert traffic['status'] == 'passed' and traffic['eval_run_id'] == 58 and traffic['trend']['delta'] == 11.0
    assert quiet['status'] == 'not_evaluated' and quiet['reason_code'] == rules.NEVER_RUN
    assert quiet['mode'] == 'live' and quiet['configured_mode'] == 'live' and quiet['state'] == 'pending' and quiet['trend'] == {'points': [], 'delta': None}
    assert quiet['version_name'] == 'v2' and quiet['owner_id'] == 2 and quiet['evaluated_version_id'] is None
    assert traffic['version_id'] == 50 and traffic['evaluated_version_id'] == 50


def test_tiles_count_every_row(rules):
    rows = [{'status': 'passed'}, {'status': 'failed'}, {'status': 'not_evaluated'}, {'status': 'weird'}]
    assert rules.tiles(rows) == {'monitored': 4, 'passed': 1, 'warning': 0, 'failed': 1, 'not_evaluated': 2}


def test_filters(rules):
    rows = [
        {'application_id': 5, 'agent_name': 'H-Traffic', 'status': 'passed', 'reason_code': None, 'mode': 'history'},
        {'application_id': 6, 'agent_name': 'H-Quiet', 'status': 'not_evaluated', 'reason_code': 'NO_TRAFFIC',
         'mode': 'history'},
        {'application_id': 8, 'agent_name': 'H-Broken', 'status': 'not_evaluated', 'reason_code': 'AGENT_BROKEN',
         'mode': 'live'},
    ]
    ids = lambda **kw: [r['application_id'] for r in rules.filter_rows(rows, **kw)]
    assert ids(status='not_evaluated') == [6, 8]
    assert ids(status='not_evaluated', reason='NO_TRAFFIC') == [6]
    assert ids(mode='live') == [8]
    assert ids(search='traffic') == [5]
    assert ids(search='8') == [8]
    assert ids() == [5, 6, 8]
    # A never-run agent is found by the mode it is set to.
    rows.append({'application_id': 9, 'agent_name': 'H-New', 'status': 'not_evaluated', 'reason_code': 'NEVER_RUN',
                 'mode': None, 'configured_mode': 'hybrid'})
    assert ids(mode='hybrid') == [9]
