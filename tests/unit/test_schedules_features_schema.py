"""The scheduling settings live in the Features -> Schedules section and the webhook settings in Features -> Webhooks, not in Configuration -> Runtime."""
import json
import pathlib

import pytest
import yaml

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]

# card title -> keys, in the order the page shows them
CARDS = {
    'Schedule Settings': [
        'schedules_min_interval_minutes',
        'schedules_max_enabled_per_project',
        'schedules_dispatch_cap',
        'schedules_stale_run_minutes',
        'schedules_max_parallel_runs',
        'schedules_approval_wait_hours',
    ],
    'Agent Schedules': ['agent_scheduling_enabled'],
    'Pipeline Schedules': [
        'pipeline_scheduling_enabled',
        'pipeline_scheduling_cron',
    ],
    'Index Schedules': [
        'toolkit_index_scheduling_enabled',
        'toolkit_index_min_interval_minutes',
        'index_scheduling_enabled',
        'index_scheduling_cron',
    ],
    'Agent Evaluation': ['eval_auto_run_enabled', 'eval_auto_run_cron',
                         'eval_monitoring_run_enabled', 'eval_monitoring_run_cron'],
}

# the Webhooks section has one card with the same title
WEBHOOK_KEYS = [
    'schedules_webhook_max_concurrent_runs',
    'schedules_webhook_max_concurrent_runs_limit',
    'schedules_webhook_project_max_concurrent_runs',
    'schedules_webhook_max_waiting_runs',
]

# key -> path, type, default, minimum, maximum, requires_restart
MOVED = {
    'schedules_min_interval_minutes': ('scheduler.schedules.min_interval_minutes', 'integer', 5, 1, 1440, False),
    'schedules_max_enabled_per_project': ('scheduler.schedules.max_enabled_per_project', 'integer', 50, 1, 1000, False),
    'schedules_dispatch_cap': ('scheduler.schedules.dispatch_cap', 'integer', 100, 1, 10000, False),
    'schedules_stale_run_minutes': ('scheduler.schedules.stale_run_minutes', 'integer', 120, 1, 10080, False),
    'schedules_max_parallel_runs': ('scheduler.schedules.max_parallel_runs', 'integer', 100, 1, 1000, True),
    'schedules_approval_wait_hours': ('scheduler.schedules.approval_wait_hours', 'integer', 24, 1, 720, False),
    'agent_scheduling_enabled': ('scheduler.schedules.agent_scheduling_enabled', 'boolean', True, None, None, None),
    'pipeline_scheduling_enabled': ('scheduler.pipeline_scheduling.enabled', 'boolean', True, None, None, None),
    'pipeline_scheduling_cron': ('scheduler.pipeline_scheduling.cron', 'string', '* * * * *', None, None, None),
    'index_scheduling_enabled': ('scheduler.index_scheduling.enabled', 'boolean', True, None, None, None),
    'index_scheduling_cron': ('scheduler.index_scheduling.cron', 'string', '* * * * *', None, None, None),
    'eval_auto_run_enabled': ('scheduler.eval_auto_run.enabled', 'boolean', False, None, None, None),
    'eval_auto_run_cron': ('scheduler.eval_auto_run.cron', 'string', '17 2 * * 0', None, None, None),
    'eval_monitoring_run_enabled': ('scheduler.eval_monitoring_run.enabled', 'boolean', True, None, None, None),
    'eval_monitoring_run_cron': ('scheduler.eval_monitoring_run.cron', 'string', '47 2 * * 0', None, None, None),
    'schedules_webhook_max_concurrent_runs': ('scheduler.schedules.webhook_max_concurrent_runs', 'integer', 3, 1, 1000, False),
    'schedules_webhook_max_concurrent_runs_limit': ('scheduler.schedules.webhook_max_concurrent_runs_limit', 'integer', 20, 1, 1000, False),
    'schedules_webhook_project_max_concurrent_runs': ('scheduler.schedules.webhook_project_max_concurrent_runs', 'integer', 10, 1, 1000, False),
    'schedules_webhook_max_waiting_runs': ('scheduler.schedules.webhook_max_waiting_runs', 'integer', 10, 1, 1000, False),
    'toolkit_index_scheduling_enabled': ('scheduler.schedules.toolkit_index_scheduling_enabled', 'boolean', True, None, None, None),
    'toolkit_index_min_interval_minutes': ('scheduler.schedules.toolkit_index_min_interval_minutes', 'integer', 1440, 1, 1440, False),
}

CRON_SWITCHES = {
    'pipeline_scheduling_cron': 'pipeline_scheduling_enabled',
    'index_scheduling_cron': 'index_scheduling_enabled',
    'eval_auto_run_cron': 'eval_auto_run_enabled',
    'eval_monitoring_run_cron': 'eval_monitoring_run_enabled',
}


@pytest.fixture(scope='module')
def properties():
    return json.loads((PLUGIN_ROOT / 'admin_schema.json').read_text())['properties']


def _section_keys(properties, section):
    return [key for key, field in properties.items() if field.get('section') == section]


def test_the_schedules_and_webhooks_sections_hold_the_twenty_one_scheduler_settings(properties):
    schedule_keys = _section_keys(properties, 'schedules')
    webhook_keys = _section_keys(properties, 'webhooks')

    assert sorted(schedule_keys + webhook_keys) == sorted(MOVED)
    assert len(schedule_keys) == 17
    assert len(webhook_keys) == 4
    assert len(MOVED) == 21


def test_no_legacy_step_flag_is_left_in_the_config_or_the_schema(properties):
    flags = {'legacy_step_enabled', 'legacy_index_step_enabled'}
    config = yaml.safe_load((PLUGIN_ROOT / 'config.yml').read_text())

    assert flags & set(config['scheduler']['schedules']) == set()
    assert {field.get('path', '').rsplit('.', 1)[-1] for field in properties.values()} & flags == set()


def test_the_webhooks_section_lists_its_four_settings_in_order(properties):
    assert _section_keys(properties, 'webhooks') == WEBHOOK_KEYS


def test_no_webhook_setting_stays_in_the_schedules_section(properties):
    assert [key for key in _section_keys(properties, 'schedules') if key in WEBHOOK_KEYS] == []


def test_runtime_no_longer_offers_a_moved_scheduler_setting(properties):
    assert [key for key in _section_keys(properties, 'runtime') if key in MOVED] == []


def test_each_card_lists_its_keys_in_schema_order(properties):
    schema_order = _section_keys(properties, 'schedules')
    card_keys = [key for keys in CARDS.values() for key in keys]

    assert sorted(card_keys) == sorted(schema_order)
    for title, keys in CARDS.items():
        positions = [schema_order.index(key) for key in keys]
        assert positions == sorted(positions), title
    assert {title: len(keys) for title, keys in CARDS.items()} == {
        'Schedule Settings': 6, 'Agent Schedules': 1, 'Pipeline Schedules': 2,
        'Index Schedules': 4, 'Agent Evaluation': 4,
    }


@pytest.mark.parametrize('key', MOVED)
def test_a_moved_setting_keeps_its_path_default_range_and_restart_flag(properties, key):
    path, kind, default, minimum, maximum, restart = MOVED[key]
    field = properties[key]

    assert (field['path'], field['type'], field['default']) == (path, kind, default)
    assert (field.get('minimum'), field.get('maximum'), field.get('requires_restart')) == (minimum, maximum, restart)


def test_only_the_parallel_runs_limit_asks_for_a_reload(properties):
    assert [
        key for key in _section_keys(properties, 'schedules') if properties[key].get('requires_restart')
    ] == ['schedules_max_parallel_runs']
    assert [key for key in _section_keys(properties, 'webhooks') if properties[key].get('requires_restart')] == []


@pytest.mark.parametrize('cron, switch', CRON_SWITCHES.items())
def test_each_cron_stays_visible_only_when_its_switch_is_on(properties, cron, switch):
    assert properties[cron]['visible_when'] == {'field': switch, 'value': True}
    assert properties[switch]['section'] == properties[cron]['section'] == 'schedules'
