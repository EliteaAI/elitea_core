"""Platform schedules whose cadence is owned by the elitea_core admin config."""

from croniter import croniter

from pylon.core.tools import log

SCHEDULER_CONFIG_BINDINGS = {
    'index_scheduling': {
        'section': 'schedules',
        'fields': ['index_scheduling_enabled', 'index_scheduling_cron'],
    },
    'pipeline_scheduling': {
        'section': 'schedules',
        'fields': ['pipeline_scheduling_enabled', 'pipeline_scheduling_cron'],
    },
    'eval_auto_run': {
        'section': 'schedules',
        'fields': ['eval_auto_run_enabled', 'eval_auto_run_cron'],
    },
    'eval_monitoring_run': {
        'section': 'schedules',
        'fields': ['eval_monitoring_run_enabled', 'eval_monitoring_run_cron'],
    },
}


SCHEDULER_CONFIG_DEFAULTS = {
    'index_scheduling': {'cron': '* * * * *', 'enabled': True},
    'pipeline_scheduling': {'cron': '* * * * *', 'enabled': True},
    'eval_auto_run': {'cron': '17 2 * * 0', 'enabled': False},
    # On by default: a project admin who picks agents gets results without a Super Admin step.
    'eval_monitoring_run': {'cron': '47 2 * * 0', 'enabled': True},
}


# The pipeline row keeps the handler name its stored scheduler row already has, so the sync finds that
# row and creates no second one; the schedule tick registers this name beside its own
SCHEDULER_CONFIG_RPC_FUNCS = {
    'index_scheduling': 'applications_check_index_scheduling',
    'pipeline_scheduling': 'pipelines_check_scheduling',
    'eval_auto_run': 'elitea_core_eval_auto_tick',
    'eval_monitoring_run': 'elitea_core_eval_monitoring_tick',
}


def advertised_bindings(active):
    if not active:
        return {}
    return {
        name: {
            'managed_by': managed_by,
            'rpc_func': SCHEDULER_CONFIG_RPC_FUNCS[name],
        }
        for name, managed_by in SCHEDULER_CONFIG_BINDINGS.items()
    }


def _usable_cron(name, cron, default):
    if cron is None:
        return default
    if isinstance(cron, str) and croniter.is_valid(cron):
        return cron
    log.error(
        "scheduler config for %s holds an unusable cron; "
        "falling back to %r until it is corrected in Features -> Schedules",
        name, default,
    )
    return default


def _usable_flag(name, enabled, default):
    if enabled is None:
        return default
    if isinstance(enabled, bool):
        return enabled
    log.error(
        "scheduler config for %s holds a non-boolean enabled flag; "
        "falling back to %r until it is corrected in Features -> Schedules",
        name, default,
    )
    return default


def _as_mapping(name, value):
    if value is None:
        return {}
    if isinstance(value, dict):
        return value
    log.error("scheduler config for %s is not a mapping; ignoring it", name)
    return {}


def build_scheduler_sync_plan(scheduler_cfg):
    """Pair each managed schedule with the cron/active its config asks for."""
    scheduler_cfg = _as_mapping('scheduler', scheduler_cfg)
    plan = []
    for name, managed_by in SCHEDULER_CONFIG_BINDINGS.items():
        sub = _as_mapping(name, scheduler_cfg.get(name))
        defaults = SCHEDULER_CONFIG_DEFAULTS[name]
        plan.append({
            'name': name,
            'cron': _usable_cron(name, sub.get('cron'), defaults['cron']),
            'active': _usable_flag(name, sub.get('enabled'), defaults['enabled']),
            'rpc_func': SCHEDULER_CONFIG_RPC_FUNCS[name],
            'managed_by': managed_by,
        })
    return plan
