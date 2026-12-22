"""The scheduled evaluation's wiring: the platform schedules that drive it, the RPCs they name, and the
seed constants the health check depends on. Read from source, so it runs without the plugin's imports."""
import ast
import pathlib
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _module_method(name):
    tree = ast.parse((PLUGIN_ROOT / "module.py").read_text())
    module_class = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Module")
    return next(node for node in module_class.body if isinstance(node, ast.FunctionDef) and node.name == name)


def _rpc_names(path):
    names = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.FunctionDef):
            for decorator in node.decorator_list:
                if (isinstance(decorator, ast.Call) and isinstance(decorator.func, ast.Attribute)
                        and decorator.func.attr == "rpc"):
                    names.update(arg.value for arg in decorator.args if isinstance(arg, ast.Constant))
    return names


def _service_constant(name):
    tree = ast.parse((PLUGIN_ROOT / "utils" / "eval_auto_service.py").read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", None) == name for t in node.targets):
            return ast.literal_eval(node.value)
    raise AssertionError(f"{name} not found")


@pytest.fixture
def platform_schedules():
    created = []
    managed = [{"name": name, "rpc_func": f"{name}_rpc", "cron": f"{index} 1 * * *", "active": index % 2 == 0}
               for index, name in enumerate(("index_scheduling", "pipeline_scheduling", "eval_auto_run",
                                             "eval_monitoring_run"))]
    namespace = {
        "build_scheduler_sync_plan": lambda config: managed,
        "Empty": type("Empty", (Exception,), {}),
        "log": types.SimpleNamespace(warning=lambda *args: None, exception=lambda *args: None),
    }
    exec(compile(ast.Module(body=[_module_method("_bootstrap_platform_schedules")], type_ignores=[]), "module.py",
                 "exec"), namespace)
    plugin = types.SimpleNamespace(
        descriptor=types.SimpleNamespace(config={}),
        context=types.SimpleNamespace(rpc_manager=types.SimpleNamespace(timeout=lambda seconds: types.SimpleNamespace(
            scheduling_create_if_not_exists=created.append))),
        _apply_scheduler_runtime_config=lambda plan=None: None,
        _release_managed_schedules=lambda: None,
    )
    namespace["_bootstrap_platform_schedules"](plugin)
    return {payload["name"]: payload for payload in created}


def test_the_run_schedule_takes_its_cadence_from_the_admin_settings(platform_schedules):
    assert platform_schedules["eval_auto_run"] == {
        "rpc_func": "eval_auto_run_rpc", "rpc_kwargs": {}, "name": "eval_auto_run",
        "cron": "2 1 * * *", "active": True, "match_handler": True,
    }


def test_the_drain_runs_every_minute_whatever_the_settings(platform_schedules):
    # It is not a managed row: turning the run off must still let an open job finish.
    assert platform_schedules["eval_auto_drain"] == {
        "rpc_func": "elitea_core_eval_auto_drain", "rpc_kwargs": {}, "name": "eval_auto_drain",
        "cron": "* * * * *", "active": True,
    }


def test_every_rpc_the_schedules_name_is_registered():
    registered = _rpc_names(PLUGIN_ROOT / "rpc" / "eval_auto.py")
    bindings = (PLUGIN_ROOT / "utils" / "scheduler_bindings.py").read_text()
    assert "elitea_core_eval_auto_tick" in bindings
    assert {"elitea_core_eval_auto_tick", "elitea_core_eval_auto_drain"} <= registered


def test_the_dashboard_rpcs_are_registered():
    assert {
        "elitea_core_eval_auto_run_now", "elitea_core_eval_auto_get_config", "elitea_core_eval_auto_set_config",
        "elitea_core_eval_auto_list", "elitea_core_eval_auto_history",
    } <= _rpc_names(PLUGIN_ROOT / "rpc" / "eval_auto.py")


def test_the_structure_checks_the_health_check_binds_are_seeded_checks(utils_path):
    import importlib.util
    spec = importlib.util.spec_from_file_location("trajectory_checks", utils_path / "evaluation_trajectory_checks.py")
    checks = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(checks)
    structure = _service_constant("STRUCTURE_CHECKS")
    assert set(structure) <= set(checks.CHECKS)
    for key in structure:
        assert checks.CHECKS[key]["scope"] == checks.STRUCTURE_SCOPE


def test_probe_and_dimension_keys_are_unique():
    probes = _service_constant("PROBES")
    assert len({key for key, _ in probes}) == len(probes)
    assert all(text.strip() for _, text in probes)
    dimensions = _service_constant("AI_DIMENSIONS")
    assert len({d["key"] for d in dimensions}) == len({d["name"] for d in dimensions}) == len(dimensions)


def test_the_run_acts_as_the_version_author_not_the_application_owner():
    # ``Application.owner_id`` holds the project id, so a run as that "user" always fails access.
    tree = ast.parse((PLUGIN_ROOT / "utils" / "eval_auto_service.py").read_text())
    candidates = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_candidates")
    owner = next(value for node in ast.walk(candidates) if isinstance(node, ast.Dict)
                 for key, value in zip(node.keys, node.values)
                 if isinstance(key, ast.Constant) and key.value == "owner_id")
    assert ast.unparse(owner) == "version['author_id']"


def _service_function(name):
    tree = ast.parse((PLUGIN_ROOT / "utils" / "eval_auto_service.py").read_text())
    return ast.unparse(next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == name))


def test_a_drain_that_died_after_claiming_does_not_hold_the_job_open():
    # A claimed item without a run is never settled; only the reclaim puts it back in the queue.
    assert "_reclaim_stale(session)" in _service_function("drain")
    reclaim = _service_function("_reclaim_stale")
    assert "eval_run_id.is_(None)" in reclaim and "STALE_CLAIM" in reclaim and "MAX_ATTEMPTS" in reclaim
    # The launching drain holds the row, so the reclaim's skip_locked passes over a slow launch.
    assert "skip_locked=True" in reclaim
    assert "with_for_update()" in _service_function("_process_claimed")


def test_opening_a_job_is_serialised():
    opening = _service_function("_open_and_queue")
    lock = opening.index("session.execute(_JOB_LOCK)")
    assert lock < opening.rindex("_open_job(session)") < opening.index("EvalAutoJob(")


def test_a_job_is_committed_with_its_items():
    # A drain closes any open job with nothing pending; a job committed before its items, or one
    # left behind by a failed listing, would be closed early or never get items.
    tick = _service_function("tick")
    assert tick.index("_enumerate(settings)") < tick.rindex("_queue_due(")
    opening = _service_function("_open_and_queue")
    after_job = opening[opening.index("EvalAutoJob("):]
    assert after_job.count("session.commit()") == 1
    assert after_job.index("session.add(_queue_item(") < after_job.index("session.commit()")
    assert "project_list" not in tick and "project_list" not in opening


def test_run_now_items_launch_outside_the_window():
    drain = _service_function("drain")
    assert "manual_only = not rules.in_window(" in drain
    assert "_claim(settings, manual_only=manual_only)" in drain
    assert "EvalAutoItem.trigger == EvalAutoTrigger.manual" in _service_function("_claim")


def test_a_run_the_pool_never_started_is_settled():
    # The run reaper only closes ``running`` runs, so a ``created`` one would hold its slot forever.
    settle = _service_function("_settle")
    assert "run.status == EvalRunStatus.created" in settle and "UNSTARTED_RUN" in settle
    assert settle.index("mark_run_unstarted(") < settle.index("_FINAL_RUN_STATUSES")


def test_only_the_versions_that_can_be_default_are_loaded():
    source = (PLUGIN_ROOT / "utils" / "eval_auto_service.py").read_text()
    assert "selectinload" not in source
    assert "ApplicationVersion.name == 'base'" in _service_function("applications_with_default")
    assert "applications_with_default(session, application_ids)" in _service_function("_default_versions")
    # The Monitoring view reads the same query rather than a copy of it
    assert "applications_with_default(session, application_ids)" in (
        PLUGIN_ROOT / "utils" / "eval_monitoring_service.py").read_text()


def test_the_back_off_reads_not_evaluated_attempts():
    attempt = _service_function("_last_attempt")
    assert "EvalAutoItem.status.in_" not in attempt and "EvalAutoItem.reason_code" in attempt
    assert "last_attempt=attempts.get(application.id)" in _service_function("_candidates")


def test_a_refused_start_closes_the_run_it_created():
    # Both modes submit their run through ``_submit``.
    assert "_submit(" in _service_function("_launch_live") and "_submit(" in _service_function("_launch_history")
    launch = _service_function("_submit")
    assert "mark_run_unstarted(item.project_id, run_id" in launch


def test_the_owner_needs_the_run_permission_and_the_folder():
    launch = _service_function("_launch")
    assert "_check_owner_rights(item.project_id, item.owner_id, item.application_id)" in launch


def test_the_generated_suite_is_found_by_its_flag_not_its_name():
    assert "trigger_config['generated']" in _service_function("_generated_suite")


def test_the_dashboard_search_escapes_its_term_and_matches_an_agent_id():
    latest = _service_function("list_latest")
    assert "rules.like_pattern(term)" in latest and "escape=" in latest
    assert "term.isdigit()" in latest and "EvalAutoItem.application_id == int(term)" in latest
    assert "EvalAutoItem.reason_code == reason" in latest


def test_the_history_reports_the_agent_total_not_the_page_size():
    history = _service_function("list_history")
    assert "total = query.count()" in history
    assert history.index("total = query.count()") < history.index(".limit(")


def test_the_platform_dataset_rpcs_are_registered():
    names = _rpc_names(PLUGIN_ROOT / "rpc" / "eval_auto.py")
    assert {"elitea_core_eval_auto_get_platform_dataset", "elitea_core_eval_auto_set_platform_probes",
            "elitea_core_eval_auto_resync_platform_dataset"} <= names


def test_an_edited_probe_list_survives_the_boot_seed():
    assert "_KEY = 'customized'" in (PLUGIN_ROOT / "utils" / "eval_auto_service.py").read_text()
    seed = _service_function("seed_platform_health_check")
    assert "[] if (dataset.meta or {}).get(CUSTOMIZED_KEY) else PROBES" in seed
    assert "CUSTOMIZED_KEY: True" in _service_function("set_platform_probes")


def test_the_resync_rewrites_only_generated_copies_and_skips_unchanged_ones():
    assert "EvalDataset.meta[GENERATED_KEY]" in _service_function("_generated_datasets")
    rewrite = _service_function("_rewrite_generated")
    assert rewrite.index("== inputs") < rewrite.index("session.delete(case)")
    resync = _service_function("resync_platform_dataset")
    assert "_rewrite_generated(session, dataset, probes)" in resync
    # No probes means a missing or inactive registry: refuse rather than empty every copy.
    assert resync.index("if not probes:") < resync.index("_active_project_ids()")


def test_history_mode_skips_the_risk_scan_but_not_the_owner_and_budget_checks():
    launch = _service_function("_launch")
    assert "check_owner_access" in launch and "closed_budget_scope" in launch
    assert "scan_schedule" not in launch and "scan_schedule" not in _service_function("_launch_history")
    assert "scan_schedule" in _service_function("_launch_live")


def test_history_needs_consent_and_hybrid_falls_back_to_live():
    history = _service_function("_launch_history")
    assert history.index("has_history_consent") < history.index("load_turns")
    assert "History evaluation not enabled for this project" in history
    assert "rules.NO_TRAFFIC" in history and "return None" in history
    assert "f'{item.job_id}:{item.application_id}'" in history
    assert "item.mode = rules.MODE_HISTORY" in history


def test_history_runs_take_their_own_slots():
    claim = _service_function("_claim")
    assert "max_concurrent_history_runs" in claim and "max_concurrent_runs" in claim
    assert "skip_locked=True" in _service_function("_claim_rows")
    assert _service_constant("LIVE_FALLBACK_KEY") == "live_fallback"
    # Waiting for a live slot does not use up an attempt.
    assert "'requeue'" in _service_function("_process_claimed")


def test_history_modes_use_their_own_cadence():
    assert "history_reevaluate_after_days" in _service_function("_candidates")


def test_the_dashboard_counts_by_mode():
    assert "EvalAutoItem.mode == mode" in _service_function("list_latest")
    assert "mode=mode" in (PLUGIN_ROOT / "rpc" / "eval_auto.py").read_text()


def test_the_consent_listing_is_registered_and_returns_no_chat_content():
    assert "elitea_core_eval_auto_history_consents" in _rpc_names(PLUGIN_ROOT / "rpc" / "eval_auto.py")
    listing = _service_function("list_history_consents")
    assert "rules.project_in_scope(project, settings)" in listing
    assert "load_turns" not in listing
    # One query on the shared index, never a read per project inside the caller's timeout.
    assert "consenting_project_ids()" in listing and "has_history_consent" not in listing


def test_a_saved_consent_updates_the_index_and_the_index_can_be_rebuilt():
    tree = ast.parse((PLUGIN_ROOT / "utils" / "eval_history_consent.py").read_text())
    functions = {node.name: ast.get_source_segment((PLUGIN_ROOT / "utils" / "eval_history_consent.py").read_text(), node)
                 for node in tree.body if isinstance(node, ast.FunctionDef)}
    save = functions["save_history_consent"]
    assert save.index("configurations_") < save.index("index_history_consent(project_id, consent)")
    assert "_read(project_id)" in functions["reindex_history_consents"]
    assert "EvalHistoryConsentIndex.consent.is_(True)" in functions["consenting_project_ids"]
    assert "reindex_eval_history_consents" in (PLUGIN_ROOT / "module.py").read_text()


def test_history_reads_text_only_for_the_sample():
    history = _service_function("_launch_history")
    assert history.index("plan_history(") < history.index("load_texts(session, plan['sample'])")
    assert "suite_id, sample," in history and "plan['sample'], application_version_id" not in history
    loader = (PLUGIN_ROOT / "utils" / "eval_auto_history_loader.py").read_text()
    load_turns = loader[loader.index("def load_turns"):loader.index("def _text_kinds")]
    assert "TextMessageItem.content" not in load_turns and "session.query(TextMessageItem)" not in loader
    assert "func.left(TextMessageItem.content, history.MAX_TURN_TEXT_CHARS + 1)" in loader


def test_the_live_slot_is_counted_under_a_lock_in_the_items_session():
    # Several hybrid fallbacks in one drain, or two drains, must not each see the same free slot.
    slot = _service_function("_live_slot_free")
    assert "object_session(item)" in slot and "_lock_live_slots(session)" in slot
    assert "_lock_live_slots(session)" in _service_function("_claim")


def test_a_history_run_that_cannot_be_built_gets_a_specific_reason():
    launch = _service_function("_launch_history")
    assert "rules.NO_TRAFFIC" in launch
    assert "except EvalRunConfigError" in launch and "rules.NO_DATASET" in launch


def test_the_back_off_knows_which_mode_ended_not_evaluated():
    assert "EvalAutoItem.mode" in _service_function("_last_attempt")


def test_history_mode_ignores_a_fallback_flag_left_by_hybrid():
    launch = _service_function("_launch")
    assert "settings['mode'] == rules.MODE_HYBRID and" in launch
    assert "LIVE_FALLBACK_KEY" in launch
    assert "history=True" in _service_function("_launch_history")


def test_enhancement_leaves_out_the_cases_the_viewer_may_not_read():
    source = (PLUGIN_ROOT / "api" / "v2" / "enhance_from_eval.py").read_text()
    filtered = source.index("without_hidden_cases(run, hidden)")
    assert source.index("fetch_run_for_enhancement") < filtered < source.index("select_gaps(")


def test_human_scores_are_redacted_for_hidden_cases():
    # A reviewer's note on a case from a private chat can quote it (#7483 D15).
    for name in ("eval_human_scores.py", "eval_results.py"):
        assert "redact_human_score" in (PLUGIN_ROOT / "api" / "v2" / name).read_text()


# --- project agent monitoring ---------------------------------------------------------------------

def test_the_monitoring_schedule_is_managed_and_on_by_default(platform_schedules):
    assert platform_schedules["eval_monitoring_run"] == {
        "rpc_func": "eval_monitoring_run_rpc", "rpc_kwargs": {}, "name": "eval_monitoring_run",
        "cron": "3 1 * * *", "active": False, "match_handler": True,
    }
    source = (PLUGIN_ROOT / "utils" / "scheduler_bindings.py").read_text()
    assert "'eval_monitoring_run': {'cron': '47 2 * * 0', 'enabled': True}" in source
    assert "'eval_monitoring_run': 'elitea_core_eval_monitoring_tick'" in source
    assert "elitea_core_eval_monitoring_tick" in _rpc_names(PLUGIN_ROOT / "rpc" / "eval_auto.py")
    bootstrap = ast.unparse(_module_method("_bootstrap_platform_schedules"))
    assert "managed['eval_monitoring_run']['active']" in bootstrap


def test_every_tick_joins_an_open_job_before_opening_one():
    # A project's Run now still running at the weekly cron must not cost the environment its turn.
    tick = _service_function("tick")
    assert "'job_running'" not in tick and "_queue_due(" in tick
    queue_due = _service_function("_queue_due")
    assert queue_due.index("_join_job(") < queue_due.index("_open_and_queue(")
    # A job opened between the two locked steps is joined, not reported as running.
    assert queue_due.rindex("_join_job(") > queue_due.index("'job_running'")
    # The environment tick evaluates monitored agents too, with the project admin's settings.
    assert "monitoring_rules.merge_candidates(environment, monitored)" in tick


def test_closing_finished_jobs_holds_the_job_lock():
    drain = _service_function("drain")
    assert drain.index("session.execute(_JOB_LOCK)") < drain.index("_close_finished_jobs(session)")


def test_joining_keeps_the_job_size_cap():
    join = _service_function("_join_job")
    assert "settings['max_agents_per_job'] - len(held)" in join and "'deferred'" in join


def test_joining_holds_the_job_lock_and_skips_agents_the_job_holds():
    join = _service_function("_join_job")
    assert join.index("session.execute(_JOB_LOCK)") < join.index("_open_job(session)") < join.index("session.add(")
    assert "monitoring_rules.joinable(candidates, held)" in join


def test_monitored_items_carry_their_source_and_settings():
    queue = _service_function("_queue_item")
    assert "meta[monitoring_rules.SOURCE_KEY] = monitoring_rules.SOURCE_MONITORING" in queue
    assert "meta[monitoring_rules.OVERRIDES_KEY] = item['overrides']" in queue


def test_monitored_agents_ignore_the_super_admin_scope_but_not_dead_projects():
    enumerate_ = _service_function("_enumerate_monitored")
    assert "project_in_scope" not in enumerate_
    assert "filter_={'create_success': True}" in enumerate_ and "if pid not in live_projects" in enumerate_
    candidates = _service_function("_monitored_candidates")
    assert "AgentTypes.pipeline.value" in candidates
    # Same acting user as the environment job: the version author.
    assert "'owner_id': version['author_id']" in candidates


def test_project_run_now_is_rate_limited_per_agent_and_joins_an_open_job():
    run_now = _service_function("run_now_project")
    assert "monitoring_rules.project_run_now_wait(" in run_now and "monitoring_rules.agent_run_now_wait(" in run_now
    assert "'cooldown'" in run_now
    assert "_queue_due(ready" in run_now
    assert "force=True" in run_now
    # The kill switch comes before anything is read or queued
    assert run_now.index("'monitoring_disabled'") < run_now.index("_enumerate_monitored(")
    # A project the Super Admin excluded says so, rather than "nothing monitored"
    assert run_now.index("'project_excluded'") < run_now.index("_enumerate_monitored(")
    # Only the named agents are read, not the whole project
    assert "application_ids=application_ids" in run_now


def test_a_version_run_is_refused_while_the_open_job_holds_the_agent():
    run_now = _service_function("run_now_project")
    assert "_held_by_open_job(" in run_now and "'agent_busy'" in run_now
    assert "monitoring_rules.version_run_wait(" in run_now
    # The answer says whether that version was queued, so the UI never promises a score that won't come
    assert "result['queued_version_id']" in run_now


def test_a_join_that_adds_nothing_says_why():
    join = _service_function("_join_job")
    assert "monitoring_rules.join_refusal(" in join and "'deferred'" in join


def test_the_environment_tick_merges_picks_only_while_monitoring_and_its_schedule_are_on():
    tick = _service_function("tick")
    assert "monitoring_merged_into_environment(settings)" in tick
    assert "'monitoring_disabled'" in tick
    merged = _service_function("monitoring_merged_into_environment")
    assert "settings['monitoring_enabled']" in merged and "monitoring_schedule_enabled()" in merged


def test_enumeration_reads_only_the_projects_with_picks_and_honours_the_deny_list():
    enumerate_ = _service_function("_enumerate_monitored")
    assert "ids_=sorted(by_project)" in enumerate_
    assert "monitoring_rules.project_may_monitor(pid, settings)" in enumerate_


def test_a_tag_pinned_item_evaluates_the_version_it_was_queued_with():
    default_version = _service_function("_default_version")
    assert "history_version_ids" in default_version and "item.application_version_id" in default_version
    loader = (PLUGIN_ROOT / "utils" / "eval_auto_history_loader.py").read_text()
    assert "settings.get('history_version_ids')" in loader


def test_the_dashboard_can_filter_by_source():
    latest = _service_function("list_latest")
    assert "source == SCOPE_MONITORING" in latest
    assert "source=source" in (PLUGIN_ROOT / "rpc" / "eval_auto.py").read_text()


def _monitoring_service_function(name):
    tree = ast.parse((PLUGIN_ROOT / "utils" / "eval_monitoring_service.py").read_text())
    return ast.unparse(next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == name))


def test_picks_of_deleted_agents_free_their_place_under_the_limit():
    add = _monitoring_service_function("add_agents")
    # Dropped where the limit is checked, under the per-project lock, before counting
    assert add.index("_SELECTION_LOCK") < add.index("gone = ") < add.index("rules.over_limit(")
    assert "session.delete(existing.pop(app_id))" in add
    # An agent named in this request is never dropped: it exists (checked above)
    assert "- set(cleaned)" in add


def test_the_view_names_owners_in_one_call_and_survives_auth_being_down():
    names = _monitoring_service_function("_owner_names")
    assert names.count("get_authors_data(") == 1 and "except Exception" in names
    assert "_owner_names([row['owner_id'] for row in rows])" in _monitoring_service_function("monitoring_view")


def test_the_agent_tags_come_from_one_join_query():
    tagged = _service_function("tagged_versions")
    assert "ApplicationVersionTagAssociation" in tagged and ".join(Tag," in tagged
    assert "tagged_versions(session, application_ids)" in _monitoring_service_function("_project_tags")


# --- Analyze with AI over monitoring ---------------------------------------------------------------

def _api_source(name):
    return (PLUGIN_ROOT / "api" / "v2" / f"{name}.py").read_text()


def test_analyze_is_project_admin_only_and_reads_monitored_agents():
    source = _api_source("analyze_monitoring")
    post = source[source.index("def post("):]
    # The history evaluation consent lets authors and project admins read private chat turns
    assert "@require_project_settings_admin" in source
    assert post.index("is_monitored(") < post.index("default_version(") < post.index("load_runs(")
    assert "load_runs(project_id, items, req.runs, user_id)" in post


def test_analyze_calls_no_llm_without_results_problems_or_turns_to_cite():
    post = _api_source("analyze_monitoring")
    post = post[post.index("def post("):]
    assert '"code": NO_RESULTS' in post
    call = post.index("call_llm_json(")
    assert post.index("NO_RESULTS") < post.index("has_problems(aggr)") < call
    # Only Not Evaluated results: no run to cite, so the reasons are the answer
    assert post.index("if not runs:") < call and "not_evaluated_diagnosis(aggr)" in post


def test_analyze_validates_each_item_and_logs_no_item_text():
    source = _api_source("analyze_monitoring")
    post = source[source.index("def post("):]
    assert "analysis.keep_valid(grounded" in post
    # No whole-response 422: one bad item is dropped, and errors with item values are never logged
    assert "ValidationError as exc:\n            log" not in post and "exc.errors()" not in post
    assert "_ITEM_MODELS = {" in source


def test_analyze_grounds_masks_and_dry_runs_every_item():
    post = _api_source("analyze_monitoring")
    post = post[post.index("def post("):]
    call = post.index("call_llm_json(")
    assert call < post.index("mask_strings(parsed, _mask)") < post.index("analysis.ground(")
    assert "_patch_applies(_Patch(fix), agent['instructions'])" in post
    assert "for field, (model, cap) in _ITEM_MODELS.items()" in post
    source = _api_source("analyze_monitoring")
    for field in ("'findings'", "'agent_fixes'", "'dataset_cases'", "'advisory'"):
        assert field in source[source.index("_ITEM_MODELS = {"):]
    # The chat a citation points at comes from the snapshot, never the model
    assert "ref['conversation_id'] = conversations.get(" in post


def test_analyze_targets_the_default_version():
    service = (PLUGIN_ROOT / "utils" / "monitoring_analysis_service.py").read_text()
    assert "application.get_default_version()" in service
    assert "fetch_evaluated_version(project_id, application_id, version.id)" in service


def test_the_result_rows_carry_the_normalised_score_and_the_judged_answer():
    utils = (PLUGIN_ROOT / "utils" / "enhancement_utils.py").read_text()
    assert "'normalized_score': row.normalized_score" in utils
    # A live run's answer is only on the result's evidence, never on the snapshot case
    assert "'evidence': row.evidence or {}" in utils


def test_run_now_can_evaluate_one_given_version_live():
    run_now = _service_function("run_now_project")
    assert "if version_id is not None:" in run_now and "_pin_version(project_id, candidates[0], version_id)" in run_now
    assert "'one_agent_for_a_version'" in run_now and "'no_such_version'" in run_now
    pin = _service_function("_pin_version")
    # Live, pinned: the launch then evaluates this version (_default_version honours the pin)
    assert "'mode': monitoring_rules.MODE_LIVE" in pin and "'history_version_ids': [version.id]" in pin
    assert "ApplicationVersion.application_id == candidate['application_id']" in pin
    assert "history_version_ids" in _service_function("_default_version")
    # A forked version has its own limits (per version, and per agent per day), not the repeat cooldown
    assert "monitoring_rules.version_run_wait(manual, candidates[0]['application_id'], version_id, now)" in run_now


def _owner_names_with(fake_authors):
    """``_owner_names`` and its cache, compiled on their own, with ``get_authors_data`` replaced."""
    import time as time_module
    import types
    tree = ast.parse((PLUGIN_ROOT / "utils" / "eval_monitoring_service.py").read_text())
    wanted = {"OWNER_NAME_TTL_SECONDS", "_OWNER_NAMES", "_owner_names"}
    body = [node for node in tree.body
            if (isinstance(node, ast.FunctionDef) and node.name in wanted)
            or (isinstance(node, (ast.Assign, ast.AnnAssign))
                and {getattr(t, "id", None) for t in ([node.target] if isinstance(node, ast.AnnAssign) else node.targets)} & wanted)]
    source = ast.unparse(ast.Module(body=body, type_ignores=[]))
    source = source.replace("from .authors import get_authors_data", "get_authors_data = FAKE")
    import typing
    namespace = {"time": time_module, "log": types.SimpleNamespace(exception=lambda *a, **k: None), "FAKE": fake_authors,
                 "Dict": typing.Dict, "Tuple": typing.Tuple, "List": typing.List, "Optional": typing.Optional}
    exec(compile(source, "eval_monitoring_service", "exec"), namespace)  # noqa: S102 -- test-only, our own file
    return namespace


def test_owner_names_are_cached_between_polls_and_refreshed_after_the_ttl():
    calls = []

    def fake(ids):
        calls.append(list(ids))
        return [{"id": uid, "name": f"user {uid}"} for uid in ids]

    ns = _owner_names_with(fake)
    assert ns["_owner_names"]([3, 4, None, 3], now=100.0) == {3: "user 3", 4: "user 4"}
    assert ns["_owner_names"]([3, 4], now=200.0) == {3: "user 3", 4: "user 4"}
    # Only the new id is asked for while the others are fresh
    ns["_owner_names"]([3, 5], now=250.0)
    assert calls == [[3, 4], [5]]
    ns["_owner_names"]([3], now=100.0 + ns["OWNER_NAME_TTL_SECONDS"] + 1)
    assert calls[-1] == [3]


def test_owner_names_fall_back_to_the_cached_ones_when_auth_is_down():
    state = {"up": True}

    def fake(ids):
        if not state["up"]:
            raise RuntimeError("auth down")
        return [{"id": uid, "name": f"user {uid}"} for uid in ids]

    ns = _owner_names_with(fake)
    ns["_owner_names"]([3], now=0.0)
    state["up"] = False
    assert ns["_owner_names"]([3, 9], now=10.0) == {3: "user 3"}
