"""DB/dispatch wrapper for eval **runs** — EVAL-P1-B4 (§7#6, §14.2, §14.4).

Thin persistence + launch surface over the H5 pure core (:mod:`evaluation_run_orchestration`).
Two entry points create a ``created`` :class:`EvalRun` with a frozen snapshot — one from a stored
dataset (offline-batch, E2E-09), one from a stored conversation (on-demand, E2E-11) — plus list /
get readers and :func:`launch_run`, which submits the run to the local ``eval_runs`` task pool
where :func:`execute_run_task` drives H5's :func:`execute_run` (the API returns ``202``
immediately; the client polls status/progress).

No orchestration logic lives here (that is H5): this module only turns ORM rows into the pure dicts
:func:`build_run_snapshot` consumes, resolves the D3 version pin, and persists the result. Errors
subclass ``EvalLibraryError`` so the v2 boundary returns ``exc.http_status`` uniformly.

ORM models are imported lazily inside functions (H1/H2 precedent); this wrapper is exercised live,
not in the unit suite — its pure inputs are unit-tested in :mod:`evaluation_run_orchestration`.
"""
from typing import List, Optional

from pylon.core.tools import log

from .evaluation_library_utils import EvalLibraryError, _session
from .evaluation_suite_utils import (
    EvalSuiteNotFoundError,
    all_cases_excluded,
    effective_cases,
    excluded_case_ids,
)
from .evaluation_human_score_utils import EvalRunNotFoundError
from .run_id import PREDICT_RUN_ID_KWARGS_KEY
from .evaluation_trajectory_checks import builtin_code, builtin_key
from .evaluation_run_orchestration import (
    build_run_snapshot,
    execute_run,
    cases_from_turns,
    cases_from_history,
    without_usage_bindings,
    resolve_version_id,
    all_bindings_structure_only,
    structure_only_case,
    RUN_TIME_BUDGET_SECONDS,
    TRIGGER_OFFLINE_BATCH,
    TRIGGER_ON_DEMAND,
    TRIGGER_HISTORY,
)


class EvalRunConfigError(EvalLibraryError):
    """Run cannot be assembled: no dataset, no resolvable version pin, ambiguous pin, etc."""
    http_status = 400


class EvalRunNotCancellableError(EvalLibraryError):
    """The run already reached a terminal state, so there is nothing to stop."""
    http_status = 409

    def __init__(self, status: str):
        super().__init__(f'Run is already {status} and cannot be cancelled')
        self.status = status


# ----------------------------------------------------------------------------
# ORM row -> pure dict extractors (feed build_run_snapshot)
# ----------------------------------------------------------------------------

def _binding_dict(b) -> dict:
    """A binding row as the flat dict the snapshot expects. ``application_version_id`` is carried so
    :func:`resolve_version_id` can find the D3 pin."""
    return {
        'engine': b.engine,
        'dimension_id': b.dimension_id,
        'platform_key': b.platform_key,
        'application_version_id': b.application_version_id,
        'evidence_scope': b.evidence_scope or {},
        'weight': b.weight,
        'target': b.target,
        'target_operator': b.target_operator,
        'order_index': b.order_index,
    }


def _dimension_dict(d) -> dict:
    code, return_contract, builtin_check = d.code, d.return_contract, None
    # A built-in platform check runs the script of the deployed plugin, not the copy projected
    # when the project attached it, so an upgrade reaches the next run without a resync.
    if d.tier == 'platform':
        builtin = builtin_code(d.meta)
        if builtin:
            code, return_contract = builtin
            builtin_check = builtin_key(d.meta)
    return {
        'id': d.id, 'name': d.name, 'description': d.description,
        'scale_type': d.scale_type, 'scale_min': d.scale_min, 'scale_max': d.scale_max,
        'polarity': d.polarity, 'code': code, 'return_contract': return_contract,
        'tier': d.tier, 'builtin_check': builtin_check,
    }


def _suite_dict(suite, judge_model_override: Optional[dict] = None) -> dict:
    """Suite header for the snapshot; a run-time ``judge_model`` override (§18.7) wins over the
    suite's own default so :func:`execute_run` picks it up from the frozen snapshot."""
    return {
        'id': suite.id, 'name': suite.name,
        'judge_model': judge_model_override or suite.judge_model,
        'steps_limit': (suite.meta or {}).get('steps_limit'),
        'case_time_limit_seconds': (suite.meta or {}).get('case_time_limit_seconds'),
        'consumption_budget': (suite.meta or {}).get('consumption_budget'),
        'store_tool_outputs': (suite.meta or {}).get('store_tool_outputs'),
    }


def _case_dict(c) -> dict:
    """A dataset case as a snapshot case. ``output`` starts ``None``: the offline-batch path has no
    stored agent response, so H5 runs the pinned agent live over ``input`` (+ the case ``variables``,
    §17.1) at execute time to populate it (EVAL-H4, §14.2). ``variables`` is carried so the agent
    run can overlay them onto the version's own variables."""
    return {
        'id': c.id, 'input': c.input, 'output': None,
        'expected_output': c.expected_output, 'structure': None,
        'expected_trajectory': c.expected_trajectory,
        'time_limit_seconds': c.time_limit_seconds,
        'variables': c.variables or {},
        'order_index': c.order_index,
    }


def _load_suite_config(s, suite_id: int, *, judge_model_override: Optional[dict] = None):
    """Load a suite + its ordered bindings + the dimensions those bindings reference, all as pure
    dicts. Raises :class:`EvalSuiteNotFoundError` if the suite is gone."""
    from ..models.evaluation import EvalSuite, EvalBinding, EvalDimension

    suite = s.query(EvalSuite).filter(EvalSuite.id == suite_id).first()
    if not suite:
        raise EvalSuiteNotFoundError(suite_id)

    binding_rows = (
        s.query(EvalBinding)
        .filter(EvalBinding.suite_id == suite_id)
        .order_by(EvalBinding.order_index.asc(), EvalBinding.id.asc())
        .all()
    )
    bindings = [_binding_dict(b) for b in binding_rows]

    dim_ids = {b['dimension_id'] for b in bindings if b['dimension_id'] is not None}
    dimension_rows = s.query(EvalDimension).filter(EvalDimension.id.in_(dim_ids)).all() if dim_ids else []
    _apply_dimension_target_defaults(bindings, dimension_rows)
    dimensions = [_dimension_dict(d) for d in dimension_rows]
    return suite, bindings, dimensions


def _apply_dimension_target_defaults(bindings: List[dict], dimension_rows) -> None:
    """A binding without its own target pair runs against the dimension's current default — the same
    value the suite screen shows on the card. Without this a target set or changed on the dimension
    after it was attached never reached the run snapshot and the target check was skipped. The pair
    moves together: a half-pair can't be evaluated."""
    defaults = {d.id: d for d in dimension_rows}
    for b in bindings:
        if b['target'] is not None or b['target_operator'] is not None:
            continue
        dim = defaults.get(b['dimension_id'])
        if dim is not None and dim.default_target is not None and dim.default_target_operator is not None:
            b['target'] = dim.default_target
            b['target_operator'] = dim.default_target_operator


def _resolve_version(bindings: List[dict], override: Optional[int]) -> int:
    """D3 pin resolution with config-error framing: ambiguous pins and an unresolvable version both
    become a 400 rather than an orchestration-time failure."""
    try:
        version_id = resolve_version_id(bindings, override)
    except ValueError as exc:
        raise EvalRunConfigError(str(exc))
    if version_id is None:
        raise EvalRunConfigError(
            'no application_version_id could be resolved; pin a version on the suite bindings '
            'or pass an explicit application_version_id'
        )
    return version_id


def _assert_version_in_application(s, version_id: int, application_id: int) -> None:
    """The pinned version must belong to the suite's application (§21.6, D3). A cross-app version id
    is a caller error, so reject it at create time with a 400 — otherwise the agent loader
    (EVAL-H4) can only discover it per-case inside the background run, turning a knowable bad
    request into a finished-but-all-errored run."""
    from ..models.all import ApplicationVersion

    version = s.query(ApplicationVersion).filter(ApplicationVersion.id == version_id).first()
    if version is None:
        raise EvalRunConfigError(f'application_version_id {version_id} not found')
    if version.application_id != application_id:
        raise EvalRunConfigError(
            f'application_version_id {version_id} belongs to application '
            f'{version.application_id}, not the suite\'s application {application_id}')


# ----------------------------------------------------------------------------
# create — offline-batch (E2E-09) + on-demand (E2E-11)
# ----------------------------------------------------------------------------

def create_batch_run(
    project_id: int,
    suite_id: int,
    *,
    dataset_id: Optional[int] = None,
    application_version_id: Optional[int] = None,
    judge_model: Optional[dict] = None,
    owner_id: int,
    trigger_type: Optional[str] = None,
    meta: Optional[dict] = None,
    max_cases: Optional[int] = None,
    session=None,
):
    """Freeze a full offline-batch run over a stored dataset and persist it ``created`` (§14.2).
    ``dataset_id`` overrides the suite's own dataset; the D3 version pin is resolved from the
    bindings unless ``application_version_id`` overrides it. Every binding runs (batch is not
    reference-gated at assembly time — §17.5 gating is per-case inside H5).

    ``trigger_type`` only labels the row (the scheduled evaluation passes ``scheduled``); the
    snapshot stays an offline batch, which is what makes the agent run live over each case.
    ``max_cases`` keeps a stable sample of the dataset (``eval_auto_rules.stable_case_sample``)."""
    from ..models.evaluation import EvalRun, EvalDataset, EvalRunStatus, EvalRunTrigger
    from .eval_auto_rules import stable_case_sample

    with _session(session, project_id) as s:
        suite, bindings, dimensions = _load_suite_config(
            s, suite_id, judge_model_override=judge_model)

        ds_id = dataset_id if dataset_id is not None else suite.dataset_id
        if ds_id is None:
            if not all_bindings_structure_only(bindings):
                raise EvalRunConfigError(
                    'offline_batch run requires a dataset (suite has no dataset_id; pass dataset_id)')
            cases = [structure_only_case()]
        else:
            dataset = s.query(EvalDataset).filter(EvalDataset.id == ds_id).first()
            if not dataset:
                raise EvalRunConfigError(f'dataset {ds_id} not found')
            # Exclusions (#6350) are authored against the suite's *own* dataset, so an explicit
            # dataset_id override runs that other dataset whole rather than applying a filter
            # written for a different case set.
            excluded = excluded_case_ids(s, suite_id) if ds_id == suite.dataset_id else set()
            if all_cases_excluded(dataset.cases, excluded):
                raise EvalRunConfigError(
                    'every case of this suite\'s dataset is excluded; nothing to run')
            cases = [_case_dict(c) for c in effective_cases(dataset.cases, excluded)]
            if max_cases is not None:
                kept = set(stable_case_sample([case['id'] for case in cases], max_cases,
                                              salt=f'{project_id}:{suite.application_id}'))
                cases = [case for case in cases if case['id'] in kept]

        version_id = _resolve_version(bindings, application_version_id)
        _assert_version_in_application(s, version_id, suite.application_id)
        snapshot = build_run_snapshot(
            suite=_suite_dict(suite, judge_model),
            dimensions=dimensions,
            bindings=bindings, cases=cases,
            application_id=suite.application_id, application_version_id=version_id,
            dataset_id=ds_id, trigger_type=TRIGGER_OFFLINE_BATCH,
        )

        run = EvalRun(
            suite_id=suite_id, application_id=suite.application_id,
            application_version_id=version_id, dataset_id=ds_id,
            trigger_type=trigger_type or EvalRunTrigger.offline_batch, status=EvalRunStatus.created,
            snapshot=snapshot, progress={'done': 0, 'total': len(cases)},
            owner_id=owner_id, meta=dict(meta or {}),
        )
        s.add(run)
        s.flush()
        s.refresh(run)
        return run


def create_on_demand_run(
    project_id: int,
    suite_id: int,
    conversation_id: int,
    *,
    application_version_id: Optional[int] = None,
    judge_model: Optional[dict] = None,
    owner_id: int,
    session=None,
):
    """Freeze an on-demand run over a stored conversation's turns and persist it ``created``
    (§14.4). The case set comes from H7 turn extraction (synthetic reference-free cases). Every
    binding runs — ``expected_output`` is opportunistic (attached only when a case happens to carry
    one; see :func:`select_evidence`), and on-demand turns simply never do, so no binding is ever
    dropped for lacking a reference."""
    from ..models.evaluation import EvalRun, EvalRunStatus, EvalRunTrigger
    from .evaluation_turn_extraction import extract_conversation_turns

    with _session(session, project_id) as s:
        suite, bindings, dimensions = _load_suite_config(
            s, suite_id, judge_model_override=judge_model)

        version_id = _resolve_version(bindings, application_version_id)
        _assert_version_in_application(s, version_id, suite.application_id)

        turns = extract_conversation_turns(project_id, conversation_id, session=s)
        cases = cases_from_turns(turns)

        snapshot = build_run_snapshot(
            suite=_suite_dict(suite, judge_model),
            dimensions=dimensions,
            bindings=bindings, cases=cases,
            application_id=suite.application_id, application_version_id=version_id,
            dataset_id=None, trigger_type=TRIGGER_ON_DEMAND,
        )

        run = EvalRun(
            suite_id=suite_id, application_id=suite.application_id,
            application_version_id=version_id, dataset_id=None,
            trigger_type=EvalRunTrigger.on_demand, status=EvalRunStatus.created,
            snapshot=snapshot, progress={'done': 0, 'total': len(cases)},
            owner_id=owner_id,
            meta={'conversation_id': conversation_id},
        )
        s.add(run)
        s.flush()
        s.refresh(run)
        return run


def create_history_run(
    project_id: int,
    suite_id: int,
    turns: List[dict],
    *,
    application_version_id: Optional[int] = None,
    judge_model: Optional[dict] = None,
    owner_id: int,
    meta: Optional[dict] = None,
    session=None,
):
    """Freeze a run over sampled chat turns (``eval_auto_history.plan_history``) and persist it
    ``created``. The suite gives the bindings only: its dataset is not used, and the agent is not
    run, because each case is a turn a user already had. ``execute_run`` reads each case's
    trajectory from the chat's trace steps."""
    from ..models.evaluation import EvalRun, EvalRunStatus, EvalRunTrigger

    if not turns:
        raise EvalRunConfigError('history run requires at least one turn')
    with _session(session, project_id) as s:
        suite, bindings, dimensions = _load_suite_config(
            s, suite_id, judge_model_override=judge_model)
        bindings = without_usage_bindings(bindings)
        if not bindings:
            raise EvalRunConfigError('suite has no binding a history run can score')

        version_id = _resolve_version(bindings, application_version_id)
        _assert_version_in_application(s, version_id, suite.application_id)
        cases = cases_from_history(turns)

        snapshot = build_run_snapshot(
            suite=_suite_dict(suite, judge_model),
            dimensions=dimensions,
            bindings=bindings, cases=cases,
            application_id=suite.application_id, application_version_id=version_id,
            dataset_id=None, trigger_type=TRIGGER_HISTORY,
        )

        run = EvalRun(
            suite_id=suite_id, application_id=suite.application_id,
            application_version_id=version_id, dataset_id=None,
            trigger_type=EvalRunTrigger.history, status=EvalRunStatus.created,
            snapshot=snapshot, progress={'done': 0, 'total': len(cases)},
            owner_id=owner_id, meta=dict(meta or {}),
        )
        s.add(run)
        s.flush()
        s.refresh(run)
        return run


# ----------------------------------------------------------------------------
# read
# ----------------------------------------------------------------------------

def list_runs(
    project_id: int,
    application_id: Optional[int] = None,
    suite_id: Optional[int] = None,
    session=None,
):
    """Runs for a project, newest first, optionally filtered by agent and/or suite (screen #6)."""
    from ..models.evaluation import EvalRun

    with _session(session, project_id) as s:
        query = s.query(EvalRun)
        if application_id is not None:
            query = query.filter(EvalRun.application_id == application_id)
        if suite_id is not None:
            query = query.filter(EvalRun.suite_id == suite_id)
        return query.order_by(EvalRun.id.desc()).all()


def get_run(project_id: int, run_id: int, session=None):
    """A single run (detail + progress feed). Raises :class:`EvalRunNotFoundError` if absent."""
    from ..models.evaluation import EvalRun

    with _session(session, project_id) as s:
        run = s.query(EvalRun).filter(EvalRun.id == run_id).first()
        if not run:
            raise EvalRunNotFoundError(run_id)
        return run


def delete_run(project_id: int, run_id: int, session=None) -> None:
    """Hard-deletes a run and its results/human-scores (#6348). Does not touch the dataset, suite,
    or dimension definitions the run referenced — those FKs are ``SET NULL``/independent, while
    :class:`EvalResult` and :class:`EvalHumanScore` cascade on ``run_id`` at the DB level.

    Raises :class:`EvalRunNotFoundError` if absent.
    """
    from ..models.evaluation import EvalRun

    with _session(session, project_id) as s:
        run = s.query(EvalRun).filter(EvalRun.id == run_id).first()
        if not run:
            raise EvalRunNotFoundError(run_id)
        s.delete(run)
        s.flush()


def run_in_project(project_id: int, run_id: int) -> bool:
    """Whether ``run_id`` exists in *this* project's schema.

    Run ids are only unique within a project schema, so a caller that receives both ids from the
    client — the SIO progress room join — cannot treat membership of the claimed project as proof
    that the run belongs to it. Existence here is that proof, and it is an id-only read so the
    check costs one indexed hit.
    """
    from ..models.evaluation import EvalRun

    with _session(None, project_id) as s:
        return s.query(EvalRun.id).filter(EvalRun.id == run_id).first() is not None


def request_cancel(project_id: int, run_id: int, session=None):
    """Ask a run to stop (§14.2 cancel). Returns the updated run.

    A ``created`` run is stopped outright: it has no executing thread yet, and ``execute_run``
    claims only from ``created``, so flipping the status here also prevents a queued launch from
    ever starting. A ``running`` run is stopped *cooperatively* — the flag is committed and the
    orchestration loop picks it up at the next case boundary, because the agent call and judge
    dispatches in flight are blocking and carry their own timeouts. The status therefore stays
    ``running`` until the worker itself writes the terminal row, so a poller sees the truth rather
    than a run marked cancelled while it is demonstrably still working.
    """
    from ..models.evaluation import EvalRun, EvalRunStatus
    from datetime import datetime

    with _session(session, project_id) as s:
        run = s.query(EvalRun).filter(EvalRun.id == run_id).first()
        if not run:
            raise EvalRunNotFoundError(run_id)
        if run.status not in (EvalRunStatus.created, EvalRunStatus.running):
            raise EvalRunNotCancellableError(run.status)

        run.meta = {**(run.meta or {}), 'cancel_requested': True,
                    'cancel_requested_at': datetime.utcnow().isoformat()}
        if run.status == EvalRunStatus.created:
            run.status = EvalRunStatus.cancelled
            run.finished_at = datetime.utcnow()
        s.commit()
        s.refresh(run)
        return run


# ----------------------------------------------------------------------------
# launch — background execution on the eval task pool (202)
# ----------------------------------------------------------------------------

#: Task registered on ``module.eval_task_node`` in ``module.init()``.
EVAL_RUN_TASK_NAME = 'elitea_core_eval_run'

EVAL_RUN_POOL = 'eval_runs'


def execute_run_task(module, project_id: int, run_id: int,
                     judge_llm_settings: Optional[dict] = None, **task_kwargs) -> dict:
    """Task body: run H5's :func:`execute_run` to completion.

    ``**task_kwargs`` absorbs keys the shared dispatch seam stamps onto every payload
    (currently the platform run id) — arbiter hands the task payload over as keyword
    arguments, so a strict signature here turns any seam-level addition into a TypeError
    that fails the whole run before it starts.

    Bound to the module with ``functools.partial`` at registration so the task's own arguments stay
    plain JSON — arbiter ships them through the event node, so a live session or ORM row could not
    be passed even if we wanted to.

    ``execute_run`` opens its own DB session (``session=None``) rather than inheriting the
    request's, and dispatches sandboxed code validations through ``module.task_node``, the
    indexer-pool dispatcher. That node is a stateless client handle on the module instance, not
    something bound to the Flask request, so using it from a pool worker is safe.

    H5 fail-closes per item and marks the run ``errored`` on an orchestration-level failure, so the
    re-raise is swallowed: letting it escape would only have arbiter log a task crash for a run
    whose outcome is already recorded in the row the client is polling.
    """
    try:
        # Read off the descriptor rather than shipped in the task kwargs: it is a deployment
        # capacity setting (judge rate limit + code pool headroom), not a property of the run, so
        # the value in force must be the one the executing pylon is configured for.
        # A caller with its own capacity budget (the scheduled evaluation) may lower it per run.
        concurrency = module.descriptor.config.get('eval_case_concurrency', 1)
        if task_kwargs.get('case_concurrency'):
            concurrency = min(concurrency, int(task_kwargs['case_concurrency']))
        budget = module.descriptor.config.get(
            'eval_run_time_budget_seconds', RUN_TIME_BUDGET_SECONDS)
        # Progress push. This is the layer that has `module`, so it owns the transport and
        # `execute_run` stays pylon-free. The frame goes over the event node (Redis pub/sub)
        # rather than `module.context.sio` directly: the socket server lives only in pylon_main
        # and the watching browser may be attached to a different replica than this worker.
        def _publish(payload: dict) -> None:
            module.event_node.emit('elitea_core_eval_run_progress', payload)

        # One platform run id for the whole eval run (#6569): the id the eval seam minted
        # for this task, threaded down to every case predict and judge call so all of the
        # run's LLM/tool usage correlates to the run rather than to N unrelated ids.
        execute_run(project_id, run_id, task_node=module.task_node,
                    judge_llm_settings=judge_llm_settings,
                    case_concurrency=concurrency,
                    time_budget_seconds=budget,
                    progress_publisher=_publish,
                    platform_run_id=task_kwargs.get(PREDICT_RUN_ID_KWARGS_KEY))
        return {'ok': True, 'run_id': run_id}
    except Exception as exc:  # noqa: BLE001 - outcome already persisted by execute_run
        log.exception('Eval run %s (project %s) failed', run_id, project_id)
        return {'ok': False, 'run_id': run_id, 'error': str(exc)}


def launch_run(project_id: int, run_id: int, *, eval_task_node, user_id: int,
               judge_llm_settings: Optional[dict] = None,
               case_concurrency: Optional[int] = None) -> Optional[str]:
    """Submit the run to the eval pool. Returns the task id, or ``None`` if it was not accepted.

    Replaces a bare ``threading.Thread``: the pool's ``task_limit`` bounds how many runs execute
    concurrently, and the node is drained on graceful shutdown instead of being killed mid-case.

    ``None`` means **rejected, not queued.** ``start_task`` broadcasts a start query and returns
    ``None`` when no node answers with a free slot, so a saturated pool drops the request rather
    than holding it — the caller must therefore resolve the run itself instead of leaving a row in
    ``created`` that nothing will ever pick up. Maintenance mode is folded into the same signal by
    the gate installed in ``module.init()``.
    """
    from .exceptions import MaintenanceInProgressError

    kwargs = {'project_id': project_id, 'run_id': run_id, 'judge_llm_settings': judge_llm_settings}
    if case_concurrency:
        kwargs['case_concurrency'] = case_concurrency
    try:
        task_id = eval_task_node.start_task(
            EVAL_RUN_TASK_NAME,
            kwargs=kwargs,
            pool=EVAL_RUN_POOL,
            # user_id is who the start gate checks the member budget of
            meta={'task': EVAL_RUN_TASK_NAME, 'project_id': project_id, 'run_id': run_id,
                  'user_id': user_id},
        )
    except MaintenanceInProgressError:
        log.info('Eval run %s (project %s) not started: maintenance mode', run_id, project_id)
        return None
    if task_id is None:
        log.warning('Eval run %s (project %s) not accepted: eval pool has no free slot',
                    run_id, project_id)
    return task_id


def mark_run_unstarted(project_id: int, run_id: int, reason: str, session=None):
    """Resolve a run that was created but never accepted by the pool.

    Without this the row sits in ``created`` forever: the reaper only considers ``running`` rows
    (staleness is measured from the per-case progress heartbeat, which a run that never started
    does not have), so nothing else would ever close it out.
    """
    from ..models.evaluation import EvalRun, EvalRunStatus
    from datetime import datetime

    with _session(session, project_id) as s:
        run = s.query(EvalRun).filter(EvalRun.id == run_id).first()
        if not run:
            raise EvalRunNotFoundError(run_id)
        run.status = EvalRunStatus.errored
        run.error = reason
        run.finished_at = datetime.utcnow()
        s.commit()
        s.refresh(run)
        return run


# ----------------------------------------------------------------------------
# pre-run estimate (design Q-S6)
# ----------------------------------------------------------------------------

def suite_estimate_inputs(project_id: int, suite_id: int, *,
                          application_version_id: Optional[int] = None, session=None) -> dict:
    """What the estimate is computed from: how many cases a run would execute now, and the per-case
    usage rows of the last finished run of this suite on the same version. A version that has not
    finished a run yet falls back to the suite's last finished run on any version, so a new version
    still gets an estimate (#7311); ``history_application_version_id`` says which version it came
    from. ``history_run_id`` is None only when the suite has never finished a run."""
    from ..models.evaluation import EvalRun, EvalDataset, EvalRunStatus, EvalCaseUsage

    with _session(session, project_id) as s:
        suite, bindings, _dimensions = _load_suite_config(s, suite_id)
        version_id = _resolve_version(bindings, application_version_id)

        if suite.dataset_id is None:
            cases = 1 if all_bindings_structure_only(bindings) else 0
        else:
            dataset = s.query(EvalDataset).filter(EvalDataset.id == suite.dataset_id).first()
            cases = len(effective_cases(dataset.cases, excluded_case_ids(s, suite_id))) if dataset else 0

        finished = (
            s.query(EvalRun)
            .filter(EvalRun.suite_id == suite_id, EvalRun.status == EvalRunStatus.finished)
            .order_by(EvalRun.finished_at.desc().nullslast(), EvalRun.id.desc())
        )
        run = finished.filter(EvalRun.application_version_id == version_id).first() or finished.first()
        rows = []
        if run is not None:
            rows = [
                {'case_index': r.case_index, 'role': r.role, 'usage_state': r.usage_state,
                 'input_tokens': r.input_tokens, 'output_tokens': r.output_tokens, 'cost': r.cost}
                for r in s.query(EvalCaseUsage).filter(EvalCaseUsage.run_id == run.id).all()
            ]
        return {
            'application_version_id': version_id,
            'cases': cases,
            'history_run_id': run.id if run is not None else None,
            'history_application_version_id': run.application_version_id if run is not None else None,
            'history_finished_at': run.finished_at.isoformat() if run is not None and run.finished_at else None,
            'history_rows': rows,
        }
