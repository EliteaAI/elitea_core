"""Run progress (#7961): module-side state and the read used by the run_progress API."""

from pylon.core.tools import log, web  # pylint: disable=E0611,E0401

from ..utils import run_progress as rp


def rp_schedule_run(project_id, run_id):
    """(actor id, phase) of the schedule run holding this platform run id; None when there is none."""
    from tools import db  # pylint: disable=C0415,E0401
    from ..utils.schedule_run_platform_id import row_phase, run_of_platform_id  # pylint: disable=C0415
    from ..utils.schedule_runs import run_actor_id  # pylint: disable=C0415
    with db.get_session(project_id) as session:
        run = run_of_platform_id(session, run_id)
        return (run_actor_id(session, run), row_phase(run.status)) if run is not None else None


class Method:  # pylint: disable=E1101,R0903
    """Lazily built Redis client (event-node config) and the in-memory leases."""

    @web.method()
    def run_progress_state(self):
        state = getattr(self, "_run_progress_state", None)
        if state is None:
            state = {"redis": rp.build_client(self.event_node), "leases": rp.Leases()}
            self._run_progress_state = state
        return state

    @web.method()
    def run_progress_settings(self):
        return rp.settings(self.descriptor.config)

    @web.method()
    def run_progress_live_runs(self):
        return rp.live_run_ids(self._run_progress_task_states())

    @web.method()
    def _run_progress_task_states(self):
        node = self.task_node
        with node.lock:
            return list(node.global_task_state.items())

    @web.method()
    def _run_progress_task_result(self, task_id):
        try:
            result = self.task_node.get_task_result(task_id)
        except Exception:  # pylint: disable=W0703
            return None
        return None if result is ... else result

    @web.method()
    def run_progress_stamp_start_task(self, call_kwargs):
        cfg = self.run_progress_settings()
        if not cfg["enabled"]:
            return
        state = self.run_progress_state()
        if state["redis"] is None:
            return
        try:
            rp.stamp_start_task(state["redis"], call_kwargs, state["leases"], cfg, self.run_progress_live_runs)
        except Exception as exc:  # pylint: disable=W0703
            log.debug("run_progress: start_task stamp skipped (%s)", type(exc).__name__)

    @web.method()
    def run_progress_dispatch_failed(self, call_kwargs):
        """The start_task seam calls this when no task started, so a refused dispatch keeps no slot."""
        meta = call_kwargs.get("meta") if isinstance(call_kwargs.get("meta"), dict) else {}
        if meta.get("progress_armed") and meta.get(rp.RUN_ID_META_KEY):
            self.run_progress_state()["leases"].release(str(meta[rp.RUN_ID_META_KEY]))

    @web.method()
    def _run_progress_from_row(self, project_id, run_id, caller_id, is_admin):
        """A schedule run TaskNode does not know (not started yet, or ended early) answers from its row (#7989)."""
        try:
            found = rp_schedule_run(int(project_id), run_id)
        except Exception:  # pylint: disable=W0703
            log.warning("run_progress: schedule run lookup failed for %s", run_id)
            return {"error": "progress_unavailable"}, 503
        if found is None or (found[0] != caller_id and not is_admin(found[0])):
            return {"error": "not_found"}, 404
        return {"run_id": str(run_id), "phase": found[1], "updated_at": None, "progress": None}, 200

    @web.method()
    def run_progress_get(self, project_id, run_id, caller_id, is_admin):
        """(body, http_status); every unknown or foreign id answers 404 with no side effects."""
        cfg = self.run_progress_settings()
        state = self.run_progress_state()
        redis = state["redis"]
        if not cfg["enabled"] or redis is None:
            return {"error": "run_progress_disabled"}, 404
        snapshot = rp.read_snapshot(redis, run_id)
        view = rp.resolve(run_id, self._run_progress_task_states(), snapshot.get("run"),
                          result_of=self._run_progress_task_result)
        if not view.known:
            return self._run_progress_from_row(project_id, run_id, caller_id, is_admin)
        if view.project_id != int(project_id):
            return {"error": "not_found"}, 404
        if view.user_id != caller_id and not is_admin(view.user_id):
            return {"error": "not_found"}, 404
        leases = state["leases"]
        leases.want(view.run_id, view.project_id)
        if view.live and not leases.holds(view.run_id):
            claimed = leases.claim(view.run_id, view.project_id, live_runs=self.run_progress_live_runs,
                                   max_armed=int(cfg["max_armed"]),
                                   max_per_project=int(cfg["max_armed_per_project"] or 0))
            if not claimed:
                return {"error": "progress_capacity_exceeded"}, 503
            if not rp.try_arm(redis, self.event_node, view):
                leases.release(view.run_id)
                return {"error": "progress_unavailable"}, 503
            snapshot = rp.wait_for_snapshot(redis, run_id, rp.FIRST_CALL_WAIT_S)
        elif view.live and not snapshot.get("tasks") and leases.may_rearm(view.run_id):
            # Recovery only for a live run that never pushed; a long silent tool call is not a missed arm
            rp.try_arm(redis, self.event_node, view)
        elif not view.live:
            leases.release(view.run_id)
        return {
            "run_id": view.run_id,
            "phase": rp.phase_of(view, snapshot),
            "updated_at": rp.last_update(snapshot) or None,
            "progress": snapshot or None,
        }, 200
