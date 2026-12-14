"""#7961 pylon_main side of run progress: ownership resolve, in-memory leases, start_task arming, phase.

Review-driven contracts (docs/task_progress/ARCH.md v4):
- unknown / foreign / finished run ids cause no side effects (no slot, no message);
- the cap counts only live runs; a dead run is pruned only after the hand-off grace (T1 -> children);
- a task of a run someone asked about starts armed; at capacity it starts unarmed, never fails;
- a > 1h pause (TaskNode pruned) is still resolvable from the stored `run` record;
- phase: TaskNode liveness wins; waiting_input from a paused child survives.
"""
import importlib.util
import json
import pathlib
import sys
import types

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load():
    tools = types.ModuleType("pylon.core.tools")
    tools.log = types.SimpleNamespace(debug=lambda *a, **k: None)
    saved = {k: sys.modules.get(k) for k in ("pylon", "pylon.core", "pylon.core.tools")}
    sys.modules.update({"pylon": types.ModuleType("pylon"), "pylon.core": types.ModuleType("pylon.core"),
                        "pylon.core.tools": tools})
    try:
        spec = importlib.util.spec_from_file_location("run_progress_core_7961", ROOT / "utils" / "run_progress.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        for key, value in saved.items():
            if value is None:
                sys.modules.pop(key, None)
            else:
                sys.modules[key] = value


rp = _load()


class FakeRedis:
    def __init__(self):
        self.kv, self.h = {}, {}

    def get(self, key):
        return self.kv.get(key)

    def set(self, key, value, ex=None):
        self.kv[key] = value

    def hgetall(self, key):
        return self.h.get(key, {})

    def hkeys(self, key):
        return list(self.h.get(key, {}))

    def _field(self, key, field):
        h = self.h.get(key, {})
        return h.get(field, h.get(field.encode() if isinstance(field, str) else field))

    def hget(self, key, field):
        return self._field(key, field)

    def hmget(self, key, fields):
        return [self._field(key, f) for f in fields]


def _state(run_id, status, project_id=3, user_id=3):
    return {"status": status, "meta": {"platform_run_id": run_id, "project_id": project_id,
                                       "user_context": {"user_id": user_id}}}


def test_resolve_from_task_state_and_liveness():
    states = [("t1", _state("R", "stopped")), ("t2", _state("R", "running")), ("x", _state("OTHER", "running"))]
    view = rp.resolve("R", states, None)
    assert (view.known, view.live, view.project_id, view.user_id) == (True, True, 3, 3)


def test_unknown_run_is_not_known():
    assert rp.resolve("NOPE", [("t", _state("R", "running"))], None).known is False


def test_long_pause_resolves_from_the_stored_run_record():
    # TaskNode pruned the paused task after 1h; the run hash still names the owner
    view = rp.resolve("R", [], {"project_id": 3, "user_id": 3, "phase": "waiting_input"})
    assert (view.known, view.live, view.project_id) == (True, False, 3)


def test_cap_counts_only_live_runs_after_the_handoff_grace():
    clock = [0.0]
    leases = rp.Leases(clock=lambda: clock[0])
    live = {"A", "B"}
    assert leases.claim("A", 3, live_runs=lambda: set(live), max_armed=2)
    assert leases.claim("B", 3, live_runs=lambda: set(live), max_armed=2)
    assert not leases.claim("C", 3, live_runs=lambda: set(live), max_armed=2)
    live.discard("A")
    # Within the grace a dead-looking run keeps its slot (T1 ended, children not started yet)
    assert not leases.claim("C", 3, live_runs=lambda: set(live), max_armed=2)
    clock[0] += rp.HANDOFF_GRACE_S
    assert leases.claim("C", 3, live_runs=lambda: set(live) | {"C"}, max_armed=2)
    assert not leases.holds("A")


def test_per_project_cap():
    leases = rp.Leases()
    every = lambda: {"A", "B", "C"}
    assert leases.claim("A", 3, live_runs=every, max_armed=10, max_per_project=1)
    assert not leases.claim("B", 3, live_runs=every, max_armed=10, max_per_project=1)
    assert leases.claim("C", 4, live_runs=every, max_armed=10, max_per_project=1)


def test_rearm_is_rate_limited():
    clock = [0.0]
    leases = rp.Leases(clock=lambda: clock[0])
    assert leases.may_rearm("R") and not leases.may_rearm("R")
    clock[0] += rp.REARM_AFTER_S
    assert leases.may_rearm("R")


def _cfg(**over):
    return {**rp.DEFAULTS, "enabled": True, **over}


def test_start_task_of_a_wanted_run_starts_armed():
    redis, leases = FakeRedis(), rp.Leases()
    leases.want("R", 3)
    call = {"meta": {"platform_run_id": "R"}, "kwargs": {}}
    rp.stamp_start_task(redis, call, leases, _cfg(), live_runs=set)
    assert call["meta"]["progress_armed"] is True and call["meta"]["progress_push_interval_s"] == rp.PUSH_INTERVAL_S == 2
    assert redis.get(rp.ARMED_KEY.format("R")) == "3" and leases.holds("R")


def test_start_task_of_an_unwanted_run_is_marked_but_does_no_redis_io():
    class NoIO(FakeRedis):
        def get(self, key):
            raise AssertionError("no Redis read on dispatch")
    redis = NoIO()
    call = {"meta": {"platform_run_id": "R"}, "kwargs": {}}
    rp.stamp_start_task(redis, call, rp.Leases(), _cfg(), live_runs=set)
    assert call["meta"]["progress_enabled"] is True and "progress_armed" not in call["meta"] and not redis.kv


def test_start_task_at_capacity_starts_unarmed_without_failing():
    redis, leases = FakeRedis(), rp.Leases()
    leases.claim("BUSY", 3, live_runs=lambda: {"BUSY"}, max_armed=1)
    leases.want("R", 3)
    call = {"meta": {"platform_run_id": "R"}, "kwargs": {}}
    rp.stamp_start_task(redis, call, leases, _cfg(max_armed=1), live_runs=lambda: {"BUSY"})
    assert "progress_armed" not in call["meta"]


def test_read_snapshot_splits_run_and_tasks():
    redis = FakeRedis()
    redis.h[rp.SNAPSHOT_KEY.format("R")] = {b"run": json.dumps({"phase": "running", "updated_at": 5}).encode(),
                                           b"T1": json.dumps({"status": "running", "updated_at": 7}).encode()}
    snap = rp.read_snapshot(redis, "R")
    assert snap["run"]["phase"] == "running" and snap["tasks"]["T1"]["status"] == "running"
    assert rp.last_update(snap) == 7


def test_phase_liveness_wins_and_paused_child_shows_waiting_input():
    live = rp.RunView("R", 3, 3, live=True, known=True)
    dead = rp.RunView("R", 3, 3, live=False, known=True)
    assert rp.phase_of(live, {"run": {"phase": "finished"}}) == "running"
    assert rp.phase_of(dead, {"run": {"phase": "finished"}}) == "finished"
    assert rp.phase_of(dead, {"tasks": {"C1": {"status": "waiting_input"}}}) == "waiting_input"
    assert rp.phase_of(dead, {}) == "unknown"


def test_settings_defaults_and_overrides():
    assert rp.settings({})["max_armed"] == 100 and rp.settings({})["enabled"] is False
    assert rp.settings({"run_progress": {"max_armed": 15}})["max_armed"] == 15


def test_a_never_armed_paused_run_reads_waiting_input_from_its_task_result():
    states = [("t1", _state("R", "stopped"))]
    view = rp.resolve("R", states, None, result_of=lambda t: {"error": None, "hitl_interrupt": {"x": 1}})
    assert view.paused and rp.phase_of(view, {}) == "waiting_input"
    done = rp.resolve("R", states, None, result_of=lambda t: {"error": None})
    assert not done.paused and rp.phase_of(done, {}) == "finished"
    failed = rp.resolve("R", states, None, result_of=lambda t: {"error": "boom"})
    assert rp.phase_of(failed, {}) == "failed"


def test_claim_reads_task_state_once_not_per_lease():
    clock, calls = [0.0], []
    leases = rp.Leases(clock=lambda: clock[0])
    for name in "ABCDE":
        leases.claim(name, 3, live_runs=lambda: set("ABCDE"), max_armed=100)
    clock[0] += rp.HANDOFF_GRACE_S

    def live():
        calls.append(1)
        return set("ABCDE")
    leases.claim("F", 3, live_runs=live, max_armed=100)
    assert len(calls) == 1


def test_wanted_expires():
    clock = [0.0]
    leases = rp.Leases(clock=lambda: clock[0])
    leases.want("R", 3)
    assert leases.wanted("R") == 3
    clock[0] += rp.LEASE_TTL_S
    assert leases.wanted("R") is None


def test_live_run_ids_single_pass():
    states = [("t1", _state("R", "running")), ("t2", _state("S", "stopped")), ("t3", _state("Q", "pending"))]
    assert rp.live_run_ids(states) == {"R", "Q"}


def test_arm_failure_reports_false_instead_of_raising():
    class Down:
        def set(self, *a, **k):
            raise ConnectionError("down")
    assert rp.try_arm(Down(), None, rp.RunView("R", 3, 3, True, True)) is False


def test_wanted_is_bounded():
    clock = [0.0]
    leases = rp.Leases(clock=lambda: clock[0])
    for i in range(rp.MAX_WANTED + 50):
        clock[0] += 1
        leases.want(f"r{i}", 3)
    assert len(leases._wanted) <= rp.MAX_WANTED and leases.wanted(f"r{rp.MAX_WANTED + 49}") == 3


def test_read_caps_tasks_keeps_root_and_skips_tombstones():
    redis = FakeRedis()
    fields = {b"run": json.dumps({"phase": "running"}).encode(), b"closed:old": b"1",
              b"ROOT": json.dumps({"role": "root", "updated_at": 1}).encode()}
    for i in range(40):
        fields[f"C{i}".encode()] = json.dumps({"role": "child", "updated_at": 100 + i}).encode()
    redis.h[rp.SNAPSHOT_KEY.format("R")] = fields
    snap = rp.read_snapshot(redis, "R")
    assert len(snap["tasks"]) == rp.MAX_TASKS_READ and "ROOT" in snap["tasks"]
    assert "closed:old" not in snap["tasks"] and "C39" in snap["tasks"] and "C0" not in snap["tasks"]
    assert snap["run"]["truncated"] is True


def test_first_wait_is_bounded_and_backs_off(monkeypatch):
    clock, sleeps = [0.0], []
    monkeypatch.setattr(rp.time, "monotonic", lambda: clock[0])

    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds
    rp.wait_for_snapshot(FakeRedis(), "R", rp.FIRST_CALL_WAIT_S, sleep=sleep)
    # The wait is a ceiling: it ends at FIRST_CALL_WAIT_S, with 100 ms -> 1 s backoff
    assert rp.FIRST_CALL_WAIT_S == 10.0 and abs(sum(sleeps) - rp.FIRST_CALL_WAIT_S) < 1e-6
    assert sleeps[:3] == [0.1, 0.2, 0.4] and max(sleeps) <= 1.0 and len(sleeps) <= 16
