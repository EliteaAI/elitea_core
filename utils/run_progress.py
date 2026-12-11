"""Run progress (#7961), pylon_main side: ownership, in-memory capacity leases, arming, snapshot read."""

import json
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, Optional

from pylon.core.tools import log  # pylint: disable=E0611,E0401

ARM_EVENT_CHANNEL = "predict_events"
ARM_EVENT_TYPE = "progress_arm"
SNAPSHOT_KEY = "run_progress:{}"
ARMED_KEY = "progress_armed:{}"
RUN_FIELD = "run"
CLOSED_PREFIX = "closed:"
# Each task field is capped at 4 KB by the worker, so one read stays under ~64 KB
MAX_TASKS_READ = 16
LEASE_TTL_S = 24 * 3600
HANDOFF_GRACE_S = 10.0
REARM_AFTER_S = 10.0
MAX_FIRST_WAIT_S = 5.0
LIVE_STATUSES = frozenset({"pending", "running"})
MAX_WANTED = 10000
RUN_ID_META_KEY = "platform_run_id"  # twin of utils.run_id.PLATFORM_RUN_ID_META_KEY; kept import-free for tests

DEFAULTS = {
    "enabled": False,
    "max_armed": 100,
    "max_armed_per_project": 0,
    "first_call_wait_s": 3,
    "push_interval_s": 2,
}


def settings(config: Optional[dict]) -> dict:
    return {**DEFAULTS, **((config or {}).get("run_progress") or {})}


class CapacityExceeded(Exception):
    pass


@dataclass
class RunView:
    run_id: str
    project_id: Optional[int]
    user_id: Optional[int]
    live: bool
    known: bool
    paused: bool = False
    ended: Optional[str] = None


def resolve(run_id: str, task_states: Iterable[tuple], stored_run: Optional[dict],
            result_of: Callable[[str], object] = lambda _task_id: None) -> RunView:
    """Owner and liveness of a run from TaskNode state (trusted meta) or its stored `run` record."""
    project_id = user_id = None
    live = found = False
    latest = None
    for task_id, state in task_states:
        meta = (state or {}).get("meta") or {}
        if str(meta.get(RUN_ID_META_KEY) or "") != str(run_id):
            continue
        found = True
        project_id = project_id or meta.get("chat_project_id") or meta.get("project_id")
        user_id = user_id or (meta.get("user_context") or {}).get("user_id")
        if (state or {}).get("status") in LIVE_STATUSES:
            live = True
        latest = task_id
    if not found and stored_run:
        project_id, user_id = stored_run.get("project_id"), stored_run.get("user_id")
    known = found or bool(stored_run)
    # A never-watched run has no stored phase; the last task's own result says how it ended
    result = result_of(latest) if (not live and latest) else None
    paused = is_paused_result(result)
    ended = None if (live or paused or not isinstance(result, dict)) else ("failed" if result.get("error") else "finished")
    return RunView(str(run_id), _int(project_id), _int(user_id), live, known, paused, ended)


def live_run_ids(task_states: Iterable[tuple]) -> set:
    """Run ids with a pending or running task, in one pass over TaskNode state."""
    return {str(((state or {}).get("meta") or {}).get(RUN_ID_META_KEY)) for _t, state in task_states
            if (state or {}).get("status") in LIVE_STATUSES and ((state or {}).get("meta") or {}).get(RUN_ID_META_KEY)}


def is_paused_result(result) -> bool:
    if not isinstance(result, dict):
        return False
    return bool(result.get("paused") or result.get("hitl_interrupt") or result.get("hitl_interrupts"))


def _int(value):
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


class Leases:
    """Armed runs, held in pylon_main memory (single replica); a restart only drops them."""

    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self._leases: Dict[str, dict] = {}
        self._rearmed: Dict[str, float] = {}
        self._wanted: Dict[str, tuple] = {}

    def want(self, run_id: str, project_id) -> None:
        with self._lock:
            now = self._clock()
            if len(self._wanted) >= MAX_WANTED:
                for key in [k for k, (_p, until) in self._wanted.items() if until <= now]:
                    del self._wanted[key]
                # Still full: drop the oldest; a dropped run only loses arming of tasks that start later
                while len(self._wanted) >= MAX_WANTED:
                    del self._wanted[min(self._wanted, key=lambda k: self._wanted[k][1])]
            self._wanted[run_id] = (project_id, now + LEASE_TTL_S)

    def wanted(self, run_id: str):
        """Project of a run someone asked about, else None; expired entries are dropped."""
        with self._lock:
            entry = self._wanted.get(run_id)
            if entry is None:
                return None
            if entry[1] <= self._clock():
                self._wanted.pop(run_id, None)
                return None
            return entry[0]

    def holds(self, run_id: str) -> bool:
        with self._lock:
            return run_id in self._leases

    def claim(self, run_id: str, project_id, *, live_runs: Callable[[], set], max_armed: int,
              max_per_project: int = 0) -> bool:
        """True if the run holds a slot after the call; dead runs past the hand-off grace are pruned first."""
        with self._lock:
            if run_id in self._leases:
                return True
            now = self._clock()
            stale = [held for held, lease in self._leases.items() if now - lease["claimed_at"] >= HANDOFF_GRACE_S]
            alive = live_runs() if stale else set()
            for held in stale:
                if held not in alive:
                    self._leases.pop(held, None)
                    self._rearmed.pop(held, None)
            if len(self._leases) >= max_armed:
                return False
            if max_per_project and sum(1 for l in self._leases.values()
                                       if l["project_id"] == project_id) >= max_per_project:
                return False
            self._leases[run_id] = {"project_id": project_id, "claimed_at": now}
            return True

    def release(self, run_id: str) -> None:
        with self._lock:
            self._leases.pop(run_id, None)
            self._rearmed.pop(run_id, None)

    def may_rearm(self, run_id: str) -> bool:
        with self._lock:
            now = self._clock()
            if now - self._rearmed.get(run_id, -REARM_AFTER_S) < REARM_AFTER_S:
                return False
            self._rearmed[run_id] = now
            return True

    def count(self) -> int:
        with self._lock:
            return len(self._leases)


def read_snapshot(redis, run_id: str) -> dict:
    """`{"run": ..., "tasks": {...}}`, at most MAX_TASKS_READ tasks (root first, then newest); empty if absent."""
    key = SNAPSHOT_KEY.format(run_id)
    try:
        names = [n.decode() if isinstance(n, bytes) else str(n) for n in (redis.hkeys(key) or [])]
        names = [n for n in names if n != RUN_FIELD and not n.startswith(CLOSED_PREFIX)]
        values = redis.hmget(key, [RUN_FIELD, *names]) if names else [redis.hget(key, RUN_FIELD)]
    except Exception as exc:  # pylint: disable=W0703
        log.debug("run_progress: read failed (%s)", type(exc).__name__)
        return {}
    run = _parse(values[0])
    parsed = {name: _parse(raw) for name, raw in zip(names, values[1:])}
    tasks = {name: value for name, value in parsed.items() if value is not None}
    truncated = len(tasks) > MAX_TASKS_READ
    if truncated:
        order = sorted(tasks, key=lambda t: (tasks[t].get("role") != "root", -(tasks[t].get("updated_at") or 0)))
        tasks = {t: tasks[t] for t in order[:MAX_TASKS_READ]}
    if truncated and run is not None:
        run = {**run, "truncated": True}
    return {"run": run, "tasks": tasks} if (run or tasks) else {}


def _parse(value):
    if value is None:
        return None
    try:
        return json.loads(value.decode() if isinstance(value, bytes) else value)
    except (TypeError, ValueError):
        return None


def last_update(snapshot: dict) -> float:
    stamps = [t.get("updated_at") or 0 for t in (snapshot.get("tasks") or {}).values()]
    stamps.append((snapshot.get("run") or {}).get("updated_at") or 0)
    return max(stamps)


def try_arm(redis, event_node, view: RunView) -> bool:
    try:
        redis.set(ARMED_KEY.format(view.run_id), str(view.project_id), ex=LEASE_TTL_S)
        event_node.emit(ARM_EVENT_CHANNEL, {"type": ARM_EVENT_TYPE, "run_id": view.run_id,
                                            "project_id": view.project_id})
        return True
    except Exception as exc:  # pylint: disable=W0703
        log.debug("run_progress: arm failed (%s)", type(exc).__name__)
        return False


def wait_for_snapshot(redis, run_id: str, timeout_s: float, sleep=time.sleep) -> dict:
    # Yields under gevent; backoff keeps a waiting first call to a handful of Redis reads
    deadline = time.monotonic() + min(max(float(timeout_s or 0), 0), MAX_FIRST_WAIT_S)
    delay = 0.1
    while True:
        snapshot = read_snapshot(redis, run_id)
        remaining = deadline - time.monotonic()
        if snapshot.get("tasks") or remaining <= 0:
            return snapshot
        sleep(min(delay, remaining))
        delay = min(delay * 2, 1.0)


def phase_of(view: RunView, snapshot: dict) -> str:
    """Liveness from TaskNode is authoritative; the worker's phase only refines it."""
    stored = (snapshot.get("run") or {}).get("phase")
    statuses = {t.get("status") for t in (snapshot.get("tasks") or {}).values()}
    if view.live:
        return "running"
    if stored in ("finished", "failed"):
        return stored
    if stored == "waiting_input" or "waiting_input" in statuses or view.paused:
        return "waiting_input"
    return stored or view.ended or "unknown"


def stamp_start_task(redis, call_kwargs: dict, leases: Leases, cfg: dict, live_runs: Callable[[], set]) -> None:
    """At the start_task seam: mark the task as progress-capable; a run someone asked about starts armed."""
    meta = call_kwargs.get("meta") if isinstance(call_kwargs.get("meta"), dict) else None
    payload = call_kwargs.get("kwargs") if isinstance(call_kwargs.get("kwargs"), dict) else {}
    run_id = (meta or {}).get(RUN_ID_META_KEY) or payload.get("_elitea_predict_run_id")
    if meta is None or not run_id:
        return
    # Without this mark the worker builds nothing: no Redis, no subscription
    meta["progress_enabled"] = True
    meta["progress_push_interval_s"] = cfg["push_interval_s"]
    project_id = leases.wanted(str(run_id))
    if project_id is None:
        return
    # The task is not in TaskNode yet; count it as live for this claim
    if not leases.claim(str(run_id), project_id, live_runs=lambda: live_runs() | {str(run_id)},
                        max_armed=int(cfg["max_armed"]), max_per_project=int(cfg["max_armed_per_project"] or 0)):
        return
    try:
        redis.set(ARMED_KEY.format(run_id), str(project_id), ex=LEASE_TTL_S)
    except Exception as exc:  # pylint: disable=W0703
        log.debug("run_progress: lease write skipped (%s)", type(exc).__name__)
        return
    meta["progress_armed"] = True


def build_client(event_node):
    """Same server and DB as the event node (and the worker); small pool, short timeouts."""
    from redis import Redis  # pylint: disable=C0415,E0401
    from redis.connection import BlockingConnectionPool  # pylint: disable=C0415,E0401
    config = dict(getattr(event_node, "redis_config", None) or {})
    if not config:
        return None
    config.update({"max_connections": 8, "timeout": 2, "socket_timeout": 2, "socket_connect_timeout": 2})
    return Redis(connection_pool=BlockingConnectionPool(**config))

