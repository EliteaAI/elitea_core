#!/usr/bin/python3
# coding=utf-8

#   Copyright 2025 EPAM Systems
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.

""" Parallel sub-agent dispatch coordination (#4993 Track 2).

When a parent agent fans out to 2+ Application sub-agents, the SDK parks (writes
child specs + returns) instead of running them in-process. The parked parent
task goes terminal (``stopped``); this module — driven from task_status_changed
— launches one durable ``indexer_agent`` child per spec, then reconciles once
every child settles by re-invoking the parent with ``parallel_reconcile``.

Hot-path discipline (the gevent hub runs this): NO LangGraph checkpoint
deserialize here, NO ORM, NO Postgres. All coordination state is Redis — the
reconcile gate is a single atomic Lua op per child terminal (SADD-done +
DECR-remaining), so the moment all children settle is detected in O(1) round
trips with no DB and no lease. See .claude/rules/arbiter.md (ephemeral results)
and the two-track plan.

Coordination state (all Redis, all TTL'd; this is transient state, not durable
history — it is deleted the instant an epoch reconciles):

  parallel_run_remaining:{parent_thread_id}:{epoch}  INT   gate counter (N→0)
  parallel_run_done:{parent_thread_id}:{epoch}       SET   settled child ids (idempotency)
  parallel_run_tasks:{parent_thread_id}:{epoch}      HASH  child_thread_id → child_task_id (stop)
  parallel_parent_task:{parent_task_id}              SET   epoch refs owned by a parked parent (stop)

plus the pre-existing Redis keys (cancel flag, reconcile-payload stash, per-child
launch stash, chat-run-stopped flag) — unchanged.

This gate is the sole source of truth for execution completion. PostgreSQL message
metadata deliberately stores a different domain: pending HITL approval cards and
late-event tombstones needed for reload/replay. Accepting a card does not settle a
child here; only its later non-paused terminal callback does.
"""

import contextlib
import json
from uuid import uuid4

from pylon.core.tools import web, log  # pylint: disable=E0401,E0611


_PARALLEL_TERMINAL_ERROR_KEYS = (
    'code', 'user_message', 'attempts', 'failure_reason', 'stop_reason',
    'partial_output_available',
)


#: The part of a paused child's result that says what it waits for
_PAUSE_KEYS = ('paused', 'pause_type', 'hitl_interrupt', 'hitl_interrupts', 'error')


def _inheriting_grant():
    # Never a reason to fail a child: without the grant module the child keeps the 401 as before
    try:
        from ..utils.stored_login_grant import inheriting  # pylint: disable=C0415
        return inheriting()
    except ImportError:
        return contextlib.nullcontext()


def _normalize_parallel_terminal_error(value):
    """Normalize a bounded error envelope before parent reconciliation."""
    if isinstance(value, dict):
        normalized = {
            key: value[key]
            for key in _PARALLEL_TERMINAL_ERROR_KEYS
            if value.get(key) is not None
        }
        message = value.get('user_message') or value.get('error')
        if message and 'user_message' not in normalized:
            normalized['user_message'] = str(message)[:1000]
    else:
        normalized = {'user_message': str(value or 'Parallel child execution failed.')[:1000]}
    normalized.setdefault('code', 'parallel_child_failed')
    normalized.setdefault('user_message', 'Parallel child execution failed.')
    return normalized


def _input_guardrail_terminal_error(error):
    """The terminal envelope for a child refused by the input guardrail, else None.

    Matched on the exception's type code, not its class, so this file stays importable
    standalone (see _user_input_preview).
    """
    if getattr(error, 'type', None) != 'input_guardrail_blocked':
        return None
    return {'code': 'input_guardrail_blocked', 'user_message': str(getattr(error, 'message', '') or '')}


def _user_input_preview(source):
    """Resolve the shared preview helper lazily; best-effort (None if unavailable).

    Kept out of module scope so this file stays importable standalone (unit tests
    load it by path with no parent package).
    """
    try:
        from ..utils.predict_utils import user_input_preview  # pylint: disable=C0415
    except ImportError:
        return None
    return user_input_preview(source)


# Redis stash TTL (seconds) for ALL coordination keys. Must outlive
# human-think-time on a child's HITL pause; a few hours is safe because the
# parent's carried token is a long-lived user/system API token. The keys are
# normally deleted on reconcile — the TTL is only a backstop against a crash
# between launch and reconcile.
_RECONCILE_PAYLOAD_TTL = 6 * 60 * 60

# Per-parent fan-out width cap (issue #5778). A single parent turn that fans out to more than this
# many parallel sub-agents is rejected at mint time with a clear error, rather than relying on the
# blunt global pool limit (agents_task_limit) and its reactive PoolSaturationError retry loop. This
# bounds K (the tier-2 fan-out width) directly at the point the fan-out is created, independent of
# the shared pool's current saturation, so one runaway tree can't starve every other tenant's chat.
# Depth-3 worst case is roughly K (durable tier-2 children) since tier-2→tier-3 runs in-process
# (Option B), so this cap on K is the primary durable-pool defense. Sized for local dev; tune per
# deployment. NOTE: unlike the global agents_task_limit (held back per team decision), this
# mint-time cap IS committable — it is the safe, targeted bound.
_MAX_PARALLEL_CHILDREN_PER_PARENT = 16

# Atomic reconcile-gate settle. KEYS[1]=done set, KEYS[2]=remaining counter,
# ARGV[1]=child_thread_id, ARGV[2]=TTL. SADD is the per-child idempotency guard:
# a duplicate terminal for the SAME child (HITL-pause `stopped` then completion
# `stopped`, or a stop_task kill) returns 0 and we bail with the -1 sentinel
# BEFORE decrementing. Two DIFFERENT children both add (1) and both DECR; DECR is
# atomic, so exactly one greenlet observes 0 and reconciles — a stronger
# single-winner than the old SETNX lease, with no separate lease round-trip.
# Returning -1 is unambiguous: remaining legitimately walks N→0 (never negative)
# because exactly N distinct children each decrement once.
_SETTLE_LUA = """
local added = redis.call('SADD', KEYS[1], ARGV[1])
redis.call('EXPIRE', KEYS[1], ARGV[2])
if added == 0 then return -1 end
return redis.call('DECR', KEYS[2])
"""


# -- Redis key builders (module-level: pure string helpers, NOT @web.method —
#    only @web.method-decorated fns bind onto the Module, and these need no
#    instance state). ------------------------------------------------------

def _k_remaining(parent_thread_id, epoch):
    return f"parallel_run_remaining:{parent_thread_id}:{epoch}"


def _k_done(parent_thread_id, epoch):
    return f"parallel_run_done:{parent_thread_id}:{epoch}"


def _k_tasks(parent_thread_id, epoch):
    return f"parallel_run_tasks:{parent_thread_id}:{epoch}"


def _k_terminal_errors(parent_thread_id, epoch):
    return f"parallel_run_errors:{parent_thread_id}:{epoch}"


def _k_parent_task(parent_task_id):
    return f"parallel_parent_task:{parent_task_id}"


def _k_dispatch_claim(parent_thread_id, epoch):
    """Long-lived launch-once tombstone for one SDK dispatch epoch."""
    return f"parallel_dispatch_claim:{parent_thread_id}:{epoch}"


def _k_reconcile_task(parent_thread_id, epoch):
    """Which task reconciled one epoch, and its children: a batch eval run waits on it (#7015)."""
    return f"parallel_reconcile_task:{parent_thread_id}:{epoch}"


def _k_parked_task(task_id):
    """Parked task -> its epoch, so a status poll can follow a park without decoding the result (#7960)."""
    return f"parallel_parked_task:{task_id}"


def _k_paused_task(task_id):
    """What a paused child waits for. Keyed by task: a resumed child gets a new task id, so nothing has to clear it."""
    return f"parallel_paused_task:{task_id}"


def _decode(value):
    return value.decode() if isinstance(value, bytes) else value


def _k_child_resume_claim(child_thread_id, interrupt_ids):
    fingerprint = json.dumps(sorted(str(item) for item in interrupt_ids), separators=(',', ':'))
    return f"parallel_child_resume_claim:{child_thread_id}:{fingerprint}"


def _epoch_ref(parent_thread_id, epoch):
    """A self-describing (parent_thread_id, epoch) set member.

    JSON (not a delimited string) so a thread_id containing ':' can never be
    mis-split — child/parent thread ids are not guaranteed colon-free.
    """
    return json.dumps({'p': parent_thread_id, 'e': epoch}, sort_keys=True)


def _parse_epoch_ref(ref):
    try:
        d = json.loads(ref)
        return d.get('p'), d.get('e')
    except Exception:  # pylint: disable=W0703
        return None, None


class Method:  # pylint: disable=E1101,R0903,W0201
    """ Parallel dispatch coordination methods (same-pylon @web.method). """

    @web.method()
    def parallel_dispatch_claim_child_resume(self, child_thread_id, interrupt_ids):
        """Atomically claim one submitted child-interrupt set.

        Socket retries and double clicks can race before the database card is
        retired. This Redis tombstone guarantees only one replay task starts.
        """
        if not child_thread_id or not interrupt_ids:
            return False
        try:
            return bool(self.get_redis_client().set(  # pylint: disable=E1101
                _k_child_resume_claim(child_thread_id, interrupt_ids),
                'claimed', nx=True, ex=60,
            ))
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] failed to claim child resume %s", child_thread_id)
            return False

    @web.method()
    def parallel_dispatch_release_child_resume(self, child_thread_id, interrupt_ids):
        """Release a claim when no resume task could be launched."""
        if not child_thread_id or not interrupt_ids:
            return
        try:
            self.get_redis_client().delete(  # pylint: disable=E1101
                _k_child_resume_claim(child_thread_id, interrupt_ids)
            )
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] failed to release child resume %s", child_thread_id)

    @web.method()
    def parallel_dispatch_launch_children(self, parent_task_id, parent_meta, parent_result):
        """Launch the children of a parked parent (see ``_parallel_launch_children``). Governed only (C-1009): the
        decisions of the parent's admission, which each child is sealed against, are read once for the whole batch."""
        if not self._parallel_governance_active():
            return self._parallel_launch_children(parent_task_id, parent_meta, parent_result)
        from ..utils.admission import parent_entries_scope  # pylint: disable=C0415
        with parent_entries_scope():
            return self._parallel_launch_children(parent_task_id, parent_meta, parent_result)

    @web.method()
    def _parallel_launch_children(self, parent_task_id, parent_meta, parent_result):
        """Launch one durable indexer_agent per parked child spec.

        Reads the parked parent's result (specs + per-child launch payloads +
        the parent's own reconcile payload), stashes the reconcile payload in
        Redis, primes the gate counter to N BEFORE any child can fire its
        terminal event, then start_task's each child with parent-linkage meta
        carrying the reconcile_epoch. Dispatch-then-compensate: a child that
        fails to launch is settled immediately (its gate slot released) so the
        gate never hangs on it.
        """
        specs = parent_result.get('parallel_dispatch') or []
        if not specs:
            return
        # Per-parent fan-out width cap (issue #5778). The parent has already parked and split into
        # specs, so we cannot silently drop back to in-process — we must honour the gate invariant
        # (exactly len(specs) settles → one reconcile). When the roster exceeds the cap we still
        # prime + reconcile, but launch NO children: every child is settled as an error via the
        # same compensation path used for pool saturation, so the reconcile re-invoke fires once
        # and the parent surfaces a clear "too many parallel sub-agents" failure instead of
        # fork-bombing the pool or hanging. Truncating to the first N would be a silent partial
        # result — worse than a clean rejection.
        _over_cap = len(specs) > _MAX_PARALLEL_CHILDREN_PER_PARENT
        if _over_cap:
            log.warning(
                "[PARALLEL] fan-out of %d children exceeds cap %d for parent_thread_id=%s — "
                "rejecting the whole batch (settling all as error)",
                len(specs), _MAX_PARALLEL_CHILDREN_PER_PARENT,
                parent_result.get('thread_id'),
            )
        parent_thread_id = parent_result.get('thread_id')
        reconcile_payload = parent_result.get('reconcile_payload') or {}
        # The reconcile ranks with the entities and kept scores of the turn it continues (#6748)
        reconcile_payload = {**reconcile_payload, **self.reconcile_offer_kwargs(parent_task_id)}
        project_id = parent_meta.get('project_id')
        parent_stream_id = parent_result.get('parent_stream_id')
        parent_message_id = parent_result.get('parent_message_id')
        # The parent's original task type (indexer_agent | indexer_predict_agent)
        # so the reconcile re-invoke targets the same runner.
        parent_task_name = parent_meta.get('task_name', 'indexer_agent')
        # The sio_event/question_id the live UI subscribed to. The browser joined
        # room_{sio_event}_{stream_id} (chat_predict) via chat_enter_room; the
        # indexer routes each emitted event to that room from task_meta['sio_event']
        # (defaulting to application_predict when absent). Children inherit BOTH so
        # their live chunks, tool chips, and HITL cards land in the SAME room the
        # parent's events do — without this a child emits into an unsubscribed
        # application_predict room and the UI sees nothing (#4993 Track 2 stall).
        parent_sio_event = parent_meta.get('sio_event')
        parent_question_id = parent_meta.get('question_id')
        # The tenant the chat lives in. chat_message_stream_end opens its DB
        # session with response_metadata['chat_project_id'] (stamped from
        # task_meta['chat_project_id']); without it the session resolves the
        # literal 'tenant' placeholder schema and the finalize INSERT throws
        # UndefinedTable, so the reconciled parent's message is never persisted
        # (stays is_streaming=true, no content/items) — the final answer + child
        # attribution vanish on reload (#4993 Track 2). user_context is carried
        # for parity with the child meta so the re-invoked run authenticates the
        # same way.
        parent_chat_project_id = parent_meta.get('chat_project_id')
        parent_user_context = parent_meta.get('user_context')

        # The SDK epoch is immutable for one parked fan-out. A repeated stopped
        # callback or a nonterminal reconcile can advertise the same roster
        # again; claim it atomically so those deliveries never launch duplicate
        # workers on the same child checkpoints.
        epoch = parent_result.get('dispatch_epoch') or uuid4().hex
        try:
            claimed = self.get_redis_client().set(  # pylint: disable=E1101
                _k_dispatch_claim(parent_thread_id, epoch),
                str(parent_task_id or 'claimed'),
                nx=True,
                ex=_RECONCILE_PAYLOAD_TTL,
            )
        except Exception:  # pylint: disable=W0703
            log.exception(
                "[PARALLEL] failed to claim dispatch parent=%s epoch=%s",
                parent_thread_id, epoch,
            )
            return
        if not claimed:
            log.info(
                "[PARALLEL] duplicate dispatch ignored parent=%s epoch=%s",
                parent_thread_id, epoch,
            )
            return

        try:
            self.get_redis_client().set(  # pylint: disable=E1101
                _k_parked_task(parent_task_id),
                json.dumps({
                    'thread_id': parent_thread_id, 'dispatch_epoch': epoch,
                    # The owner, for a status poll or a stop after arbiter has dropped the parked task
                    'project_id': project_id, 'chat_project_id': parent_chat_project_id,
                    'user_context': {'user_id': (parent_user_context or {}).get('user_id')},
                    'message_id': parent_meta.get('message_id'),
                }),
                ex=_RECONCILE_PAYLOAD_TTL,
            )
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] parked task pointer failed (parent=%s epoch=%s)", parent_thread_id, epoch)

        # Stash the self-contained reconcile re-invoke payload in Redis, keyed by
        # (parent_thread_id, epoch). parent_task_id is carried so the reconcile
        # cleanup can SREM this epoch from the parent_task set.
        self._parallel_reconcile_stash(
            parent_thread_id, epoch,
            {
                'reconcile_payload': reconcile_payload,
                'parent_task_name': parent_task_name,
                'parent_task_id': parent_task_id,
                'parent_stream_id': parent_stream_id,
                'parent_message_id': parent_message_id,
                'project_id': project_id,
                # The reconcile re-invoke synthesizes the FINAL answer and streams
                # it on the parent stream — it must emit into the SAME sio room the
                # browser joined, exactly like the children. Without these the
                # re-invoked parent defaults to application_predict (unsubscribed)
                # and the orchestrator's final answer never reaches the UI (#4993).
                'sio_event': parent_sio_event,
                'question_id': parent_question_id,
                # Tenant + auth for the reconcile run's DB finalize (see above).
                'chat_project_id': parent_chat_project_id,
                'user_context': parent_user_context,
            },
        )

        # Governed (#6946): the parked parent's admission context was completed when the parent stopped, and the children
        # and the reconcile run still run under it; keep it live (unless expired or revoked) until the epoch reconciles
        self._parallel_resume_context(project_id, reconcile_payload, [spec.get('child_payload') for spec in specs])

        # Prime the gate to the full roster BEFORE launching any child, so a
        # fast child's terminal event can never see a partial count. One
        # round-trip: SET remaining=N, register this epoch under the parent's
        # task_id (for stop fan-out), and TTL both.
        self._parallel_prime_gate(parent_thread_id, epoch, len(specs), parent_task_id)

        log.info(
            "[PARALLEL] launching %d child(ren) for parent_thread_id=%s epoch=%s",
            len(specs), parent_thread_id, epoch,
        )

        task_id_map = {}
        for i, spec in enumerate(specs):
            child_thread_id = spec.get('child_thread_id')
            child_payload = spec.get('child_payload')
            # Over-cap: launch nothing, settle every child so the gate drains to a single
            # reconcile that reports the rejection (see the _over_cap comment above).
            if _over_cap:
                self._parallel_settle_child(
                    parent_thread_id, epoch, child_thread_id,
                    terminal_error=(
                        f"Parallel fan-out exceeds the configured limit of "
                        f"{_MAX_PARALLEL_CHILDREN_PER_PARENT} children"
                    ),
                )
                continue
            if not child_payload:
                log.warning("[PARALLEL] spec %s missing child_payload; settling as error", child_thread_id)
                self._parallel_settle_child(
                    parent_thread_id, epoch, child_thread_id,
                    terminal_error="Parallel child launch payload is missing",
                )
                continue
            child_meta = {
                'task_name': 'indexer_agent',
                'project_id': project_id,
                'user_context': parent_meta.get('user_context'),
                'user_input_preview': _user_input_preview(child_payload.get('user_input')),
                'chat_project_id': parent_meta.get('chat_project_id'),
                # Route the child's live events to the SAME sio room the browser
                # joined for the parent (chat_predict / parent stream). Without
                # these the indexer defaults to application_predict and the
                # child's chunks + HITL card emit into an unsubscribed room.
                'sio_event': parent_sio_event,
                'question_id': parent_question_id,
                # Parent linkage — presence of reconcile_epoch is how
                # task_status_changed recognizes a child terminal event.
                'parent_task_id': parent_task_id,
                'parent_thread_id': parent_thread_id,
                'child_thread_id': child_thread_id,
                'child_index': spec.get('index', i),
                'sibling_ordinal': spec.get('sibling_ordinal', i + 1),
                'reconcile_epoch': epoch,
                'dispatch_id': spec.get('dispatch_id'),
                # Child identity for the indexer to stamp onto every event this
                # child emits (so the UI attributes the child's live chips +
                # HITL card to its own sub-agent accordion) and for HITL-resume
                # decision matching by tool_call_id. The display name mirrors
                # the chip parenthetical the in-process path stamps as
                # parent_agent_name (#4993 Track 2).
                'tool_call_id': spec.get('tool_call_id'),
                'parent_agent_call_id': (
                    spec.get('parent_agent_call_id') or spec.get('tool_call_id')
                ),
                'parent_agent_path': spec.get('parent_agent_path') or [],
                'subagent_name': spec.get('display_name') or spec.get('name'),
            }
            # Stash the child's launch payload + linkage meta so a HITL pause on
            # this child can be resumed (replayed with hitl_resume) without
            # re-resolving the sub-agent. Keyed by child_thread_id; TTL covers
            # human-think-time. Cleared when the epoch reconciles. The
            # stream/message ids are the parent's — a resumed child emits on the
            # same stream so its card renders in the parent conversation.
            #
            # Governed (#6946): the payload is sealed in place by start_task (credential slots instead of material), so
            # the stash is written after it, from the sealed dict, and a child the gate refused is never stashed. A
            # stash written before would hold whatever the child payload carried when it was built.
            # (a parent admitted under enforce stays sealed after a switch: its children carry its governed envelope)
            envelope = child_payload.get('envelope') if isinstance(child_payload, dict) else None
            governed = self._parallel_governance_active() or (
                isinstance(envelope, dict) and envelope.get('security_profile') == 'governed')
            if not governed:
                self._parallel_child_stash(
                    child_thread_id, child_payload, child_meta,
                    parent_stream_id, parent_message_id,
                )
            try:
                with _inheriting_grant():   # #7916: the child gets a grant of its own for the run's logins
                    child_task_id = self.task_node.start_task(  # pylint: disable=E1101
                        "indexer_agent",
                        args=[parent_stream_id, parent_message_id],
                        kwargs=child_payload,
                        pool="agents",
                        meta=child_meta,
                    )
            except Exception as e:  # pylint: disable=W0703
                guardrail_error = _input_guardrail_terminal_error(e)
                if guardrail_error is not None:
                    # Not a dispatch failure: the child's task held a value the input
                    # guardrail blocks (#6886). The parent reports it as such.
                    log.info("[PARALLEL] child %s blocked by input guardrail", child_thread_id)
                    self._parallel_settle_child(
                        parent_thread_id, epoch, child_thread_id,
                        terminal_error=guardrail_error,
                    )
                    continue
                log.exception("[PARALLEL] start_task raised for child %s", child_thread_id)
                child_task_id = None
            if governed and child_task_id is not None:
                self._parallel_child_stash(
                    child_thread_id, child_payload, child_meta,
                    parent_stream_id, parent_message_id,
                )
            # Pool saturation (start_task returns None) or a raise: settle so the
            # gate does not wait forever on an undispatched child.
            if child_task_id is None:
                log.warning("[PARALLEL] child %s not dispatched (saturation?); settling as error", child_thread_id)
                self._parallel_settle_child(
                    parent_thread_id, epoch, child_thread_id,
                    terminal_error="Parallel child could not be dispatched",
                )
            else:
                # Record the child's own arbiter task_id so a chat stop can
                # stop_task() each live child, not just the parent.
                if child_thread_id:
                    task_id_map[child_thread_id] = child_task_id

        # One batched HSET for every launched child's task_id (replaces the old
        # N separate per-child UPDATEs).
        if task_id_map:
            self._parallel_set_child_task_ids(parent_thread_id, epoch, task_id_map)

    @web.method()
    def _parallel_governance_active(self):
        """Is there an admission to look after: enforce now, or enforce earlier in this process (its runs keep their
        admission after a switch to off)."""
        return bool(getattr(getattr(self, 'governance_profile', None), 'enabled', False)
                    or getattr(self, 'governed_handlers_registered', False))

    @web.method()
    def _parallel_resume_context(self, project_id, *payloads):
        """Governed only: reopen the admission contexts the given payloads (a list of payloads, or a payload) run under."""
        if not self._parallel_governance_active():   # also after a switch to off: the children keep their parent's admission
            return
        try:
            from ..utils.admission import reopen_contexts  # pylint: disable=C0415
            flat = [item for payload in payloads for item in (payload if isinstance(payload, list) else [payload])]
            reopen_contexts(self, project_id, [
                (item.get('envelope') or {}).get('context_ref') for item in flat if isinstance(item, dict)])
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] could not reopen the admission context (project=%s)", project_id)

    @web.method()
    def _parallel_track_reconcile(self, task_id, project_id, payload):
        """Governed only: the reconcile run closes the admission context when it stops, as the parked parent did."""
        if not self._parallel_governance_active():
            return
        try:
            from ..utils.admission import track_context  # pylint: disable=C0415
            context_ref = (payload.get('envelope') or {}).get('context_ref')
            if context_ref:
                track_context(self, task_id, project_id, context_ref)
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] could not track the reconcile run's context (task=%s)", task_id)

    @web.method()
    def parallel_dispatch_on_child_terminal(self, child_meta, child_result, child_task_id=None):
        """Run the cheap reconcile gate when a parked-child task stops.

        A child that PAUSED for HITL also fires `stopped` but carries
        hitl_interrupt in its result — it is still open, so do NOT settle it and
        do NOT open the gate (the user will approve, the child resumes, and fires
        `stopped` again as completed). Only a completed/errored child settles.
        """
        parent_thread_id = child_meta.get('parent_thread_id')
        epoch = child_meta.get('reconcile_epoch')
        child_thread_id = child_meta.get('child_thread_id')
        if not (parent_thread_id and epoch and child_thread_id):
            return

        # Chat stopped mid fan-out: the stop_task kill makes each child fire a
        # terminal `stopped`. Refuse to advance the gate so the parent is never
        # re-invoked with a final answer for a chat the user cancelled (#4993).
        if self._parallel_epoch_cancelled(parent_thread_id, epoch):
            log.info("[PARALLEL] child %s terminal but epoch cancelled; gate not advanced", child_thread_id)
            return

        # HITL-paused child: still open, not terminal.
        if isinstance(child_result, dict) and (
            child_result.get('hitl_interrupt')
            or child_result.get('hitl_interrupts')
            or child_result.get('paused')
        ):
            log.info("[PARALLEL] child %s paused for HITL; gate not advanced", child_thread_id)
            self._parallel_record_pause(child_task_id, child_result)
            return

        terminal_error = None
        if isinstance(child_result, dict):
            terminal_error = child_result.get('parallel_terminal_error') or child_result.get('error')
        self._parallel_settle_child(
            parent_thread_id, epoch, child_thread_id,
            terminal_error=terminal_error,
        )

    # -- Reconcile gate (atomic Redis, no DB, no lease) -----------------------

    @web.method()
    def _parallel_prime_gate(self, parent_thread_id, epoch, n_children, parent_task_id):
        """Prime the gate counter to N and register the epoch for stop fan-out.

        One round-trip via a pipeline: SET remaining=N (TTL), add this epoch to
        the parent_task set (TTL) so a chat stop can find it. Called once per
        fan-out before any child launches, so the roster is complete before any
        terminal event can fire.
        """
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            pipe = client.pipeline(transaction=False)
            pipe.set(_k_remaining(parent_thread_id, epoch), int(n_children), ex=_RECONCILE_PAYLOAD_TTL)
            if parent_task_id:
                pipe.sadd(_k_parent_task(parent_task_id), _epoch_ref(parent_thread_id, epoch))
                pipe.expire(_k_parent_task(parent_task_id), _RECONCILE_PAYLOAD_TTL)
            pipe.execute()
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] prime gate failed (parent=%s epoch=%s)", parent_thread_id, epoch)

    @web.method()
    def _parallel_settle_child(
        self, parent_thread_id, epoch, child_thread_id, terminal_error=None,
    ):
        """Atomically settle one child; reconcile iff it was the last.

        Single Lua round-trip (SADD-done idempotency + DECR-remaining). The
        greenlet whose DECR returns 0 is the unique winner and re-invokes the
        parent. A duplicate terminal for the same child returns -1 and is a
        no-op. No lease, no DB.
        """
        if not (parent_thread_id and epoch and child_thread_id):
            return
        if terminal_error:
            try:
                client = self.get_redis_client()  # pylint: disable=E1101
                pipe = client.pipeline(transaction=False)
                pipe.hset(
                    _k_terminal_errors(parent_thread_id, epoch),
                    child_thread_id,
                    json.dumps(_normalize_parallel_terminal_error(terminal_error)),
                )
                pipe.expire(
                    _k_terminal_errors(parent_thread_id, epoch),
                    _RECONCILE_PAYLOAD_TTL,
                )
                pipe.execute()
            except Exception:  # pylint: disable=W0703
                log.exception(
                    "[PARALLEL] failed to record child terminal error (%s)",
                    child_thread_id,
                )
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            remaining = client.eval(
                _SETTLE_LUA, 2,
                _k_done(parent_thread_id, epoch),
                _k_remaining(parent_thread_id, epoch),
                child_thread_id, _RECONCILE_PAYLOAD_TTL,
            )
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] settle child failed (%s)", child_thread_id)
            return
        try:
            remaining = int(remaining)
        except (TypeError, ValueError):
            return
        if remaining == -1:
            # Duplicate terminal for an already-settled child — ignore.
            return
        if remaining <= 0:
            self._parallel_reinvoke_parent(parent_thread_id, epoch)

    @web.method()
    def _parallel_set_child_task_ids(self, parent_thread_id, epoch, task_id_map):
        """Record launched children's arbiter task_ids in one HSET (for stop)."""
        if not task_id_map:
            return
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            pipe = client.pipeline(transaction=False)
            pipe.hset(_k_tasks(parent_thread_id, epoch), mapping=dict(task_id_map))
            pipe.expire(_k_tasks(parent_thread_id, epoch), _RECONCILE_PAYLOAD_TTL)
            # A resumed child becomes message_group.task_id. Register every current child task as
            # an alias owner of the epoch so Stop can still discover and cancel ALL siblings.
            epoch_ref = _epoch_ref(parent_thread_id, epoch)
            for task_id in task_id_map.values():
                pipe.sadd(_k_parent_task(task_id), epoch_ref)
                pipe.expire(_k_parent_task(task_id), _RECONCILE_PAYLOAD_TTL)
            pipe.execute()
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] set child task ids failed (parent=%s epoch=%s)", parent_thread_id, epoch)

    @web.method()
    def _parallel_epoch_cleanup(self, parent_thread_id, epoch, parent_task_id=None):
        """Delete an epoch's coordination keys (consumed on reconcile)."""
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            pipe = client.pipeline(transaction=False)
            pipe.delete(
                _k_remaining(parent_thread_id, epoch),
                _k_done(parent_thread_id, epoch),
                _k_tasks(parent_thread_id, epoch),
                _k_terminal_errors(parent_thread_id, epoch),
            )
            if parent_task_id:
                pipe.srem(_k_parent_task(parent_task_id), _epoch_ref(parent_thread_id, epoch))
            pipe.execute()
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] epoch cleanup failed (parent=%s epoch=%s)", parent_thread_id, epoch)

    # -- Re-invoke ------------------------------------------------------------

    @web.method()
    def _parallel_reinvoke_parent(self, parent_thread_id, epoch):
        """Re-invoke the parked parent as a FRESH task with parallel_reconcile.

        Reads the stashed self-contained payload, stamps the epoch, and
        start_task's the same parent task type on the same stream/message. Heavy
        assembly (reading each child's checkpoint, building ToolMessages) happens
        inside that fork-pool invocation — never here on the hub. Coordination
        keys are then deleted; the epoch is done.
        """
        stash = self._parallel_reconcile_unstash(parent_thread_id, epoch)
        if not stash:
            log.warning("[PARALLEL] no reconcile stash for parent=%s epoch=%s", parent_thread_id, epoch)
            self._parallel_epoch_cleanup(parent_thread_id, epoch)
            return

        parent_task_id = stash.get('parent_task_id')
        payload = dict(stash.get('reconcile_payload') or {})
        payload['parallel_reconcile'] = epoch
        payload['thread_id'] = parent_thread_id
        try:
            raw_errors = self.get_redis_client().hgetall(  # pylint: disable=E1101
                _k_terminal_errors(parent_thread_id, epoch)
            )
            terminal_errors = {}
            for child_id, raw_error in (raw_errors or {}).items():
                child_id = child_id.decode() if isinstance(child_id, bytes) else str(child_id)
                raw_error = raw_error.decode() if isinstance(raw_error, bytes) else raw_error
                terminal_errors[child_id] = json.loads(raw_error)
            if terminal_errors:
                payload['parallel_terminal_errors'] = terminal_errors
        except Exception:  # pylint: disable=W0703
            log.exception(
                "[PARALLEL] failed to read child terminal errors parent=%s epoch=%s",
                parent_thread_id, epoch,
            )
        parent_task_name = stash.get('parent_task_name', 'indexer_agent')
        project_id = stash.get('project_id')

        meta = {
            'task_name': parent_task_name,
            'project_id': project_id,
            # Route the re-invoked parent's live events (the synthesized final
            # answer chunks + agent_response) to the SAME sio room the browser
            # joined. create_node_interface derives the room from these; absent
            # them the indexer defaults to application_predict (unsubscribed) and
            # the orchestrator's final answer never reaches the UI (#4993).
            'sio_event': stash.get('sio_event'),
            'question_id': stash.get('question_id'),
            # Tenant + auth so the reconcile run's chat_message_stream_end opens
            # the project schema (not the 'tenant' placeholder) and persists the
            # finalized parent message — without chat_project_id the finalize
            # INSERT throws UndefinedTable and the answer is never stored (#4993).
            'chat_project_id': stash.get('chat_project_id'),
            'user_context': stash.get('user_context'),
            'user_input_preview': _user_input_preview(payload.get('user_input')),
            # Reconcile re-invoke is a normal parent run again — if it parks
            # AGAIN (nested fan-out) the parked-parent branch handles it; it is
            # NOT itself a child, so no reconcile_epoch in meta.
        }
        try:
            with _inheriting_grant():   # #7916: the re-invoked parent gets a grant for the run's logins
                task_id = self.task_node.start_task(  # pylint: disable=E1101
                    parent_task_name,
                    args=[stash.get('parent_stream_id'), stash.get('parent_message_id')],
                    kwargs=payload,
                    pool="agents",
                    meta=meta,
                )
            if task_id is None:
                # start_task saturation is retryable. Put the consumed stash back and retain the
                # epoch keys; deleting them here would permanently strand the parked parent.
                self._parallel_reconcile_stash(parent_thread_id, epoch, stash)
                log.warning(
                    "[PARALLEL] reconcile saturated; state preserved parent=%s epoch=%s",
                    parent_thread_id, epoch,
                )
                # The settle gate already reached zero, so no later child event
                # can wake reconciliation again. Schedule a bounded-delay retry
                # on the Pylon gevent hub while the preserved stash/TTL remains.
                import gevent  # pylint: disable=C0415,E0401
                gevent.spawn_later(
                    1.0, self._parallel_reinvoke_parent, parent_thread_id, epoch,
                )
                return
            self._parallel_track_reconcile(task_id, project_id, payload)
            self._parallel_record_reconcile(parent_thread_id, epoch, task_id)
            chat_project_id = stash.get('chat_project_id')
            parent_message_id = stash.get('parent_message_id')
            if chat_project_id and parent_message_id:
                self.context.event_manager.fire_event(
                    'applications_predict_task_id',
                    {
                        'task_id': task_id,
                        'project_id': chat_project_id,
                        'message_group_id': parent_message_id,
                    },
                )
            log.info(
                "[PARALLEL] reconcile re-invoke parent_thread_id=%s epoch=%s task_id=%s",
                parent_thread_id, epoch, task_id,
            )
        except Exception:  # pylint: disable=W0703
            self._parallel_reconcile_stash(parent_thread_id, epoch, stash)
            log.exception("[PARALLEL] failed to re-invoke parent for epoch %s", epoch)
            return

        self._parallel_epoch_cleanup(parent_thread_id, epoch, parent_task_id)

    @web.method()
    def _parallel_record_reconcile(self, parent_thread_id, epoch, task_id):
        """Point the epoch at its reconcile task and its children, before the epoch keys go.

        A batch eval run has only the parked result (thread id + epoch) and blocks until the
        fan-out has an answer: it polls this key, joins the reconcile task and reads each
        child's result for the case's trajectory (#7015)."""
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            children = {
                _decode(child): _decode(child_task)
                for child, child_task in (client.hgetall(_k_tasks(parent_thread_id, epoch)) or {}).items()
            }
            # Written for every fan-out, chat included: the parent cannot tell whether an eval run
            # is waiting. Nothing deletes it (the reader may come after the epoch cleanup), so it
            # lives the full TTL. It is one small JSON value per epoch.
            client.set(
                _k_reconcile_task(parent_thread_id, epoch),
                json.dumps({'task_id': task_id, 'epoch': epoch, 'children': children}),
                ex=_RECONCILE_PAYLOAD_TTL,
            )
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] record reconcile failed (parent=%s epoch=%s)", parent_thread_id, epoch)

    @web.method()
    def parallel_dispatch_reconcile_pointer(self, parent_thread_id, epoch):
        """``{task_id, epoch, children}`` once the epoch has been reconciled, else None."""
        try:
            raw = self.get_redis_client().get(_k_reconcile_task(parent_thread_id, epoch))  # pylint: disable=E1101
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] reconcile pointer read failed (parent=%s epoch=%s)", parent_thread_id, epoch)
            return None
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except Exception:  # pylint: disable=W0703
            return None

    @web.method()
    def parallel_dispatch_parked_epoch(self, task_id):
        """``{thread_id, dispatch_epoch}`` and the run's owner if ``task_id`` parked a fan-out, else None."""
        try:
            raw = self.get_redis_client().get(_k_parked_task(task_id))  # pylint: disable=E1101
            return json.loads(raw) if raw is not None else None
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] parked task pointer read failed (task=%s)", task_id)
            return None

    @web.method()
    def _parallel_record_pause(self, child_task_id, child_result):
        """Keep a paused child's request, so a status poll needs neither its task record nor its full result."""
        if not child_task_id:
            return
        try:
            self.get_redis_client().set(  # pylint: disable=E1101
                _k_paused_task(child_task_id),
                json.dumps({key: child_result[key] for key in _PAUSE_KEYS if key in child_result}, default=str),
                ex=_RECONCILE_PAYLOAD_TTL,
            )
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] pause record failed (task=%s)", child_task_id)

    @web.method()
    def parallel_dispatch_pause(self, parked_task_id):
        """What a parked run waits for: one child's request once every open child is paused, else None."""
        park = self.parallel_dispatch_parked_epoch(parked_task_id)
        if not park:
            return None
        thread_id, epoch = park['thread_id'], park['dispatch_epoch']
        children = self.parallel_dispatch_epoch_children(thread_id, epoch)
        if not children:
            return None
        try:
            open_count, *pauses = self.get_redis_client().mget(  # pylint: disable=E1101
                _k_remaining(thread_id, epoch), *map(_k_paused_task, children.values()))
            paused = [json.loads(raw) for raw in pauses if raw is not None]
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] pause read failed (task=%s)", parked_task_id)
            return None
        return paused[0] if paused and len(paused) == int(open_count or 0) else None

    @web.method()
    def parallel_dispatch_epoch_children(self, parent_thread_id, epoch):
        """child_thread_id -> task_id of an epoch still in flight ({} once it reconciled)."""
        try:
            tasks = self.get_redis_client().hgetall(_k_tasks(parent_thread_id, epoch)) or {}  # pylint: disable=E1101
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] epoch children read failed (parent=%s epoch=%s)", parent_thread_id, epoch)
            return {}
        return {_decode(child): _decode(task_id) for child, task_id in tasks.items()}

    @web.method()
    def parallel_dispatch_stop_epoch(self, parent_thread_id, epoch):
        """Stop one epoch's live children when only its thread id and epoch are known.

        A batch eval run that gives up on a fan-out has the parked result, not the parent's
        task id, so it cannot use :meth:`parallel_dispatch_stop_children` (#7015). Returns the
        number of children stopped."""
        if not (parent_thread_id and epoch):
            return 0
        return self._parallel_stop_epoch(parent_thread_id, epoch)

    @web.method()
    def _parallel_stop_epoch(self, parent_thread_id, epoch, parent_task_id=None):
        """Cancel one epoch: flag it, stop its children, drop their stashes and the epoch keys."""
        # Flag cancelled BEFORE stopping, so a child's terminal `stopped`
        # event (fired by the stop_task kill) cannot win the race into the
        # reconcile gate. The cancel flag is a separate key with its own TTL,
        # so it outlives the epoch keys we delete below.
        self._parallel_mark_epoch_cancelled(parent_thread_id, epoch)

        try:
            tasks = self.get_redis_client().hgetall(_k_tasks(parent_thread_id, epoch)) or {}  # pylint: disable=E1101
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] stop children: tasks lookup failed (epoch=%s)", epoch)
            tasks = {}

        stopped = 0
        for child_thread_id, child_task_id in tasks.items():
            child_thread_id, child_task_id = _decode(child_thread_id), _decode(child_task_id)
            if child_task_id:
                try:
                    self.task_node.stop_task(child_task_id)  # pylint: disable=E1101
                    stopped += 1
                except Exception:  # pylint: disable=W0703
                    log.exception("[PARALLEL] failed to stop child task %s", child_task_id)
            # Drop the child's HITL launch stash so a stopped child cannot be
            # resumed from a stale paused card.
            self._parallel_child_unstash(child_thread_id)

        # Drop the epoch coordination keys (the cancel flag persists).
        self._parallel_epoch_cleanup(parent_thread_id, epoch, parent_task_id)
        return stopped

    # -- Stop fan-out (chat stop button) --------------------------------------

    @web.method()
    def parallel_dispatch_stop_children(self, parent_task_id):
        """Stop all live children spawned by a parked parent (chat stop button).

        The chat stop button reaches stop_task with ONLY the parent's task_id
        (msg_group.task_id). In park+spawn the parent has already gone terminal,
        but its N children run as independent durable indexer_agent tasks that no
        single stop_task reaches. This enumerates this run's children by
        parent_task_id, arbiter-stops each one, flags every owned epoch cancelled
        so the reconcile gate never re-invokes the parent with a final answer for
        a chat the user stopped, drops the per-child HITL stashes, and clears the
        epoch coordination keys (#4993 Track 2). Zero DB.

        Returns the number of children stopped (0 = not a fan-out run, the
        common case — ordinary single-agent chats register no epochs).
        """
        if not parent_task_id:
            return 0
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            epoch_refs = client.smembers(_k_parent_task(parent_task_id))
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] stop children: parent_task lookup failed (%s)", parent_task_id)
            return 0
        if not epoch_refs:
            return 0

        stopped = 0
        epoch_count = 0
        for ref in epoch_refs:
            parent_thread_id, epoch = _parse_epoch_ref(ref)
            if not (parent_thread_id and epoch):
                continue
            epoch_count += 1

            stopped += self._parallel_stop_epoch(parent_thread_id, epoch, parent_task_id)

        log.info(
            "[PARALLEL] stop fan-out: parent_task_id=%s stopped %d child task(s) across %d epoch(s)",
            parent_task_id, stopped, epoch_count,
        )
        return stopped

    # -- Redis (cancel flag, stashes, chat-run-stopped) -----------------------

    @web.method()
    def _parallel_mark_epoch_cancelled(self, parent_thread_id, epoch):
        """Set the per-epoch cancel flag (chat stopped mid fan-out).

        Decoupled from the gate counter (which gets deleted) so a child's
        terminal `stopped` event — fired by the stop_task kill, possibly after
        the gate keys are gone — still finds the flag and refuses to open the
        reconcile gate. TTL matches the reconcile payload's human-think-time
        window.
        """
        key = f"parallel_reconcile_cancelled:{parent_thread_id}:{epoch}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            client.set(key, '1', ex=_RECONCILE_PAYLOAD_TTL)
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] mark epoch cancelled failed")

    @web.method()
    def _parallel_epoch_cancelled(self, parent_thread_id, epoch):
        """True if this epoch was cancelled by a chat stop."""
        key = f"parallel_reconcile_cancelled:{parent_thread_id}:{epoch}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            return client.get(key) is not None
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] epoch-cancelled check failed")
            # Fail open: if Redis is unreachable, do not silently swallow a
            # legitimate reconcile — the gate's own guards still apply.
            return False

    @web.method()
    def mark_chat_run_stopped(self, message_uuid):
        """Flag a chat response message's run as stopped (frozen).

        Set by the stop button. Any later HITL resume / continue on this message
        is refused so a stale approval card cannot re-invoke the parent and
        re-fan-out the children (#4993 Track 2). Keyed by the response message
        uuid — the same id the stop API and the continue resume both carry, so
        it guards every resume variant (fan-out child OR parent continue).
        """
        if not message_uuid:
            return
        key = f"chat_run_stopped:{message_uuid}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            client.set(key, '1', ex=_RECONCILE_PAYLOAD_TTL)
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] mark chat run stopped failed (%s)", message_uuid)

    @web.method()
    def is_chat_run_stopped(self, message_uuid):
        """True if this chat response message's run was stopped by the user."""
        if not message_uuid:
            return False
        key = f"chat_run_stopped:{message_uuid}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            return client.get(key) is not None
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] chat-run-stopped check failed (%s)", message_uuid)
            # Fail open: do not block a legitimate resume on a Redis blip.
            return False

    @web.method()
    def clear_chat_run_stopped(self, message_uuid):
        """Clear the stopped flag (e.g. when the user sends a fresh message)."""
        if not message_uuid:
            return
        key = f"chat_run_stopped:{message_uuid}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            client.delete(key)
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] clear chat run stopped failed (%s)", message_uuid)

    @web.method()
    def _parallel_child_unstash(self, child_thread_id):
        """Drop a child's HITL-resume launch stash (used on cancel)."""
        if not child_thread_id:
            return
        key = f"parallel_child_launch:{child_thread_id}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            client.delete(key)
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] child unstash failed (%s)", child_thread_id)

    @web.method()
    def _parallel_reconcile_stash(self, parent_thread_id, epoch, value):
        key = f"parallel_reconcile_payload:{parent_thread_id}:{epoch}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            # default=str so a stray non-serialisable leaf degrades that leaf to
            # its string form rather than raising — a dropped reconcile payload
            # means the parked parent never reconciles (the run hangs forever).
            client.set(key, json.dumps(value, default=str), ex=_RECONCILE_PAYLOAD_TTL)
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] reconcile stash failed")

    @web.method()
    def _parallel_reconcile_unstash(self, parent_thread_id, epoch):
        key = f"parallel_reconcile_payload:{parent_thread_id}:{epoch}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            raw = client.get(key)
            if raw is None:
                return None
            # Parse BEFORE delete: if decoding fails (corrupt/stale/partial
            # write) the key survives under its TTL for inspection instead of
            # being lost. The Redis-counter gate guarantees a single winner
            # reaches this point, so reordering opens no double-reconcile window.
            payload = json.loads(raw)
            client.delete(key)
            return payload
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] reconcile unstash failed")
            return None

    @web.method()
    def _parallel_child_stash(
        self, child_thread_id, child_payload, child_meta,
        parent_stream_id=None, parent_message_id=None,
    ):
        """Stash a child's launch payload + linkage for HITL resume. The run token Main put on the dispatched payload is
        never stored (#7229): the resume is admitted again and gets one of its own."""
        from ..utils.internal_obo import TOKEN_KWARG  # pylint: disable=C0415
        # The stored-login grant is a bearer secret too (#7916): never stored, the resume mints its own
        unstored = (TOKEN_KWARG, "stored_login_grant")
        if isinstance(child_payload, dict) and any(field in child_payload for field in unstored):
            child_payload = {key: value for key, value in child_payload.items() if key not in unstored}
        key = f"parallel_child_launch:{child_thread_id}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            client.set(
                key,
                # default=str: a non-serialisable leaf must not blow up the
                # stash — a missing child stash silently breaks HITL resume for
                # that child (it can't be replayed on its own thread).
                json.dumps({
                    'child_payload': child_payload,
                    'child_meta': child_meta,
                    'parent_stream_id': parent_stream_id,
                    'parent_message_id': parent_message_id,
                }, default=str),
                ex=_RECONCILE_PAYLOAD_TTL,
            )
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] child stash failed (%s)", child_thread_id)

    @web.method()
    def parallel_dispatch_lookup_child(self, child_thread_id):
        """Return the stashed launch payload + meta for a child, or None.

        Used by the continue/HITL-resume path to detect that an incoming
        thread_id belongs to a parked-fan-out child and to replay that child
        (with hitl_resume) instead of regenerating the parent's payload. The
        stash is left in place — the child resumes on the SAME thread and may
        pause again before it finally completes; the epoch reconcile clears it.
        """
        if not child_thread_id:
            return None
        key = f"parallel_child_launch:{child_thread_id}"
        try:
            client = self.get_redis_client()  # pylint: disable=E1101
            raw = client.get(key)
            if raw is None:
                return None
            return json.loads(raw)
        except Exception:  # pylint: disable=W0703
            log.exception("[PARALLEL] child lookup failed (%s)", child_thread_id)
            return None
