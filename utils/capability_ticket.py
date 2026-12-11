"""The run ticket of a model chat with discovery outside governance enforce (#6748, decision 11, option A).

Outside enforce a run has no admitted context the fetch of a discovered entity could name it by. So, when Main
dispatches a model chat that carries ``project_capabilities`` and runs under no governance context, it stores a record
of the run under a random reference in Redis: the sender, project and conversation as Main knows them, the message,
generation, run id and task name. The reference travels as one task kwarg (``TICKET_KWARG``) that the worker removes
first; the worker presents it with its run id and task name, and the fetch takes the sender, project and conversation
from the record only. Every dispatch of the run gets its own ticket; it is dropped when its task stops, otherwise it lives
for the governance context TTL after its last use and never past ``MAX_RUN_LIFETIME_S`` from minting. Redis holds a digest of the reference, and nothing here logs it.
"""
import hashlib
import json
import secrets
import time
from typing import Optional

from pylon.core.tools import log
from tools import db

from .run_id import PREDICT_RUN_ID_KWARGS_KEY
from ..models.message_group import ConversationMessageGroup

TICKET_KWARG = 'capability_ticket'
TICKET_TASK = 'indexer_predict_agent'
TICKET_KEY = 'c6748:ticket:'
TASK_KEY = 'c6748:ticket-task:'
OFFER_KWARG = 'capability_offer'
OFFER_KEY = 'c6748:offer:'
CALLS_SUFFIX = ':calls'
RECORD_FIELDS = frozenset({
    'user_id', 'project_id', 'conversation_id', 'message_id', 'execution_generation', 'run_id', 'task_name',
    'minted_at',
})
# admission.MAX_RUN_LIFETIME_S, which this module cannot import (the dispatch wrapper loads it without admission)
MAX_RUN_LIFETIME_S = 86400



def ticket_key(ticket: str) -> str:
    """The Redis key of a ticket: a digest, so that a key read out of Redis is no ticket."""
    return TICKET_KEY + hashlib.sha256(ticket.encode()).hexdigest()


def is_row_id(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def runs_under_context(payload: dict) -> bool:
    envelope = payload.get('envelope')
    return isinstance(envelope, dict) and bool(envelope.get('context_ref'))


def wants_ticket(task_name, call_kwargs: dict) -> bool:
    """A model-chat run with a discovery registry, under no governance context, and not a child of a fan-out."""
    payload, meta = call_kwargs.get('kwargs'), call_kwargs.get('meta')
    return task_name == TICKET_TASK and isinstance(payload, dict) and 'project_capabilities' in payload \
        and not runs_under_context(payload) and not (isinstance(meta, dict) and meta.get('reconcile_epoch'))


def dispatched_run(task_name, call_kwargs: dict) -> Optional[dict]:
    """The record of the run as Main set it on the dispatch, but its conversation; None when a field is missing."""
    payload, meta, args = call_kwargs['kwargs'], call_kwargs.get('meta') or {}, call_kwargs.get('args') or ()
    user_context = meta.get('user_context') if isinstance(meta.get('user_context'), dict) else {}
    run = {
        'user_id': user_context.get('user_id'), 'project_id': meta.get('project_id'),
        'message_id': args[1] if len(args) > 1 else None,
        'execution_generation': payload.get('execution_generation'),
        'run_id': payload.get(PREDICT_RUN_ID_KWARGS_KEY), 'task_name': task_name,
    }
    if not (is_row_id(run['user_id']) and is_row_id(run['project_id']) and isinstance(run['message_id'], str)
            and isinstance(run['run_id'], str)):
        return None
    return run


def message_conversation_id(project_id: int, message_id: str):
    with db.with_project_schema_session(project_id) as session:
        return session.query(ConversationMessageGroup.conversation_id).filter(
            ConversationMessageGroup.uuid == message_id).scalar()


def ticket_ttl_s(module) -> int:
    """The governance context TTL, which the plugin config sets whatever the mode."""
    return module.governance_state.context_ttl_s


def mint_capability_ticket(module, task_name, call_kwargs: dict) -> Optional[str]:
    """Put a fresh ticket on a dispatch that wants one; a ticket the caller put there is always removed. None when no
    ticket was stored: the run starts all the same and its fetches are refused."""
    payload = call_kwargs.get('kwargs')
    if isinstance(payload, dict):
        payload.pop(TICKET_KWARG, None)
    run = dispatched_run(task_name, call_kwargs) if wants_ticket(task_name, call_kwargs) else None
    if run is None:
        return None
    ticket = secrets.token_urlsafe(32)
    try:
        conversation_id = message_conversation_id(run['project_id'], run['message_id'])
        if not is_row_id(conversation_id):
            return None
        module.get_redis_client().set(
            ticket_key(ticket), json.dumps({**run, 'conversation_id': conversation_id, 'minted_at': int(time.time())}),
            ex=ticket_ttl_s(module))
    except Exception as exc:  # pylint: disable=W0718
        log.error('[Capabilities] No run ticket was stored (%s)', type(exc).__name__)
        return None
    # the caller's payload stays without the ticket: only the task gets it
    call_kwargs['kwargs'] = {**payload, TICKET_KWARG: ticket}
    return ticket


def track_capability_ticket(module, task_id, ticket) -> None:
    """After ``start_task``: remember which task holds the ticket, or drop the ticket when no task started."""
    if ticket is None:
        return
    try:
        client = module.get_redis_client()
        if task_id is None:
            client.delete(ticket_key(ticket))
        else:
            # Outlives the ticket, which its run keeps alive, so the stop of the task can still find it
            client.set(TASK_KEY + str(task_id), ticket_key(ticket), ex=MAX_RUN_LIFETIME_S + ticket_ttl_s(module))
    except Exception as exc:  # pylint: disable=W0718
        log.error('[Capabilities] A run ticket could not be tracked (%s)', type(exc).__name__)


def drop_capability_offer(module, presented) -> None:
    """Forget the offer kept for a dispatch whose task did not start."""
    if not isinstance(presented, str) or not presented:
        return
    try:
        module.get_redis_client().delete(offer_key(presented), offer_key(presented) + CALLS_SUFFIX)
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] A run offer could not be dropped (%s)', type(exc).__name__)


def held_capability_offer(module, task_id) -> Optional[dict]:
    """The offer kept for the ticket a task holds, so a re-invoke of that task can be offered the same entities."""
    try:
        client = module.get_redis_client()
        held = client.get(TASK_KEY + str(task_id))
        if not held:
            return None
        held = held.decode() if isinstance(held, bytes) else held
        raw = client.get(OFFER_KEY + held[len(TICKET_KEY):])
        offer = json.loads(raw) if raw else None
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] A run offer could not be read (%s)', type(exc).__name__)
        return None
    return offer if isinstance(offer, dict) else None


def drop_capability_ticket(module, task_id) -> None:
    """A task stopped: the ticket it held, if any, is refused from now on, whatever the platform setting is now."""
    try:
        pipe = module.get_redis_client().pipeline(transaction=True)
        pipe.get(TASK_KEY + str(task_id))
        pipe.delete(TASK_KEY + str(task_id))
        held = pipe.execute()[0]
        if held:
            held = held.decode() if isinstance(held, bytes) else held
            # The offer of the run is kept under the same digest as its ticket
            offer = OFFER_KEY + held[len(TICKET_KEY):]
            module.get_redis_client().delete(held, offer, offer + CALLS_SUFFIX)
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] A run ticket could not be dropped (%s)', type(exc).__name__)


def is_record(record) -> bool:
    return isinstance(record, dict) and set(record) == RECORD_FIELDS and is_row_id(record['user_id']) \
        and is_row_id(record['project_id']) and is_row_id(record['conversation_id']) \
        and all(isinstance(record[name], str) for name in ('message_id', 'run_id', 'task_name')) \
        and is_row_id(record['minted_at'])


def ticket_seconds_left(record: dict) -> int:
    """A ticket lives no longer than a governance context can (#7229)."""
    return record['minted_at'] + MAX_RUN_LIFETIME_S - int(time.time())


def read_capability_ticket(module, ticket) -> Optional[dict]:
    """The record of a live ticket; None for anything else (unknown, expired, dropped, or Redis unavailable)."""
    if not isinstance(ticket, str) or not ticket:
        return None
    try:
        raw = module.get_redis_client().get(ticket_key(ticket))
        record = json.loads(raw) if raw else None
    except Exception as exc:  # pylint: disable=W0718
        log.error('[Capabilities] A run ticket could not be read (%s)', type(exc).__name__)
        return None
    return record if is_record(record) and ticket_seconds_left(record) > 0 else None


def keep_capability_ticket(module, ticket, record: dict) -> None:
    """Its run used the ticket: keep it and the run's offer for another idle window, never past its lifetime; a stopped
    run's ticket and offer are dropped."""
    seconds = min(ticket_ttl_s(module), ticket_seconds_left(record))
    try:
        module.get_redis_client().expire(ticket_key(ticket), seconds)
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] A run ticket could not be kept (%s)', type(exc).__name__)
    keep_capability_offer(module, ticket, seconds)


def keep_capability_offer(module, presented: str, seconds: int) -> None:
    """Keep a run's offer and its call count as long as what the run presents; a key that is gone stays gone."""
    try:
        pipe = module.get_redis_client().pipeline(transaction=False)
        pipe.expire(offer_key(presented), seconds)
        pipe.expire(offer_key(presented) + CALLS_SUFFIX, seconds)
        pipe.execute()
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] A run offer could not be kept (%s)', type(exc).__name__)


def offer_key(presented: str) -> str:
    """The Redis key of a run's offer: by the digest of what the run presents, its ticket or its context."""
    return OFFER_KEY + hashlib.sha256(presented.encode('utf-8')).hexdigest()


def store_capability_offer(module, call_kwargs: dict, presented) -> None:
    """Keep the offer of a dispatch under what its run will present; an offer on the payload never reaches the task."""
    payload = call_kwargs.get('kwargs')
    offer = payload.pop(OFFER_KWARG, None) if isinstance(payload, dict) else None
    if not isinstance(offer, dict) or not isinstance(presented, str) or not presented:
        return
    try:
        module.get_redis_client().set(offer_key(presented), json.dumps(offer), ex=ticket_ttl_s(module))
    except Exception as exc:  # pylint: disable=W0718
        log.error('[Capabilities] A run offer was not stored (%s)', type(exc).__name__)


def read_capability_offer(module, presented: str) -> Optional[dict]:
    raw = module.get_redis_client().get(offer_key(presented))
    offer = json.loads(raw) if raw else None
    is_offer = isinstance(offer, dict) and isinstance(offer.get('model'), str) and isinstance(offer.get('hashes'), dict)
    return offer if is_offer else None
