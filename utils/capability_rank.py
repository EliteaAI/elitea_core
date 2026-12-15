"""The ranking of a run's offered capabilities against its query vectors (#6748, embedding-ranking ADR, decision 2).

A worker-bus handler (``restricted_rank_discovered_capabilities``). The run is identified as the fetch identifies it,
by its governance context or its ticket, and its project, message, embedding model and offered entities are Main's
own records of that dispatch. The request supplies only query vectors, each with the hash of its text. The answer is
``{"ok": True, "results": [{"hash", "scores"}]}`` or ``{"ok": False, "error": "not_available"}``; nothing is written
but the scores kept for a resumed run of the same message.
"""
from pylon.core.tools import log

from .capability_fetch import FetchRefused, NOT_AVAILABLE, identified_run, is_canonical_uuid, refusal
from .capability_discovery_switch import is_capability_discovery_enabled, is_ranked_by_embeddings
from .capability_ticket import CALLS_SUFFIX, offer_key, read_capability_offer, ticket_ttl_s
from .capability_vectors import rank_queries
from .run_id import derived_run_id

CAPABILITY_RANK_HANDLER = 'restricted_rank_discovered_capabilities'
REQUEST_KEYS = ('project_id', 'context_ref', 'caller', 'message_id', 'execution_generation', 'capability_ticket',
                'queries')


def is_run_of_message(run) -> bool:
    """Whether the run id is the one derived from the message the run names, as for a fetch."""
    return is_canonical_uuid(run.message_id) and run.run_id == derived_run_id(
        {'message_id': run.message_id, 'execution_generation': run.execution_generation})


def rank_capabilities(  # pylint: disable=R0913
    module, project_id=None, context_ref=None, caller=None, message_id=None, execution_generation=None,
    capability_ticket=None, queries=None, **_ignored,
) -> dict:
    """Worker-bus handler: the scores of each query for the entities offered to the run. Never raises."""
    try:
        run = identified_run(module, project_id, context_ref, caller, message_id, execution_generation,
                             capability_ticket)
        if not is_run_of_message(run) or not is_capability_discovery_enabled(run.project_id) \
                or not is_ranked_by_embeddings():
            raise FetchRefused(NOT_AVAILABLE)
        presented = context_ref if context_ref is not None else capability_ticket
        offer = read_capability_offer(module, presented)
        if offer is None:
            raise FetchRefused(NOT_AVAILABLE)
        results = rank_queries(module, run.project_id, run.message_id, offer, offer_key(presented) + CALLS_SUFFIX,
                               queries, ticket_ttl_s(module))
    except FetchRefused:
        return refusal(NOT_AVAILABLE)
    except Exception as exc:  # pylint: disable=W0718
        log.error('[Capabilities] A ranking could not be answered (%s)', type(exc).__name__)
        return refusal(NOT_AVAILABLE)
    return refusal(NOT_AVAILABLE) if results is None else {'ok': True, 'results': results}
