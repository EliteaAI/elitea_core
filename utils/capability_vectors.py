"""Embedding ranking of discovered capabilities (#6748, embedding-ranking ADR).

Each agent, pipeline, toolkit and skill of a project can have one stored vector, made from the text the registry
shows for it, with a hash of that text and the name of the embedding model beside it. A vector counts only while
both still match. Only Main writes vectors (``capability_vector_fill``); a run sends a query vector and gets scores
for the entities it was offered, never anything else.

The table is derived data and is optional: it is in no ORM metadata, is created by the fill alone, and where the
``vector`` type cannot be used every project ranks by keywords as before.
"""
import hashlib
import json
import math
import re
import struct
from typing import Optional

from pylon.core.tools import log
from sqlalchemy import text
from tools import db

from .capability_discovery_switch import is_ranked_by_embeddings
from .internal_tools import get_default_embedding_model

TABLE = 'capability_vectors'
RANKING_KEY = 'ranking'
SCORES_KEY = 'c6748:scores:'
PAUSE_KEY = 'c6748:fill-pause:'
SKILL_KIND = 'skill'
HASH_PREFIX_LENGTH = 16
MAX_DIMENSIONS = 4096
MAX_QUERIES_PER_CALL = 4
MAX_CALLS_PER_RUN = 50
RESULTS_PER_QUERY = 100
# A fill of this many entries is expected to finish before the run it was started for ranks
SMALL_FILL = 32
# Calibrated per embedding model on the benchmark; any other model gets the default
KNOWN_FLOORS = {'text-embedding-3-small': 0.286}
DEFAULT_SIMILARITY_FLOOR = 0.286
# How long the run waits for the embedding of the request once it is ready to call the model
EMBEDDING_WAIT_MS = 1200
QUERY_HASH = re.compile(r'^[0-9a-f]{64}$')
EXTENSION_SCHEMA = text(
    "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector'"
)
PLAIN_IDENTIFIER = re.compile(r'^[a-z_][a-z0-9_]*$')


def similarity_floor(model: str) -> float:
    return next((floor for name, floor in KNOWN_FLOORS.items() if name in model), DEFAULT_SIMILARITY_FLOOR)


def text_hash(embedded_text: str) -> str:
    # The leading version changes every hash when the composition of the text changes
    return hashlib.sha256(('1\n' + embedded_text).encode('utf-8')).hexdigest()


def capability_text(entry: dict) -> str:
    """What is embedded for an agent, pipeline or toolkit: what the registry shows of it, before any shortening."""
    return '\n'.join([
        entry['kind'], entry['name'], entry['description'], entry.get('toolkit_type') or '',
        ' '.join(entry.get('tool_names') or []),
    ])


def skill_text(name, description) -> str:
    return '\n'.join([SKILL_KIND, (name or '')[:128], (description or '')[:300]])


def skill_ref(skill_id) -> str:
    return f'{SKILL_KIND}:{skill_id}'


def entry_hashes(entries: list) -> dict:
    return {entry['ref']: text_hash(capability_text(entry)) for entry in entries}


def skill_hashes(skills: list) -> dict:
    return {skill_ref(skill['skill_id']): text_hash(skill_text(skill.get('name'), skill.get('description')))
            for skill in skills if skill.get('skill_id') is not None}


def table_name(project_id: int) -> str:
    return f'p_{int(project_id)}.{TABLE}'


def extension_schema(session) -> Optional[str]:
    """The schema the ``vector`` extension lives in; None when it is not installed or its schema needs quoting."""
    schema = session.execute(EXTENSION_SCHEMA).scalar()
    return schema if isinstance(schema, str) and PLAIN_IDENTIFIER.match(schema) else None


def read_stored_hashes(project_id: int, model: str) -> dict:
    """``{ref: text hash}`` of the project's vectors of this model; nothing when the table does not exist yet."""
    with db.get_session(project_id) as session:
        if session.execute(text('SELECT to_regclass(:name)'), {'name': table_name(project_id)}).scalar() is None:
            return {}
        rows = session.execute(
            text(f'SELECT ref, text_hash FROM {table_name(project_id)} WHERE model = :model'), {'model': model},
        ).all()
    return dict(rows)


def pause_key(project_id: int, model: str) -> str:
    return f'{PAUSE_KEY}{int(project_id)}:{hashlib.sha256(model.encode("utf-8")).hexdigest()[:16]}'


def is_fill_paused(module, project_id: int, model: str) -> bool:
    return bool(module.get_redis_client().exists(pause_key(project_id, model)))


def turn_ranking(module, project_id: int, hashes: dict, start_fill, listed: bool = False) -> Optional[dict]:  # pylint: disable=R0913
    """What a turn needs to rank by embeddings: the marker for the run and the offer Main keeps for it. None when the
    turn ranks by keywords: the setting, no embedding model, a paused fill, or nothing embedded that could help."""
    if not is_ranked_by_embeddings() or not hashes:
        return None
    model = get_default_embedding_model(project_id)
    if not model or is_fill_paused(module, project_id, model):
        return None
    stored = read_stored_hashes(project_id, model)
    stale = [ref for ref, current in hashes.items() if stored.get(ref) != current]
    if stale:
        start_fill(module, project_id, model)
    if len(stale) == len(hashes) and len(stale) > SMALL_FILL:
        return None
    return {
        'marker': {'mode': 'embeddings', 'model': model, 'wait_ms': EMBEDDING_WAIT_MS,
                   'floor': similarity_floor(model), 'embed_request_early': not listed},
        'offer': {'model': model, 'hashes': {ref: current[:HASH_PREFIX_LENGTH] for ref, current in hashes.items()}},
    }


def add_turn_ranking(module, capabilities: dict, project_id: int, hashes: dict, start_fill,  # pylint: disable=R0913
                     listed: bool = False) -> Optional[dict]:
    """Mark the registry of a turn that can rank by embeddings and return the offer to keep for its run. A failure
    here leaves the registry as it is and the turn on keywords."""
    try:
        ranking = turn_ranking(module, project_id, hashes, start_fill, listed)
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] Embedding ranking is off for a turn of project %s (%s)',
                    project_id, type(exc).__name__)
        return None
    if ranking is None:
        return None
    capabilities[RANKING_KEY] = ranking['marker']
    return ranking['offer']


def unpacked_vector(packed) -> Optional[list]:
    """The numbers of a packed little-endian float32 vector, or None for anything a ranking cannot use."""
    if not isinstance(packed, (bytes, bytearray)) or not packed or len(packed) % 4 \
            or len(packed) > MAX_DIMENSIONS * 4:
        return None
    values = struct.unpack(f'<{len(packed) // 4}f', bytes(packed))
    if not all(math.isfinite(value) for value in values) or not any(values):
        return None
    return list(values)


def vector_literal(values: list) -> str:
    return '[' + ','.join(repr(value) for value in values) + ']'


def rank_offered(project_id: int, offer: dict, values: list) -> list:
    """``[ref, cosine]`` of the offered entities whose stored vector still matches the offer, best first."""
    refs = list(offer['hashes'])
    with db.get_session(project_id) as session:
        schema = extension_schema(session)
        if schema is None or session.execute(
                text('SELECT to_regclass(:name)'), {'name': table_name(project_id)}).scalar() is None:
            return []
        rows = session.execute(text(
            f'SELECT v.ref, 1 - (v.vector OPERATOR({schema}.<=>) CAST(:query AS {schema}.vector)) AS score '
            f'FROM {table_name(project_id)} v '
            'JOIN unnest(CAST(:refs AS text[]), CAST(:hashes AS text[])) AS offered(ref, text_hash) '
            '  ON offered.ref = v.ref AND left(v.text_hash, :prefix) = offered.text_hash '
            'WHERE v.model = :model AND v.dims = :dims ORDER BY score DESC LIMIT :limit'
        ), {
            'query': vector_literal(values), 'refs': refs, 'hashes': [offer['hashes'][ref] for ref in refs],
            'prefix': HASH_PREFIX_LENGTH, 'model': offer['model'], 'dims': len(values), 'limit': RESULTS_PER_QUERY,
        }).all()
    return [[ref, float(score)] for ref, score in rows]


def scores_key(project_id: int, message_id: str, offer: dict, query_hash: str) -> str:
    """Scores are kept per message, query and offer, so a resumed run of the message reuses them unchanged."""
    offered = hashlib.sha256(json.dumps([offer['model'], sorted(offer['hashes'].items())]).encode('utf-8')).hexdigest()
    return f'{SCORES_KEY}{int(project_id)}:{message_id}:{offered[:32]}:{query_hash}'


def is_within_call_limit(client, calls_key: str, ttl_s: int) -> bool:
    """Counts the run's ranking calls for as long as its offer lives."""
    calls = client.incr(calls_key)
    client.expire(calls_key, ttl_s)
    return calls <= MAX_CALLS_PER_RUN


def checked_queries(queries) -> Optional[list]:
    """``[(hash, vector numbers or None)]`` of a call's queries; None when any of them is malformed, so a call is
    answered whole or not at all."""
    if not isinstance(queries, list) or not 0 < len(queries) <= MAX_QUERIES_PER_CALL:
        return None
    checked = []
    for query in queries:
        query_hash = query.get('hash') if isinstance(query, dict) else None
        if not isinstance(query_hash, str) or not QUERY_HASH.match(query_hash):
            return None
        values = None if query.get('vector') is None else unpacked_vector(query['vector'])
        if query.get('vector') is not None and values is None:
            return None
        checked.append((query_hash, values))
    return checked


def rank_queries(module, project_id: int, message_id: str, offer: dict, calls_key: str, queries, ttl_s: int):  # pylint: disable=R0913
    """The scores of each query of a run, ``{'hash', 'scores'}``; ``scores`` is None for a query that came without a
    vector and has no kept scores. None when the call itself cannot be answered."""
    client = module.get_redis_client()
    checked = checked_queries(queries)
    if checked is None or not is_within_call_limit(client, calls_key, ttl_s):
        return None
    results = []
    for query_hash, values in checked:
        kept_key = scores_key(project_id, message_id, offer, query_hash)
        kept = client.get(kept_key)
        if kept:
            results.append({'hash': query_hash, 'scores': json.loads(kept)})
            continue
        if values is None:
            results.append({'hash': query_hash, 'scores': None})
            continue
        scores = rank_offered(project_id, offer, values)
        client.set(kept_key, json.dumps(scores), ex=ttl_s)
        results.append({'hash': query_hash, 'scores': scores})
    return results
