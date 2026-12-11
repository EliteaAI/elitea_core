"""Main's background fill of capability vectors (#6748, embedding-ranking ADR, decisions 3 and 4).

When a turn, or a change notification, shows that a project's vectors are behind its entities, Main embeds what is
stale for the whole project and stores it; nothing waits for it. One fill runs per project at a time, and after a
failure the project pauses before the next attempt. The gateway is called with the project's system token, which is
read for each batch and never leaves this module. The provider's reply is decoded, checked and normalised by
Postgres, so a large batch does not hold Main's event loop.
"""
import functools
import json
import re
import uuid
from threading import Thread
from xml.sax.saxutils import escape

import requests
from pylon.core.tools import log
from sqlalchemy import text
from tools import db, this

from .capability_discovery_switch import is_capability_discovery_enabled, is_ranked_by_embeddings
from .capability_vectors import (
    MAX_DIMENSIONS, add_turn_ranking, capability_text, extension_schema, is_fill_paused, pause_key,
    read_stored_hashes, skill_hashes, skill_ref, skill_text, table_name, text_hash,
)
from .internal_tools import get_default_embedding_model
from .predict_utils import get_predict_base_url, get_system_user_token
from .project_capabilities import (
    LIMITS, OFFER_KEY, PROJECT_CAPABILITIES_KEY, TEXT_HASHES_KEY, application_entry, applications_query, default_application,
    is_internal_mcp_toolkit, is_internal_resource, read_toolkit_rows, toolkit_entry,
)
from .skill_participant_utils import CHAT_SKILLS_KEY, PROJECT_SKILLS_KEY
from ..models.all import Application
from ..models.skill import Skill

CLAIM_KEY = 'c6748:fill:'
CLAIM_S = 300
PAUSE_S = 300
BATCH_SIZE = 32
TOTAL_TOKENS = re.compile(r'"total_tokens"\s*:\s*(\d+)')
TABLE_LOCK = text("SELECT pg_advisory_xact_lock(hashtext('capability-vectors'), :project_id)")
# A fill gives way to a restore or a deletion of the project instead of holding it up
LOCK_TIMEOUT = text("SET LOCAL lock_timeout = '2s'")


class FillUnavailable(Exception):
    """The fill cannot store vectors here; the reason is a fixed word."""


def project_texts(project_id: int) -> dict:
    """``{ref: embedded text}`` of every agent, pipeline, toolkit and skill of the project, whoever may see it."""
    texts = {}
    with db.with_project_schema_session(project_id) as session:
        for application in applications_query(session, None).order_by(Application.id).all():
            found = None if is_internal_resource(application.meta) else default_application(application)
            if found is not None:
                entry = application_entry(found, project_id, [])
                texts[entry['ref']] = capability_text(entry)
        for toolkit in read_toolkit_rows(session, None):
            if not is_internal_resource(toolkit.meta) and not is_internal_mcp_toolkit(toolkit.type, toolkit.url, toolkit.meta):
                entry = toolkit_entry(toolkit, project_id)
                texts[entry['ref']] = capability_text(entry)
        for skill_id, name, description in session.query(Skill.id, Skill.name, Skill.description).all():
            texts[skill_ref(skill_id)] = skill_text(name, description)
    return texts


def ensure_table(project_id: int) -> str:
    """Create the project's vector table when it is missing; the schema of the ``vector`` extension."""
    with db.get_session(project_id) as session:
        schema = extension_schema(session)
        if schema is None:
            raise FillUnavailable('no_vector_type')
        session.execute(LOCK_TIMEOUT)
        session.execute(TABLE_LOCK, {'project_id': project_id})
        session.execute(text(
            f'CREATE TABLE IF NOT EXISTS {table_name(project_id)} ('
            'ref text PRIMARY KEY, text_hash text NOT NULL, model text NOT NULL, dims integer NOT NULL, '
            f'vector {schema}.vector NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())'
        ))
        session.commit()
    return schema


def delete_missing(project_id: int, existing_refs: list) -> None:
    with db.get_session(project_id) as session:
        session.execute(LOCK_TIMEOUT)
        session.execute(text(f'DELETE FROM {table_name(project_id)} WHERE NOT (ref = ANY(CAST(:refs AS text[])))'),
                        {'refs': existing_refs})
        session.commit()


def embed(project_id: int, model: str, texts: list) -> str:
    """The gateway's reply for these texts, as received."""
    response = requests.post(
        f'{get_predict_base_url(project_id)}/llm/v1/embeddings',
        headers={'Authorization': f'Bearer {get_system_user_token(project_id)}', 'X-Project-Id': str(project_id),
                 'OpenAI-Organization': str(project_id)},
        json={'model': model, 'input': texts, 'encoding_format': 'float'}, timeout=30,
    )
    response.raise_for_status()
    return response.text


def store_batch(project_id: int, schema: str, model: str, items: list, reply: str) -> None:
    """Store one vector per item from the provider's reply; a reply that does not hold a usable vector for every
    item stores nothing."""
    with db.get_session(project_id) as session:
        session.execute(LOCK_TIMEOUT)
        stored = session.execute(text(
            f'INSERT INTO {table_name(project_id)} (ref, text_hash, model, dims, vector, updated_at) '
            f'SELECT item.ref, item.text_hash, :model, {schema}.vector_dims(embedded.vector), '
            f'       {schema}.l2_normalize(embedded.vector), now() '
            'FROM jsonb_to_recordset(CAST(:items AS jsonb)) AS item(position int, ref text, text_hash text) '
            "JOIN (SELECT CAST(element->>'index' AS int) AS position, "
            f"            CAST(element->>'embedding' AS {schema}.vector) AS vector "
            "      FROM jsonb_array_elements(CAST(:reply AS jsonb)->'data') AS element) AS embedded USING (position) "
            f'WHERE {schema}.vector_norm(embedded.vector) > 0 AND {schema}.vector_dims(embedded.vector) <= :max_dims '
            'ON CONFLICT (ref) DO UPDATE SET text_hash = EXCLUDED.text_hash, model = EXCLUDED.model, '
            'dims = EXCLUDED.dims, vector = EXCLUDED.vector, updated_at = EXCLUDED.updated_at'
        ), {'model': model, 'items': json.dumps(items), 'reply': reply, 'max_dims': MAX_DIMENSIONS}).rowcount
        if stored != len(items):
            raise FillUnavailable('unusable_reply')
        session.commit()


def fill_project(project_id: int, model: str, trigger: str, still_claimed) -> None:
    """Embed and store what is stale in the project, and drop the vectors of entities that are gone. Stops when the
    project's claim is no longer this fill's."""
    texts = project_texts(project_id)
    hashes = {ref: text_hash(embedded_text) for ref, embedded_text in texts.items()}
    schema = ensure_table(project_id)
    stored = read_stored_hashes(project_id, model)
    stale = [ref for ref, current in hashes.items() if stored.get(ref) != current]
    delete_missing(project_id, list(hashes))
    for start in range(0, len(stale), BATCH_SIZE):
        if not still_claimed():
            log.warning('[Capabilities] The vector fill of project %s lost its claim and stopped', project_id)
            return
        refs = stale[start:start + BATCH_SIZE]
        reply = embed(project_id, model, [texts[ref] for ref in refs])
        store_batch(project_id, schema, model, [
            {'position': position, 'ref': ref, 'text_hash': hashes[ref]} for position, ref in enumerate(refs)
        ], reply)
        tokens = TOTAL_TOKENS.search(reply)
        log.info('[Capabilities] capability_embedding trigger=%s project=%s model=%s entities=%d tokens=%s',
                 trigger, project_id, model, len(refs), tokens.group(1) if tokens else 'unknown')


def held_by(client, key: str, token: str) -> bool:
    """Whether the claim holds this token, whether or not the client decodes what Redis returns."""
    held = client.get(key)
    return (held.decode() if isinstance(held, bytes) else held) == token


def renewed_claim(client, key: str, token: str) -> bool:
    """Whether the claim is still this fill's; if so it is extended for another batch."""
    if not held_by(client, key, token):
        return False
    client.expire(key, CLAIM_S)
    return True


def run_fill(module, project_id: int, model: str, trigger: str, token: str) -> None:  # pylint: disable=R0913
    client, key = module.get_redis_client(), CLAIM_KEY + str(int(project_id))
    try:
        fill_project(project_id, model, trigger, lambda: renewed_claim(client, key, token))
    except Exception as exc:  # pylint: disable=W0718
        reason = str(exc) if isinstance(exc, FillUnavailable) else type(exc).__name__
        log.warning('[Capabilities] The vector fill of project %s is paused (%s)', project_id, reason)
        client.set(pause_key(project_id, model), reason, ex=PAUSE_S)
    finally:
        # Another fill may hold the claim by now, if this one outlived it
        if held_by(client, key, token):
            client.delete(key)


def start_fill(module, project_id: int, model: str, trigger: str = 'turn') -> None:
    """Start the project's fill in the background unless one is running; never waits for it."""
    token = f'{trigger}:{uuid.uuid4().hex}'
    if module.get_redis_client().set(CLAIM_KEY + str(int(project_id)), token, nx=True, ex=CLAIM_S):
        Thread(target=run_fill, args=(module, project_id, model, trigger, token), daemon=True).start()


def fill_after_change(module, project_id) -> None:
    """A change notification is a hint: what is stale is read from the project itself, never from the event."""
    if not isinstance(project_id, int) or isinstance(project_id, bool):
        return
    try:
        if not is_ranked_by_embeddings() or not is_capability_discovery_enabled(project_id):
            return
        model = get_default_embedding_model(project_id)
        if model and not is_fill_paused(module, project_id, model):
            start_fill(module, project_id, model, trigger='event')
    except Exception as exc:  # pylint: disable=W0718
        log.warning('[Capabilities] No vector fill was started for project %s (%s)', project_id, type(exc).__name__)


def listed_line_bytes(item: dict) -> int:
    """At least the size the SDK gives the item's line in a full list: its markup is under 64 bytes, it collapses
    whitespace, cuts the description to 160 characters and escapes every part for XML."""
    parts = [' '.join(str(item.get(key) or '').split()) for key in ('ref', 'kind', 'name', 'toolkit_type')]
    parts.append(' '.join(str(item.get('description') or '').split())[:160])
    return 64 + sum(len(escape(part, {'"': '&quot;'}).encode('utf-8')) for part in parts if part)


def is_surely_listed(entries: list, skills: list) -> bool:
    """Whether the SDK will list the whole registry, so the request is never ranked. Every skill the turn carries is
    counted, so a doubtful case is "not listed" and costs at most one embedding the turn did not need."""
    items = [*entries, *(skill for skill in skills if isinstance(skill, dict))]
    return len(items) <= LIMITS['list_max_entries'] and \
        sum(listed_line_bytes(item) for item in items) <= LIMITS['list_max_bytes']


def rank_by_embeddings_when_discovering(build_payload):
    """A turn whose registry can be ranked by embeddings is marked for it once its skills are known too; a registry
    built with ranking on keywords carries no hashes and is left exactly as it was."""
    @functools.wraps(build_payload)
    def build(session, msg_group, predict_payload, *args, **kwargs):
        result = build_payload(session, msg_group, predict_payload, *args, **kwargs)
        capabilities = result.get(PROJECT_CAPABILITIES_KEY) if isinstance(result, dict) else None
        if capabilities and TEXT_HASHES_KEY in capabilities:
            hashes = {**capabilities.pop(TEXT_HASHES_KEY), **skill_hashes(result.get(PROJECT_SKILLS_KEY) or [])}
            listed = is_surely_listed(capabilities['entries'], [
                *(result.get(PROJECT_SKILLS_KEY) or []), *(result.get(CHAT_SKILLS_KEY) or [])])
            offer = add_turn_ranking(this.module, capabilities, predict_payload.project_id, hashes, start_fill, listed)
            if offer:
                capabilities[OFFER_KEY] = offer
        return result
    return build
