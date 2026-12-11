"""Embedding ranking of discovered capabilities in Main (#6748, embedding-ranking ADR).

The freshness comparison of a turn, the offer Main keeps for its run, the ranking route and the background fill, with
Redis, the database and the gateway replaced by recording fakes. The SQL itself is checked against a real Postgres
with pgvector outside this suite.
"""
import ast
import contextlib
import hashlib
import importlib.util
import json
import struct
import sys
import types
from pathlib import Path

import pytest

FETCH_TESTS = Path(__file__).parent / 'test_6748_capability_fetch.py'
_spec = importlib.util.spec_from_file_location('capability_discovery_fetch_tests', FETCH_TESTS)
fetch_tests = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fetch_tests)

step_one = fetch_tests.step_one
world, cap, fetch, tickets = fetch_tests.world, fetch_tests.cap, fetch_tests.fetch, fetch_tests.tickets
PACKAGE, PLUGIN_ROOT = fetch_tests.PACKAGE, fetch_tests.PLUGIN_ROOT
CHAT_PROJECT_ID, SENDER_ID = fetch_tests.CHAT_PROJECT_ID, fetch_tests.SENDER_ID
MESSAGE_ID, GENERATION, CALLER = fetch_tests.MESSAGE_ID, fetch_tests.GENERATION, fetch_tests.CALLER
main_module, minted, github = fetch_tests.main_module, fetch_tests.minted, fetch_tests.github
MODEL = 'global.openai.text-embedding-3-small'
QUERY_HASH = hashlib.sha256(b'draft the release notes').hexdigest()
QUERY_VECTOR = struct.pack('<3f', 0.6, 0.8, 0.0)


class Database:
    """The project database as the vector code uses it: every statement is recorded and answered from a script."""

    def __init__(self):
        self.statements, self.commits, self.answers = [], 0, []
        self.table_exists, self.extension_schema, self.rowcount = True, 'centry', None

    def get_session(self, project_id):
        return self.session(project_id)

    @contextlib.contextmanager
    def session(self, project_id):
        yield types.SimpleNamespace(execute=lambda statement, params=None: self.execute(project_id, statement, params),
                                    commit=self.commit)

    def commit(self):
        self.commits += 1

    def execute(self, project_id, statement, params):
        sql = str(statement)
        self.statements.append((project_id, sql, params))
        if 'to_regclass' in sql:
            return types.SimpleNamespace(scalar=lambda: 'found' if self.table_exists else None)
        if 'pg_extension' in sql:
            return types.SimpleNamespace(scalar=lambda: self.extension_schema)
        reads_vectors = sql.lstrip().startswith('SELECT') and 'capability_vectors' in sql
        rows = self.answers.pop(0) if self.answers and reads_vectors else []
        return types.SimpleNamespace(all=lambda: rows, rowcount=self.rowcount)

    def ran(self, fragment):
        return [(project_id, params) for project_id, sql, params in self.statements if fragment in sql]


@pytest.fixture
def vectors(cap, world, monkeypatch):
    module = sys.modules[f'{PACKAGE}.utils.capability_vectors']
    world.redis, world.database, world.fills = fetch_tests.FakeRedis(), Database(), []
    world.embedding_model = MODEL
    world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
    world.config['capability_discovery'] = {'ranking': 'embeddings'}
    monkeypatch.setattr(module, 'db', world.database)
    return module


def started(world):
    return lambda module, project_id, model, trigger='turn': world.fills.append((project_id, model, trigger))


def main_with_redis(world):
    return types.SimpleNamespace(get_redis_client=lambda: world.redis)


def turn(vectors, world, hashes):
    return vectors.turn_ranking(main_with_redis(world), CHAT_PROJECT_ID, hashes, started(world))


def hashed(*refs):
    return {ref: hashlib.sha256(ref.encode()).hexdigest() for ref in refs}


class TestSettings:
    @pytest.mark.parametrize('section, expected', [
        ({}, False), ({'ranking': 'embeddings'}, True), ({'ranking': 'Embeddings'}, False),
        ({'ranking': True}, False), (None, False),
    ], ids=['nothing stored', 'embeddings', 'another spelling', 'wrong type', 'no section'])
    def test_only_the_stored_word_embeddings_turns_embedding_ranking_on(self, vectors, world, section, expected):
        world.config['capability_discovery'] = section

        assert sys.modules[f'{PACKAGE}.utils.capability_discovery_switch'].is_ranked_by_embeddings() is expected

    def test_a_wait_or_floor_stored_on_the_platform_changes_nothing(self, vectors, world):
        world.config['capability_discovery'] = {'ranking': 'embeddings', 'embedding_wait_ms': 50, 'similarity_floor': 0.9}
        world.database.answers = [list(hashed('agent:1').items())]

        assert turn(vectors, world, hashed('agent:1'))['marker'] == {
            'mode': 'embeddings', 'model': MODEL, 'wait_ms': 1200, 'floor': 0.286,
            'embed_request_early': True}

    def test_an_uncalibrated_model_gets_the_default_floor(self, vectors, monkeypatch):
        monkeypatch.setattr(vectors, 'KNOWN_FLOORS', {'text-embedding-3-small': 0.3})

        assert (vectors.similarity_floor('text-embedding-3-small'), vectors.similarity_floor('titan-embed-v2')) == (
            0.3, vectors.DEFAULT_SIMILARITY_FLOOR)


class TestTextAndHash:
    def test_the_hash_follows_every_part_of_the_text_the_registry_shows(self, vectors):
        entry = {'ref': 'toolkit:135', 'kind': 'toolkit', 'name': 'GitHub', 'description': 'Issues',
                 'toolkit_type': 'github', 'tool_names': ['get_issue', 'create_issue']}
        changed = [{**entry, 'name': 'GitHub 2'}, {**entry, 'description': 'Pull requests'},
                   {**entry, 'toolkit_type': 'gitlab'}, {**entry, 'tool_names': ['get_issue']},
                   {**entry, 'kind': 'agent'}]

        hashes = {vectors.entry_hashes([each])['toolkit:135'] for each in [entry, *changed]}

        assert len(hashes) == 6 and all(len(value) == 64 for value in hashes)

    def test_a_skill_is_hashed_by_its_id_name_and_capped_description(self, vectors):
        skills = [{'skill_id': 7, 'name': 'release-notes', 'description': 'd' * 400}, {'name': 'no id'}]

        assert vectors.skill_hashes(skills) == {
            'skill:7': vectors.text_hash('skill\nrelease-notes\n' + 'd' * 300)}


class TestRegistryHashes:
    def test_with_ranking_on_keywords_the_registry_is_exactly_as_before(self, cap, world):
        world.config.setdefault('skills', {})['project_skills_in_chat'] = {'available': True}
        world.toolkits = [github()]

        assert cap.TEXT_HASHES_KEY not in step_one.registry(cap)

    def test_entries_are_hashed_before_a_large_registry_is_shortened(self, cap, vectors, world, monkeypatch):
        world.toolkits = [fetch_tests.toolkit_row(135, 'GitHub', selected=[f'tool_{n}' for n in range(30)],
                                                  description='d' * 250)]
        fit = cap.fit_registry
        monkeypatch.setattr(cap, 'fit_registry', lambda capabilities, project_id: fit(
            capabilities, project_id, max_bytes=700))

        capabilities = step_one.registry(cap)
        [entry] = capabilities['entries']

        assert len(entry['tool_names']) == 10 and len(entry['description']) == 160
        assert capabilities[cap.TEXT_HASHES_KEY] == {'toolkit:135': vectors.text_hash(vectors.capability_text(
            {**entry, 'description': 'd' * 250, 'tool_names': [f'tool_{n}' for n in range(30)]}))}

    def test_the_run_never_receives_what_main_keeps_of_a_registry(self, cap, vectors, world):
        world.toolkits = [github()]
        capabilities = {**step_one.registry(cap), cap.OFFER_KEY: {'model': MODEL, 'hashes': {}}}

        received = cap.registry_of(capabilities, SENDER_ID)

        assert not {cap.SENDER_KEY, cap.TEXT_HASHES_KEY, cap.OFFER_KEY} & set(received)
        assert cap.ranking_offer_of(capabilities, SENDER_ID) == {'model': MODEL, 'hashes': {}}
        assert cap.ranking_offer_of(capabilities, SENDER_ID + 1) is None


class TestTurn:
    def test_a_turn_with_fresh_vectors_is_marked_and_starts_no_fill(self, vectors, world):
        hashes = hashed('agent:1', 'toolkit:135')
        world.database.answers = [list(hashes.items())]

        ranking = turn(vectors, world, hashes)

        assert ranking['marker'] == {'mode': 'embeddings', 'model': MODEL, 'wait_ms': 1200, 'floor': 0.286,
            'embed_request_early': True}
        assert ranking['offer'] == {'model': MODEL, 'hashes': {ref: value[:16] for ref, value in hashes.items()}}
        assert world.fills == []
        assert world.database.ran('WHERE model = :model') == [(CHAT_PROJECT_ID, {'model': MODEL})]

    def test_a_stale_entry_starts_the_fill_and_the_turn_is_still_marked(self, vectors, world):
        hashes = hashed('agent:1', 'toolkit:135')
        world.database.answers = [[('agent:1', hashes['agent:1']), ('toolkit:135', 'an older hash')]]

        assert turn(vectors, world, hashes) is not None
        assert world.fills == [(CHAT_PROJECT_ID, MODEL, 'turn')]

    def test_a_project_with_nothing_embedded_starts_the_fill_and_ranks_by_keywords(self, vectors, world):
        hashes = hashed(*(f'agent:{n}' for n in range(1, 40)))
        world.database.table_exists = False

        assert turn(vectors, world, hashes) is None
        assert world.fills == [(CHAT_PROJECT_ID, MODEL, 'turn')]
        assert world.database.ran('WHERE model = :model') == []

    def test_a_few_missing_vectors_are_expected_to_arrive_before_the_run_ranks(self, vectors, world):
        world.database.table_exists = False

        assert turn(vectors, world, hashed('agent:1', 'agent:2')) is not None

    @pytest.mark.parametrize('prepare', [
        lambda world: world.config.update(capability_discovery={'ranking': 'keywords'}),
        lambda world: setattr(world, 'embedding_model', None),
        lambda world: world.redis.set(sys.modules[f'{PACKAGE}.utils.capability_vectors'].pause_key(
            CHAT_PROJECT_ID, MODEL), 'ConnectionError'),
    ], ids=['setting on keywords', 'no embedding model', 'fill paused'])
    def test_a_turn_that_cannot_use_embeddings_reads_nothing_and_starts_nothing(self, vectors, world, prepare):
        prepare(world)

        assert turn(vectors, world, hashed('agent:1')) is None
        assert world.fills == [] and world.database.statements == []

    def test_a_failing_comparison_leaves_the_registry_as_it_was(self, vectors, world):
        capabilities = {'entries': [{'ref': 'agent:1'}]}
        world.database.execute = lambda *a: (_ for _ in ()).throw(RuntimeError('relation is locked: SECRET'))

        offer = vectors.add_turn_ranking(main_with_redis(world), capabilities, CHAT_PROJECT_ID, hashed('agent:1'),
                                         started(world))

        assert offer is None and capabilities == {'entries': [{'ref': 'agent:1'}]}
        assert 'SECRET' not in repr(world.logs) and 'RuntimeError' in repr(world.logs)


class TestOffer:
    def test_the_offer_is_kept_under_the_ticket_and_never_reaches_the_task(self, fetch, tickets, vectors, world):
        offer = {'model': MODEL, 'hashes': {'agent:1': 'a' * 16}}
        dispatcher = fetch_tests.Dispatcher(world, tickets)
        args, call = fetch_tests.chat_dispatch(capability_offer=offer)

        dispatcher.start_task(*args, **call)

        assert 'capability_offer' not in dispatcher.calls[-1]['kwargs']
        assert tickets.read_capability_offer(main_module(world), dispatcher.delivered()) == offer
        assert world.redis.ttls[tickets.offer_key(dispatcher.delivered())] == fetch_tests.CONTEXT_TTL_S

    def test_an_offer_with_no_ticket_or_context_is_dropped(self, fetch, tickets, vectors, world):
        dispatcher = fetch_tests.Dispatcher(world, tickets)
        args, call = fetch_tests.chat_dispatch_without_registry()
        call['kwargs']['capability_offer'] = {'model': MODEL, 'hashes': {}}

        dispatcher.start_task(*args, **call)

        assert 'capability_offer' not in dispatcher.calls[-1]['kwargs']
        assert [key for key in world.redis.values if key.startswith(tickets.OFFER_KEY)] == []

    @pytest.mark.parametrize('task_id', [None, RuntimeError('pool down')], ids=['saturated', 'start raised'])
    def test_the_offer_of_a_dispatch_whose_task_did_not_start_is_dropped(self, fetch, tickets, vectors, world, task_id):
        dispatcher = fetch_tests.Dispatcher(world, tickets, task_id=task_id)
        args, call = fetch_tests.chat_dispatch(capability_offer={'model': MODEL, 'hashes': {}})

        with contextlib.suppress(RuntimeError):
            dispatcher.start_task(*args, **call)

        assert [key for key in world.redis.values if key.startswith(tickets.OFFER_KEY)] == []

    def test_a_parked_parents_offer_is_found_by_its_task_and_handed_to_its_reconcile(
            self, fetch, tickets, vectors, world):
        offer = {'model': MODEL, 'hashes': {'agent:1': 'a' * 16}}
        dispatcher = fetch_tests.Dispatcher(world, tickets)
        args, call = fetch_tests.chat_dispatch(capability_offer=offer)
        dispatcher.start_task(*args, **call)

        assert tickets.held_capability_offer(main_module(world), fetch_tests.TASK_ID) == offer
        assert tickets.held_capability_offer(main_module(world), 'another-task') is None

        tickets.drop_capability_ticket(main_module(world), fetch_tests.TASK_ID)
        assert tickets.held_capability_offer(main_module(world), fetch_tests.TASK_ID) is None

    def test_the_ticket_is_dropped_only_after_the_parallel_dispatch_read_the_offer(self):
        tree = ast.parse((PLUGIN_ROOT / 'methods/task_callbacks.py').read_text())
        handler = next(node for node in ast.walk(tree)
                       if getattr(node, 'name', None) == 'task_status_changed')
        source = ast.unparse(handler)

        assert source.index('self._maybe_handle_parallel_dispatch(task_id)') \
            < source.index('drop_capability_ticket(self, task_id)')

    def test_the_offer_goes_with_the_ticket_when_the_task_stops(self, fetch, tickets, vectors, world):
        dispatcher = fetch_tests.Dispatcher(world, tickets)
        args, call = fetch_tests.chat_dispatch(capability_offer={'model': MODEL, 'hashes': {}})
        dispatcher.start_task(*args, **call)
        world.redis.incr(tickets.offer_key(dispatcher.delivered()) + tickets.CALLS_SUFFIX)

        tickets.drop_capability_ticket(main_module(world), fetch_tests.TASK_ID)

        assert world.redis.values == {}


@pytest.fixture
def rank(fetch, tickets, vectors, world):
    return step_one._load('utils/capability_rank.py', f'{PACKAGE}.utils.capability_rank')


def offered_run(world, tickets, hashes=None):
    """A dispatched model chat with an offer; the ticket its run presents."""
    offer = {'model': MODEL, 'hashes': hashes or {'agent:1': 'a' * 16, 'toolkit:135': 'b' * 16}}
    dispatcher = fetch_tests.Dispatcher(world, tickets)
    args, call = fetch_tests.chat_dispatch(capability_offer=offer)
    dispatcher.start_task(*args, **call)
    return dispatcher.delivered()


def ranked(rank, world, ticket, queries, **over):
    request = dict(project_id=CHAT_PROJECT_ID, context_ref=None, caller=dict(CALLER), message_id=MESSAGE_ID,
                   execution_generation=GENERATION, capability_ticket=ticket, queries=queries)
    request.update(over)
    return rank.rank_capabilities(main_module(world), **request)


def query(vector=QUERY_VECTOR, query_hash=QUERY_HASH):
    return {'hash': query_hash, **({} if vector is None else {'vector': vector})}


class TestRanking:
    def test_the_offered_entities_are_ranked_with_mains_own_model_and_hashes(self, rank, tickets, world):
        ticket = offered_run(world, tickets)
        world.database.answers = [[('toolkit:135', 0.91), ('agent:1', 0.4)]]

        reply = ranked(rank, world, ticket, [query()])

        assert reply == {'ok': True, 'results': [
            {'hash': QUERY_HASH, 'scores': [['toolkit:135', 0.91], ['agent:1', 0.4]]}]}
        [(project_id, params)] = world.database.ran('capability_vectors v')
        assert project_id == CHAT_PROJECT_ID
        assert (params['refs'], params['hashes']) == (['agent:1', 'toolkit:135'], ['a' * 16, 'b' * 16])
        assert (params['model'], params['dims'], params['prefix'], params['limit']) == (MODEL, 3, 16, 100)
        assert json.loads(params['query']) == pytest.approx([0.6, 0.8, 0.0])

    def test_forged_project_message_and_model_in_the_request_change_nothing(self, rank, tickets, world):
        ticket = offered_run(world, tickets)
        world.database.answers = [[('agent:1', 0.5)]]

        reply = ranked(rank, world, ticket, [query()], project_id=999, message_id='another', model='attacker-model')

        assert reply['ok'] is True
        assert world.database.ran('capability_vectors v')[0][0] == CHAT_PROJECT_ID

    @pytest.mark.parametrize('ticket', ['unknown-ticket', None, ''])
    def test_a_run_without_a_live_ticket_gets_nothing(self, rank, tickets, world, ticket):
        offered_run(world, tickets)

        assert ranked(rank, world, ticket, [query()]) == {'ok': False, 'error': 'not_available'}
        assert world.database.statements == []

    def test_another_runs_ticket_is_refused(self, rank, tickets, world):
        ticket = offered_run(world, tickets)

        assert ranked(rank, world, ticket, [query()], caller={**CALLER, 'run_id': 'another-run'}) == {
            'ok': False, 'error': 'not_available'}

    @pytest.mark.parametrize('prepare', [
        lambda world: world.config.update(capability_discovery={'ranking': 'keywords'}),
        lambda world: world.config.update(skills={'project_skills_in_chat': {'available': False}}),
    ], ids=['ranking turned to keywords', 'discovery turned off'])
    def test_a_setting_turned_off_during_the_run_stops_the_ranking(self, rank, tickets, world, prepare):
        ticket = offered_run(world, tickets)
        prepare(world)

        assert ranked(rank, world, ticket, [query()]) == {'ok': False, 'error': 'not_available'}
        assert world.database.statements == []

    def test_an_admitted_run_is_ranked_by_its_context_and_only_for_the_message_its_run_id_names(
            self, rank, tickets, world):
        offer = {'model': MODEL, 'hashes': {'agent:1': 'a' * 16}}
        tickets.store_capability_offer(main_module(world), {'kwargs': {'capability_offer': offer}},
                                       fetch_tests.CONTEXT_REF)
        world.database.answers = [[('agent:1', 0.5)]]
        admitted = dict(capability_ticket=None, context_ref=fetch_tests.CONTEXT_REF)

        assert ranked(rank, world, None, [query()], **admitted)['ok'] is True
        assert ranked(rank, world, None, [query()], **admitted, message_id=fetch_tests.CONTEXT_REF) == {
            'ok': False, 'error': 'not_available'}

    def test_a_run_dispatched_without_an_offer_gets_nothing(self, rank, tickets, world):
        ticket = minted(world, tickets)

        assert ranked(rank, world, ticket, [query()]) == {'ok': False, 'error': 'not_available'}

    @pytest.mark.parametrize('vector', [
        b'', b'abc', struct.pack('<2f', 0.0, 0.0), struct.pack('<2f', float('nan'), 1.0),
        struct.pack('<2f', float('inf'), 1.0), struct.pack('<4097f', *[1.0] * 4097), 'not bytes', [0.6, 0.8],
    ], ids=['empty', 'not whole floats', 'zero', 'nan', 'infinite', 'too many dimensions', 'text', 'a list'])
    def test_a_vector_that_cannot_be_ranked_is_refused_before_any_statement(self, rank, tickets, world, vector):
        ticket = offered_run(world, tickets)

        assert ranked(rank, world, ticket, [query(vector)]) == {'ok': False, 'error': 'not_available'}
        assert world.database.statements == []

    @pytest.mark.parametrize('queries', [
        [], None, 'q', [query()] * 5, [{'vector': QUERY_VECTOR}], [query(query_hash='not-a-hash')], ['q'],
    ], ids=['none', 'missing', 'text', 'five', 'no hash', 'bad hash', 'not an object'])
    def test_malformed_queries_are_refused(self, rank, tickets, world, queries):
        ticket = offered_run(world, tickets)

        assert ranked(rank, world, ticket, queries) == {'ok': False, 'error': 'not_available'}
        assert world.database.statements == []

    def test_scores_are_kept_for_the_message_so_a_resumed_run_gets_the_same_without_a_vector(
            self, rank, tickets, world):
        world.database.answers = [[('agent:1', 0.7)]]
        first = ranked(rank, world, offered_run(world, tickets), [query()])
        tickets.drop_capability_ticket(main_module(world), fetch_tests.TASK_ID)
        world.database.statements.clear()

        resumed = ranked(rank, world, offered_run(world, tickets), [query(vector=None)])

        assert resumed == first and world.database.statements == []

    def test_one_bad_vector_refuses_the_call_before_any_query_is_ranked_or_kept(self, rank, tickets, world):
        ticket = offered_run(world, tickets)
        world.database.answers = [[('agent:1', 0.5)]]
        before = dict(world.redis.values)
        other_hash = hashlib.sha256(b'weekly summary').hexdigest()

        reply = ranked(rank, world, ticket, [query(), query(struct.pack('<2f', float('nan'), 1.0), other_hash)])

        assert reply == {'ok': False, 'error': 'not_available'}
        assert world.database.ran('capability_vectors v') == []
        assert {key: value for key, value in world.redis.values.items() if key not in before} == {}

    def test_a_query_without_a_vector_and_no_kept_scores_is_reported_as_missing(self, rank, tickets, world):
        ticket = offered_run(world, tickets)

        assert ranked(rank, world, ticket, [query(vector=None)]) == {
            'ok': True, 'results': [{'hash': QUERY_HASH, 'scores': None}]}

    def test_kept_scores_are_not_reused_once_an_offered_entity_changed(self, rank, tickets, world):
        world.database.answers = [[('agent:1', 0.7)]]
        ranked(rank, world, offered_run(world, tickets), [query()])
        tickets.drop_capability_ticket(main_module(world), fetch_tests.TASK_ID)

        changed = offered_run(world, tickets, hashes={'agent:1': 'c' * 16, 'toolkit:135': 'b' * 16})

        assert ranked(rank, world, changed, [query(vector=None)])['results'][0]['scores'] is None

    def test_a_run_is_answered_a_limited_number_of_times(self, rank, tickets, vectors, world):
        ticket = offered_run(world, tickets)

        replies = [ranked(rank, world, ticket, [query(vector=None)])['ok']
                   for _ in range(vectors.MAX_CALLS_PER_RUN + 1)]

        assert replies == [True] * vectors.MAX_CALLS_PER_RUN + [False]

    def test_before_the_first_fill_created_the_table_nothing_is_queried(self, rank, tickets, world):
        ticket = offered_run(world, tickets)
        world.database.table_exists = False

        assert ranked(rank, world, ticket, [query()])['results'][0]['scores'] == []
        assert world.database.ran('capability_vectors v') == []

    def test_the_call_count_lives_as_long_as_the_offer_it_limits(self, rank, tickets, world):
        ticket = offered_run(world, tickets)
        calls_key = tickets.offer_key(ticket) + tickets.CALLS_SUFFIX
        ranked(rank, world, ticket, [query(vector=None)])
        world.redis.ttls[calls_key] = 5

        ranked(rank, world, ticket, [query(vector=None)])

        assert (world.redis.values[calls_key], world.redis.ttls[calls_key]) == (2, fetch_tests.CONTEXT_TTL_S)

    def test_without_the_vector_extension_nothing_is_ranked(self, rank, tickets, world):
        ticket = offered_run(world, tickets)
        world.database.extension_schema = None

        assert ranked(rank, world, ticket, [query()])['results'][0]['scores'] == []
        assert world.database.ran('capability_vectors v') == []

    def test_a_database_error_is_answered_with_the_fixed_code_only(self, rank, tickets, world):
        ticket = offered_run(world, tickets)
        world.database.execute = lambda *a: (_ for _ in ()).throw(RuntimeError('SECRET detail'))

        assert ranked(rank, world, ticket, [query()]) == {'ok': False, 'error': 'not_available'}
        assert 'SECRET' not in repr(world.logs)

    def test_the_ranking_is_on_the_worker_bus_and_never_an_http_route(self):
        module = (PLUGIN_ROOT / 'module.py').read_text()
        api_sources = '\n'.join(path.read_text() for path in (PLUGIN_ROOT / 'api').rglob('*.py'))

        assert '(self.rank_discovered_capabilities, CAPABILITY_RANK_HANDLER)' in module
        assert 'capability_rank' not in api_sources and 'rank_discovered_capabilities' not in api_sources


TOKEN = 'system-token-' + hashlib.sha256(b'canary').hexdigest()[:12]
Skill = step_one._model('Skill', 'id', 'name', 'description')


class Gateway:
    """The embeddings route: records each request and answers one vector per input, or fails as scripted."""

    def __init__(self):
        self.requests, self.failure = [], None

    def post(self, url, headers=None, json=None, timeout=None):  # pylint: disable=W0622
        self.requests.append({'url': url, 'headers': headers, 'body': json, 'timeout': timeout})
        if self.failure:
            raise self.failure
        reply = {'data': [{'index': position, 'embedding': [1.0, 0.0]} for position in range(len(json['input']))],
                 'usage': {'total_tokens': 7 * len(json['input'])}}
        return types.SimpleNamespace(raise_for_status=lambda: None, text=globals()['json'].dumps(reply))


@pytest.fixture
def fill(cap, vectors, world, monkeypatch):
    step_one._stub(f'{PACKAGE}.utils.predict_utils', get_predict_base_url=lambda project_id: 'http://main',
                   get_system_user_token=lambda project_id: TOKEN)
    step_one._stub(f'{PACKAGE}.utils.skill_participant_utils', PROJECT_SKILLS_KEY='_project_skills',
                   CHAT_SKILLS_KEY='_chat_skills')
    step_one._stub(f'{PACKAGE}.models.skill', Skill=Skill)
    module = step_one._load('utils/capability_vector_fill.py', f'{PACKAGE}.utils.capability_vector_fill')
    world.gateway, world.skills, world.threads = Gateway(), [], []
    world.database.rowcount = None

    class RowQuery:
        def __init__(self, rows):
            self.rows = rows

        def order_by(self, *columns):
            return self

        def all(self):
            return self.rows

    @contextlib.contextmanager
    def project_session(project_id):
        yield types.SimpleNamespace(query=lambda *columns: RowQuery(world.skills))

    monkeypatch.setattr(module, 'applications_query', lambda session, restricted: RowQuery(world.applications))
    monkeypatch.setattr(module, 'read_toolkit_rows', lambda session, restricted: world.toolkits)
    monkeypatch.setattr(module, 'db', types.SimpleNamespace(
        with_project_schema_session=project_session, get_session=world.database.get_session))
    monkeypatch.setattr(module, 'requests', world.gateway)
    monkeypatch.setattr(module, 'Thread', lambda target, args, daemon: types.SimpleNamespace(
        start=lambda: world.threads.append(args) or target(*args)))
    monkeypatch.setattr(module, 'this', types.SimpleNamespace(module=main_with_redis(world)))
    stored_rows = module.store_batch

    def store_every_item(project_id, schema, model, items, reply):
        world.database.rowcount = len(items) if world.database.rowcount is None else world.database.rowcount
        try:
            return stored_rows(project_id, schema, model, items, reply)
        finally:
            world.database.rowcount = None if world.database.rowcount == len(items) else world.database.rowcount

    monkeypatch.setattr(module, 'store_batch', store_every_item)
    return module


def project_of(world, agents=1, toolkits=1, skills=1):
    world.applications = [step_one.agent(n, n * 10, name=f'Agent {n}') for n in range(1, agents + 1)]
    world.toolkits = [github(100 + n) for n in range(1, toolkits + 1)]
    world.skills = [(n, f'skill-{n}', 'What it does') for n in range(1, skills + 1)]


def embedded_refs(world):
    """The references each stored batch held, in order."""
    return [[item['ref'] for item in json.loads(params['items'])]
            for _project_id, params in world.database.ran('INSERT INTO')]


class TestProjectTexts:
    def test_every_agent_pipeline_toolkit_and_skill_of_the_project_has_a_text(self, fill, vectors, world):
        world.applications = [step_one.agent(1, 10, name='Release Drafter'),
                              step_one.agent(2, 20, name='Digest', agent_type='pipeline')]
        world.toolkits = [github()]
        world.skills = [(7, 'release-notes', 'Writes notes')]

        texts = fill.project_texts(CHAT_PROJECT_ID)

        assert set(texts) == {'agent:1', 'pipeline:2', 'toolkit:135', 'skill:7'}
        assert texts['agent:1'].split('\n')[:2] == ['agent', 'Release Drafter']
        assert texts['toolkit:135'] == 'toolkit\nGitHub\n\ngithub\nget_issue'
        assert texts['skill:7'] == vectors.skill_text('release-notes', 'Writes notes')

    def test_the_text_of_an_entry_is_the_one_its_registry_hash_was_made_from(self, fill, vectors, cap, world):
        world.toolkits = [github()]

        registry_hash = step_one.registry(cap)[cap.TEXT_HASHES_KEY]['toolkit:135']

        assert vectors.text_hash(fill.project_texts(CHAT_PROJECT_ID)['toolkit:135']) == registry_hash

    def test_an_agent_without_a_default_version_and_an_internal_mcp_toolkit_have_none(self, fill, world):
        world.applications = [step_one.FakeApplication(3, 'Empty', [])]
        world.toolkits = [fetch_tests.toolkit_row(140, 'Platform', toolkit_type='mcp',
                                                  url='http://platform/app/2/mcp')]

        assert fill.project_texts(CHAT_PROJECT_ID) == {}


class TestFill:
    def test_only_what_is_stale_is_embedded_in_batches_and_stored_with_its_hash(self, fill, vectors, world):
        project_of(world, agents=40, toolkits=20, skills=12)
        texts = fill.project_texts(CHAT_PROJECT_ID)
        fresh = {'agent:1': vectors.text_hash(texts['agent:1']), 'skill:2': 'an older hash'}
        world.database.answers = [list(fresh.items())]

        fill.fill_project(CHAT_PROJECT_ID, MODEL, 'turn', lambda: True)

        batches = embedded_refs(world)
        assert [len(batch) for batch in batches] == [32, 32, 7]
        assert 'agent:1' not in sum(batches, []) and 'skill:2' in sum(batches, [])
        assert [len(request['body']['input']) for request in world.gateway.requests] == [32, 32, 7]
        [_, first] = world.database.ran('INSERT INTO')[0]
        item = json.loads(first['items'])[0]
        assert item == {'position': 0, 'ref': batches[0][0], 'text_hash': vectors.text_hash(texts[batches[0][0]])}
        assert (first['model'], first['max_dims']) == (MODEL, vectors.MAX_DIMENSIONS)
        assert world.gateway.requests[0]['body']['input'][0] == texts[batches[0][0]]

    def test_the_gateway_is_called_as_the_project_and_the_token_is_never_logged(self, fill, world):
        project_of(world)

        fill.fill_project(CHAT_PROJECT_ID, MODEL, 'turn', lambda: True)

        [request] = world.gateway.requests
        assert request['url'] == 'http://main/llm/v1/embeddings'
        assert request['headers'] == {'Authorization': f'Bearer {TOKEN}', 'X-Project-Id': str(CHAT_PROJECT_ID),
                                      'OpenAI-Organization': str(CHAT_PROJECT_ID)}
        assert request['body']['model'] == MODEL and request['body']['encoding_format'] == 'float'
        assert TOKEN not in repr(world.logs)

    def test_each_batch_is_recorded_with_its_purpose_trigger_and_size_and_never_its_texts(self, fill, world):
        project_of(world)

        fill.fill_project(CHAT_PROJECT_ID, MODEL, 'event', lambda: True)

        [(level, record)] = [(level, record) for level, record in world.logs if 'capability_embedding' in record[0]]
        assert (level, record[1:]) == ('info', ('event', CHAT_PROJECT_ID, MODEL, 3, '21'))
        assert 'Agent 1' not in repr(world.logs)

    def test_vectors_of_entities_that_are_gone_are_deleted_after_the_whole_project_was_read(self, fill, world):
        project_of(world)

        fill.fill_project(CHAT_PROJECT_ID, MODEL, 'turn', lambda: True)

        [(project_id, params)] = world.database.ran('DELETE FROM')
        assert project_id == CHAT_PROJECT_ID and sorted(params['refs']) == ['agent:1', 'skill:1', 'toolkit:101']

    def test_a_project_that_cannot_be_read_deletes_nothing(self, fill, world, monkeypatch):
        monkeypatch.setattr(fill, 'read_toolkit_rows', lambda session, restricted: (_ for _ in ()).throw(
            RuntimeError('connection lost')))

        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)

        assert world.database.ran('DELETE FROM') == [] and world.gateway.requests == []

    def test_the_table_is_created_under_a_lock_with_the_extensions_own_type(self, fill, world):
        project_of(world)

        fill.fill_project(CHAT_PROJECT_ID, MODEL, 'turn', lambda: True)

        statements = [sql for _project_id, sql, _params in world.database.statements]
        lock, create = (next(index for index, sql in enumerate(statements) if fragment in sql)
                        for fragment in ('pg_advisory_xact_lock', 'CREATE TABLE IF NOT EXISTS'))
        assert lock < create
        assert f'p_{CHAT_PROJECT_ID}.capability_vectors' in statements[create]
        assert 'vector centry.vector NOT NULL' in statements[create]


class TestFillClaim:
    def test_a_fill_that_outlived_its_claim_stops_and_leaves_the_new_claim_alone(self, fill, world):
        project_of(world, agents=40, toolkits=20, skills=12)
        key = fill.CLAIM_KEY + str(CHAT_PROJECT_ID)
        embed = fill.embed

        def embed_then_lose_the_claim(project_id, model, texts):
            world.redis.set(key, 'turn:another-fill')
            return embed(project_id, model, texts)

        fill.embed = embed_then_lose_the_claim
        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)

        assert len(world.gateway.requests) == 1 and world.redis.values[key] == 'turn:another-fill'

    def test_a_fill_renews_its_claim_after_every_batch(self, fill, world):
        project_of(world, agents=40, toolkits=20, skills=12)
        key, renewals = fill.CLAIM_KEY + str(CHAT_PROJECT_ID), []
        expire = world.redis.expire
        world.redis.expire = lambda name, seconds: (renewals.append((name, seconds)), expire(name, seconds))

        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)

        assert renewals == [(key, fill.CLAIM_S)] * 3 and key not in world.redis.values

    def test_a_claim_read_back_as_bytes_is_still_this_fills(self, fill, world):
        world.redis.get = lambda name: b'turn:token-1'

        assert fill.held_by(world.redis, 'claim', 'turn:token-1') is True
        assert fill.held_by(world.redis, 'claim', 'turn:token-2') is False


class TestFillFailure:
    def test_without_the_vector_type_nothing_is_created_or_embedded_and_the_project_pauses(self, fill, vectors, world):
        project_of(world)
        world.database.extension_schema = None

        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)

        assert world.database.ran('CREATE TABLE') == [] and world.gateway.requests == []
        assert world.redis.values == {vectors.pause_key(CHAT_PROJECT_ID, MODEL): 'no_vector_type'}

    def test_a_gateway_failure_pauses_the_project_and_releases_the_claim(self, fill, vectors, world):
        project_of(world)
        world.gateway.failure = ConnectionError(f'refused for Bearer {TOKEN}')

        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)

        assert world.redis.values == {vectors.pause_key(CHAT_PROJECT_ID, MODEL): 'ConnectionError'}
        assert world.redis.ttls[vectors.pause_key(CHAT_PROJECT_ID, MODEL)] == fill.PAUSE_S
        assert TOKEN not in repr(world.logs) and world.database.ran('INSERT INTO') == []

    def test_a_reply_without_a_usable_vector_for_every_text_stores_nothing(self, fill, vectors, world):
        project_of(world)
        world.database.rowcount = 2
        commits_before_the_batch = []
        embed = fill.embed

        def embed_then_note(project_id, model, texts):
            commits_before_the_batch.append(world.database.commits)
            return embed(project_id, model, texts)

        fill.embed = embed_then_note
        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)

        assert world.database.commits == commits_before_the_batch[0]
        assert world.redis.values == {vectors.pause_key(CHAT_PROJECT_ID, MODEL): 'unusable_reply'}

    def test_one_fill_runs_per_project_at_a_time(self, fill, world):
        project_of(world)
        world.redis.set(fill.CLAIM_KEY + str(CHAT_PROJECT_ID), 'turn')

        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)

        assert world.threads == [] and world.gateway.requests == []

    def test_a_finished_fill_lets_the_next_one_start(self, fill, world):
        project_of(world)

        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)
        fill.start_fill(main_with_redis(world), CHAT_PROJECT_ID, MODEL)

        assert len(world.threads) == 2 and world.redis.ttls[fill.CLAIM_KEY + str(CHAT_PROJECT_ID)] == fill.CLAIM_S


class TestChangeNotification:
    def test_a_change_starts_the_fill_of_its_project(self, fill, world):
        project_of(world)

        fill.fill_after_change(main_with_redis(world), CHAT_PROJECT_ID)

        assert [thread[1:4] for thread in world.threads] == [(CHAT_PROJECT_ID, MODEL, 'event')]

    @pytest.mark.parametrize('prepare, project_id', [
        (lambda world: world.config.update(capability_discovery={'ranking': 'keywords'}), CHAT_PROJECT_ID),
        (lambda world: world.config.update(skills={'project_skills_in_chat': {'available': False}}), CHAT_PROJECT_ID),
        (lambda world: setattr(world, 'embedding_model', None), CHAT_PROJECT_ID),
        (lambda world: world.redis.set(sys.modules[f'{PACKAGE}.utils.capability_vectors'].pause_key(
            CHAT_PROJECT_ID, MODEL), 'ConnectionError'), CHAT_PROJECT_ID),
        (lambda world: None, None), (lambda world: None, 'two'), (lambda world: None, True),
    ], ids=['ranking on keywords', 'discovery off', 'no embedding model', 'fill paused', 'no project',
            'project not a number', 'project a flag'])
    def test_a_change_that_cannot_use_embeddings_starts_nothing(self, fill, world, prepare, project_id):
        project_of(world)
        prepare(world)

        fill.fill_after_change(main_with_redis(world), project_id)

        assert world.threads == []

    def test_a_failing_lookup_never_reaches_the_code_that_sent_the_notification(self, fill, world, monkeypatch):
        monkeypatch.setattr(fill, 'get_default_embedding_model', lambda project_id: (_ for _ in ()).throw(
            TimeoutError('configurations did not answer')))

        fill.fill_after_change(main_with_redis(world), CHAT_PROJECT_ID)

        assert world.threads == [] and 'TimeoutError' in repr(world.logs)

    def test_the_existing_update_notifications_are_listened_to_with_the_project_only(self, fill, world, monkeypatch):
        heard, handlers = [], {}
        sys.modules['pylon.core.tools'].web = types.SimpleNamespace(
            event=lambda name: lambda handler: handlers.setdefault(name, handler))
        step_one._load('models/enums/events.py', f'{PACKAGE}.models.enums.events')
        monkeypatch.setattr(fill, 'fill_after_change', lambda module, project_id: heard.append(project_id))
        step_one._stub(f'{PACKAGE}.events')
        step_one._load('events/capability_vectors.py', f'{PACKAGE}.events.capability_vectors')

        for handler in handlers.values():
            handler(None, None, None, {'id': 9, 'owner_id': CHAT_PROJECT_ID, 'data': {'name': 'ignored'}})

        assert sorted(handlers) == ['application_updated', 'skill_updated', 'toolkit_updated']
        assert heard == [CHAT_PROJECT_ID] * 3


class TestTurnWiring:
    def built(self, fill, world, result):
        build = fill.rank_by_embeddings_when_discovering(lambda session, msg_group, predict_payload: result)
        return build(None, None, types.SimpleNamespace(project_id=CHAT_PROJECT_ID))

    def test_the_turn_is_marked_once_its_skills_are_known_and_the_offer_stays_with_main(
            self, fill, vectors, cap, world):
        world.toolkits = [github()]
        capabilities = step_one.registry(cap)
        skills = [{'skill_id': 7, 'name': 'release-notes', 'description': 'Writes notes'}]
        hashes = {**capabilities[cap.TEXT_HASHES_KEY], **vectors.skill_hashes(skills)}
        world.database.answers = [list(hashes.items())]

        result = self.built(fill, world, {cap.PROJECT_CAPABILITIES_KEY: capabilities, '_project_skills': skills})

        marked = result[cap.PROJECT_CAPABILITIES_KEY]
        assert marked['ranking']['mode'] == 'embeddings' and cap.TEXT_HASHES_KEY not in marked
        assert marked[cap.OFFER_KEY]['hashes'] == {ref: value[:16] for ref, value in hashes.items()}
        assert 'ranking' in cap.registry_of(marked, SENDER_ID) and cap.OFFER_KEY not in cap.registry_of(marked, SENDER_ID)

    def test_a_registry_whose_list_would_exceed_the_byte_bound_is_embedded_early(self, fill, vectors, cap, world):
        world.toolkits = [fetch_tests.toolkit_row(100 + n, f'Toolkit {n}', description='é' * 300) for n in range(55)]
        capabilities = step_one.registry(cap)
        world.database.answers = [list(capabilities[cap.TEXT_HASHES_KEY].items())]

        result = self.built(fill, world, {cap.PROJECT_CAPABILITIES_KEY: capabilities})

        assert len(capabilities['entries']) <= 60
        assert result[cap.PROJECT_CAPABILITIES_KEY]['ranking']['embed_request_early'] is True

    def test_a_list_whose_markup_escaping_would_exceed_the_byte_bound_is_embedded_early(self, fill, vectors, cap, world):
        world.toolkits = [fetch_tests.toolkit_row(100 + n, f'Toolkit {n}', description='a&b<c>' * 40) for n in range(60)]
        capabilities = step_one.registry(cap)
        world.database.answers = [list(capabilities[cap.TEXT_HASHES_KEY].items())]

        result = self.built(fill, world, {cap.PROJECT_CAPABILITIES_KEY: capabilities})

        assert sum(len((entry['description'][:160]).encode()) + 64 for entry in capabilities['entries']) < 16384
        assert result[cap.PROJECT_CAPABILITIES_KEY]['ranking']['embed_request_early'] is True

    def test_whitespace_the_sdk_collapses_does_not_hide_text_it_keeps(self, fill):
        padded = {'name': 'Notes', 'description': 'Notes' + ' ' * 100 + '議事録の要約' * 30}
        collapsed = {'name': 'Notes', 'description': 'Notes ' + '議事録の要約' * 30}

        assert fill.listed_line_bytes(padded) == fill.listed_line_bytes(collapsed)

    def test_the_turns_skills_count_toward_the_list(self, fill, vectors, cap, world):
        world.toolkits = [github(101)]
        capabilities = step_one.registry(cap)
        skills = [{'skill_id': n, 'name': f'skill-{n}', 'description': 'd'} for n in range(60)]
        world.database.answers = [list(capabilities[cap.TEXT_HASHES_KEY].items())]

        result = self.built(fill, world, {cap.PROJECT_CAPABILITIES_KEY: capabilities, '_chat_skills': skills})

        assert result[cap.PROJECT_CAPABILITIES_KEY]['ranking']['embed_request_early'] is True

    @pytest.mark.parametrize('toolkits, early', [(1, False), (61, True)], ids=['listed in full', 'too large to list'])
    def test_the_request_is_embedded_early_only_when_the_registry_is_too_large_to_list(
            self, fill, vectors, cap, world, toolkits, early):
        world.toolkits = [github(100 + n) for n in range(toolkits)]
        capabilities = step_one.registry(cap)
        world.database.answers = [list(capabilities[cap.TEXT_HASHES_KEY].items())]

        result = self.built(fill, world, {cap.PROJECT_CAPABILITIES_KEY: capabilities})

        assert result[cap.PROJECT_CAPABILITIES_KEY]['ranking']['embed_request_early'] is early

    def test_a_registry_built_with_ranking_on_keywords_is_returned_untouched(self, fill, cap, world):
        world.config['capability_discovery'] = {'ranking': 'keywords'}
        world.toolkits = [github()]
        result = {cap.PROJECT_CAPABILITIES_KEY: step_one.registry(cap)}
        before = json.dumps(result, sort_keys=True)

        assert json.dumps(self.built(fill, world, result), sort_keys=True) == before
        assert world.database.statements == [] and world.threads == []

    @pytest.mark.parametrize('result', [{}, {'tools': []}, None])
    def test_a_turn_with_no_registry_is_returned_untouched(self, fill, world, result):
        assert self.built(fill, world, result) is result and world.database.statements == []

    def test_a_turn_that_falls_back_to_keywords_carries_no_marker_and_no_hashes(self, fill, cap, world):
        world.toolkits = [github()]
        world.embedding_model = None

        result = self.built(fill, world, {cap.PROJECT_CAPABILITIES_KEY: step_one.registry(cap)})

        assert not {'ranking', cap.TEXT_HASHES_KEY, cap.OFFER_KEY} & set(result[cap.PROJECT_CAPABILITIES_KEY])
