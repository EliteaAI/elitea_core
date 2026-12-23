"""#8076: an agent the Builder runs is named, and the model is told what to do with its answer."""
import pytest

PID = 12
VERSION_ID = 10
AGENT_ID = 1
PREDICT = {
    'value': 'post_elitea_core_predict', 'method': 'POST',
    'path': '/api/v2/elitea_core/predict/{mode}/{project_id}/{version_id}',
    'args_schema': {'type': 'object', 'required': ['project_id', 'version_id'], 'properties': {
        'project_id': {'type': 'integer'}, 'version_id': {'type': 'integer'}, 'user_input': {'type': 'string'}}},
}
RENAME_CHAT = {
    'value': 'put_elitea_core_conversation', 'method': 'PUT',
    'path': '/api/v2/elitea_core/conversation/{mode}/{project_id}/{version_id}',
    'args_schema': {'type': 'object', 'properties': {
        'project_id': {'type': 'integer'}, 'version_id': {'type': 'integer'}}},
}
ANSWER = {'error': None, 'output_text': 'Slide 1', 'thinking_steps': []}


@pytest.fixture
def make_service(builder):
    def make(agent=None, answer=None, agent_of_version=lambda version_id: AGENT_ID):
        calls = []

        def call(op, args):
            calls.append((op, args))
            if op == 'get_application':
                return agent or {'id': AGENT_ID, 'name': 'Deck Writer'}
            return answer or ANSWER

        service = builder.service.BuilderService(
            project_id=PID, user_id=5, call=call, store=builder.service.MemoryStore(),
            catalog=builder.catalog.Catalog([PREDICT, RENAME_CHAT]), can_write=True,
            agent_of_version=agent_of_version)
        service.calls = calls
        return service
    return make


def propose_run(service):
    return service.propose('operation', 'call', {'version_id': VERSION_ID, 'user_input': 'Make a deck'},
                           entity_id='post_elitea_core_predict')


def run(service):
    return service.apply(propose_run(service)['changeset_id'])


def test_the_proposal_and_the_result_name_the_agent(make_service):
    service = make_service()
    target = {'id': AGENT_ID, 'version_id': VERSION_ID, 'name': 'Deck Writer'}

    proposal = propose_run(service)
    result = service.apply(proposal['changeset_id'])

    assert proposal['status'] == 'ready'
    assert proposal['summary'] == 'Run agent "Deck Writer"'
    assert proposal['run'] == target
    assert result['summary'] == '**Ran agent "Deck Writer"**'
    assert result['run'] == target
    assert result['result']['output_text'] == 'Slide 1'
    assert 'chip' not in result


def test_the_agent_is_read_once_through_the_callers_own_access(make_service):
    service = make_service()
    run(service)
    assert [args for op, args in service.calls if op == 'get_application'] == [{'application_id': AGENT_ID}]


@pytest.mark.parametrize('unreadable', [
    {'agent': {'error': 'You have no access to the folder Secret Project'}},
    {'agent_of_version': lambda version_id: None},
    {'agent_of_version': None},
])
def test_an_agent_that_cannot_be_read_stays_unnamed_and_still_runs(make_service, unreadable):
    service = make_service(**unreadable)
    proposal = propose_run(service)
    result = service.apply(proposal['changeset_id'])

    assert proposal['summary'] == 'Run operation "post_elitea_core_predict"'
    assert result['status'] == 'applied'
    assert result['summary'] == '**Ran operation "post_elitea_core_predict"**'
    assert not {'run', 'note'} & (set(proposal) | set(result))
    assert 'Secret Project' not in f'{proposal}{result}'


def test_the_name_is_one_bounded_line(make_service):
    name = propose_run(make_service(agent={'name': 'Deck\n\nWriter ' + 'x' * 300}))['run']['name']
    assert name.startswith('Deck Writer x')
    assert len(name) == 128


@pytest.mark.parametrize('answer, status, told', [
    (ANSWER, 'applied', 'The user has not seen this answer'),
    ({'error': 'Timeout'}, 'error', 'The run of Deck Writer failed'),
    ({**ANSWER, 'run_failed': 'Step 2 failed'}, 'applied', 'The run of Deck Writer failed'),
    ({**ANSWER, 'output_text': 'Which city?', 'paused': True}, 'applied', 'Deck Writer stopped before finishing'),
    ({'message': 'Task started', 'task_id': 't-1'}, 'applied', 'Deck Writer was started and has not answered yet'),
    ({**ANSWER, 'output_text': ''}, 'applied', 'Deck Writer finished but returned no text'),
    ({**ANSWER, 'output_text': ' \n'}, 'applied', 'Deck Writer finished but returned no text'),
])
def test_the_note_follows_how_the_run_ended(make_service, answer, status, told):
    result = run(make_service(answer=answer))
    assert result['status'] == status
    assert result['run']['name'] == 'Deck Writer'
    assert result['note'].startswith(told)


def test_the_note_comes_before_the_long_result(make_service):
    keys = list(run(make_service()))
    assert keys.index('note') < keys.index('result')


def test_braces_in_a_name_are_plain_text(make_service):
    assert '{0} {name}' in run(make_service(agent={'name': '{0} {name}'}))['note']


def test_a_proposal_stored_before_the_agent_was_kept_still_applies(make_service):
    service = make_service()
    proposal = propose_run(service)
    service.store.update(proposal['changeset_id'], run=None)
    assert service.apply(proposal['changeset_id'])['summary'] == '**Ran operation "post_elitea_core_predict"**'


def test_another_operation_with_a_version_id_is_not_a_run(make_service):
    service = make_service()
    proposal = service.propose('operation', 'call', {'version_id': VERSION_ID},
                               entity_id='put_elitea_core_conversation')
    result = service.apply(proposal['changeset_id'])
    assert proposal['summary'] == 'Run operation "put_elitea_core_conversation"'
    assert not {'run', 'note'} & (set(proposal) | set(result))
    assert [op for op, _ in service.calls] == ['op:put_elitea_core_conversation']


def test_the_prompt_lets_the_builder_run_an_agent_only_on_request(builder):
    prompt = ' '.join(builder.prompts.BUILDER_CORE_PROMPT.split())
    assert 'only when the user clearly asks to create, change, inspect, list, delete or run' in prompt
    assert 'Prefer run_agent if it offers the agent.' in prompt
    assert 'For a run, follow its note.' in prompt
