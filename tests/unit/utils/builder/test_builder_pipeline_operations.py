"""A pipeline written through a raw operation gets the checks of propose('pipeline').

Reproduces stage2 chat 869 (project 4, 9 Dec): asked for "an echo pipeline without LLMs", the Builder called the
create operation `post_elitea_core_applications` with the nodes under `pipeline_settings` and no `instructions`. The
platform accepted it (201) and pipeline 197 was saved with no nodes. propose('pipeline') refuses that, the operation
path didn't.
"""
import pytest

PID = 4
APPS = {'value': 'post_elitea_core_applications', 'method': 'POST',
        'path': '/api/v2/elitea_core/applications/{mode}/{project_id}', 'tags': ['elitea_core/applications'],
        'description': 'USE to create a brand-new agent or pipeline from scratch.',
        'args_schema': {'type': 'object', 'properties': {
            'project_id': {'type': 'integer'}, 'name': {'type': 'string'}, 'description': {'type': 'string'},
            'versions': {'type': 'array'}}, 'required': ['project_id', 'name', 'versions']}}
VERSIONS = {'value': 'post_elitea_core_versions', 'method': 'POST',
            'path': '/api/v2/elitea_core/versions/{mode}/{project_id}/{application_id}',
            'tags': ['elitea_core/applications'], 'description': 'USE to add a new draft version.',
            'args_schema': {'type': 'object', 'properties': {
                'project_id': {'type': 'integer'}, 'application_id': {'type': 'integer'},
                'name': {'type': 'string'}, 'agent_type': {'type': 'string'}, 'instructions': {'type': 'string'},
                'pipeline_settings': {'type': 'object'}}, 'required': ['project_id', 'application_id', 'name']}}
VERSION_PUT = {'value': 'put_elitea_core_version', 'method': 'PUT',
               'path': '/api/v2/elitea_core/version/{mode}/{project_id}/{application_id}/{version_id}',
               'tags': ['elitea_core/applications'], 'description': 'USE to modify non-instruction fields.',
               'args_schema': {'type': 'object', 'properties': {
                   'project_id': {'type': 'integer'}, 'application_id': {'type': 'integer'},
                   'version_id': {'type': 'integer'}, 'agent_type': {'type': 'string'},
                   'instructions': {'type': 'string'}, 'pipeline_settings': {'type': 'object'}},
                   'required': ['project_id', 'application_id', 'version_id']}}

ECHO_NODES = {'entry_point': 'echo_node', 'state': {'input': {'type': 'str'}, 'messages': {'type': 'list'}},
              'nodes': [{'id': 'echo_node', 'type': 'state_modifier', 'input': ['input'], 'output': ['messages'],
                         'template': '{{ input }}', 'transition': 'END'}]}
ECHO_YAML = """entry_point: echo
nodes:
  - id: echo
    type: code
    input: [input]
    output: [messages]
    structured_output: true
    code:
      type: fixed
      value: |
        text = elitea_state.get("input", "")
        {"messages": [{"role": "assistant", "content": text}]}
    transition: END
"""


class Calls:
    def __init__(self):
        self.writes = []

    def __call__(self, op, args):
        self.writes.append((op, args))
        return {'id': 197, 'name': args.get('name'), 'versions': [{'id': 263, 'name': 'base'}]}


def service(builder, calls):
    return builder.service.BuilderService(project_id=PID, user_id=7, call=calls, store=builder.service.MemoryStore(),
                                          catalog=builder.catalog.Catalog([APPS, VERSIONS, VERSION_PUT]),
                                          can_write=True)


def create(builder, calls, version):
    return service(builder, calls).propose('operation', 'call', {
        'name': 'echo', 'description': 'Echo without LLMs',
        'versions': [{'name': 'base', 'agent_type': 'pipeline', 'llm_settings': {}, **version}]},
        entity_id='post_elitea_core_applications')


def test_the_stage2_call_is_refused_not_saved_empty(builder):
    calls = Calls()
    result = create(builder, calls, {'pipeline_settings': ECHO_NODES})
    assert result['status'] == 'invalid'
    assert result['errors'][0]['field'] == 'versions[0].pipeline_settings'
    assert 'instructions' in result['errors'][0]['message']
    assert "type 'pipeline'" in result['message']  # points the model back to propose('pipeline')
    assert calls.writes == []


def test_a_pipeline_create_without_yaml_is_refused(builder):
    result = create(builder, Calls(), {})
    assert result['status'] == 'invalid'
    assert result['errors'] == [{'field': 'versions[0].instructions', 'message': 'a pipeline needs its YAML here'}]


def test_yaml_that_would_not_run_is_refused_with_the_validator_findings(builder):
    result = create(builder, Calls(), {'instructions': 'nodes:\n  - id: a\n    type: llm\n'})  # no entry_point
    assert result['status'] == 'invalid'
    assert any(e['field'].startswith('versions[0].instructions') for e in result['errors'])


def test_a_working_pipeline_passes(builder):
    calls = Calls()
    svc = service(builder, calls)
    proposal = svc.propose('operation', 'call', {
        'name': 'echo', 'versions': [{'name': 'base', 'agent_type': 'pipeline', 'instructions': ECHO_YAML}]},
        entity_id='post_elitea_core_applications')
    assert proposal['status'] in ('ready', 'needs_confirmation'), proposal
    svc.apply(proposal['changeset_id'])
    assert calls.writes[-1][0] == 'op:post_elitea_core_applications'


def test_a_trigger_in_pipeline_settings_is_fine(builder):
    proposal = create(builder, Calls(), {'instructions': ECHO_YAML,
                                         'pipeline_settings': {'trigger': {'type': 'chat'}}})
    assert proposal['status'] in ('ready', 'needs_confirmation'), proposal


def test_agents_through_the_operation_are_untouched(builder):
    proposal = service(builder, Calls()).propose('operation', 'call', {
        'name': 'helper', 'versions': [{'name': 'base', 'agent_type': 'openai', 'instructions': ''}]},
        entity_id='post_elitea_core_applications')
    assert proposal['status'] in ('ready', 'needs_confirmation'), proposal


@pytest.mark.parametrize('op_id,args', [
    ('post_elitea_core_versions', {'application_id': 197, 'name': 'v2', 'agent_type': 'pipeline',
                                   'pipeline_settings': ECHO_NODES}),
    ('put_elitea_core_version', {'application_id': 197, 'version_id': 263, 'agent_type': 'pipeline',
                                 'pipeline_settings': ECHO_NODES}),
])
def test_version_operations_get_the_same_check(builder, op_id, args):
    result = service(builder, Calls()).propose('operation', 'call', args, entity_id=op_id)
    assert result['status'] == 'invalid' and result['errors'][0]['field'] == 'pipeline_settings'


def test_a_settings_only_version_update_keeps_the_stored_yaml(builder):
    proposal = service(builder, Calls()).propose('operation', 'call', {
        'application_id': 197, 'version_id': 263, 'agent_type': 'pipeline',
        'pipeline_settings': {'trigger': {'type': 'schedule'}}}, entity_id='put_elitea_core_version')
    assert proposal['status'] in ('ready', 'needs_confirmation'), proposal


class StoredAs(Calls):
    """A platform whose stored version 263 has the given agent_type."""
    def __init__(self, agent_type):
        super().__init__()
        self.agent_type = agent_type

    def __call__(self, op, args):
        if op == 'get_version':
            return {'id': 263, 'agent_type': self.agent_type, 'instructions': ECHO_YAML}
        return super().__call__(op, args)


def test_a_version_update_without_agent_type_is_checked_by_the_stored_type(builder):
    # PR #874 review: put_elitea_core_version sends only what changes, so agent_type is often left out.
    result = service(builder, StoredAs('pipeline')).propose('operation', 'call', {
        'application_id': 197, 'version_id': 263, 'instructions': 'nodes:\n  - id: a\n    type: llm\n'},
        entity_id='put_elitea_core_version')
    assert result['status'] == 'invalid'
    assert any(e['field'].startswith('instructions') for e in result['errors'])


def test_graph_keys_in_pipeline_settings_are_refused_whatever_the_type(builder):
    result = service(builder, StoredAs(None)).propose('operation', 'call', {
        'application_id': 197, 'version_id': 263, 'pipeline_settings': ECHO_NODES},
        entity_id='put_elitea_core_version')
    assert result['status'] == 'invalid' and result['errors'][0]['field'] == 'pipeline_settings'


def test_an_agent_version_update_without_agent_type_is_untouched(builder):
    proposal = service(builder, StoredAs('openai')).propose('operation', 'call', {
        'application_id': 197, 'version_id': 263, 'instructions': 'You are a helper.'},
        entity_id='put_elitea_core_version')
    assert proposal['status'] in ('ready', 'needs_confirmation'), proposal
