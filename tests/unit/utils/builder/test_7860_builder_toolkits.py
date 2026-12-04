"""#7860: the Builder attaches toolkits to the pipelines and agents it creates, and refuses a tool node it can't connect.

Reproduces the dev runs of 2 Dec: "Pokemon Card 6388" was saved without its toolkit and with a guessed tool name, and
"Country Facts 6388" without its toolkit; both failed at their first run with "not found in the provided tools".
"""
import pytest
import yaml

PID = 13
POKEMON = {'id': 486, 'name': 'Pokemon api', 'type': 'openapi', 'settings': {'selected_tools': ['getPokemonByName']}}
COUNTRIES = {'id': 485, 'name': 'REST Countries', 'type': 'openapi',
             'settings': {'selected_tools': ['listOrSearchCountries', 'readByProperty']}}


def pipeline(toolkit_name='Pokemon api', tool='getPokemonByName'):
    return yaml.safe_dump({'entry_point': 'fetch', 'nodes': [
        {'id': 'fetch', 'type': 'toolkit', 'toolkit_name': toolkit_name, 'tool': tool, 'input': ['input'],
         'input_mapping': {'name': {'type': 'variable', 'value': 'input'}}, 'output': ['messages'],
         'transition': 'END'}]})


def _list_toolkits(rows, args):
    """GET tools/... as api/v2/tools.py answers it: newest first, `limit` default 10, `ids` lifts the limit."""
    ids = [int(i) for i in str(args.get('ids') or '').split(',') if i.strip()]
    if ids:
        rows = [r for r in rows if r['id'] in ids]
    limit = max(int(args.get('limit') or 10), len(ids))
    return {'rows': sorted(rows, key=lambda r: -r['id'])[:limit]}


class Calls:
    """The endpoints the Builder reads and writes, for one project with toolkits and one draft pipeline."""

    def __init__(self, attached=None, link_error=None, toolkits=None, list_error=None):
        self.writes = []
        self.link_error = link_error
        self.list_error = list_error
        self.toolkits = toolkits or [POKEMON, COUNTRIES]
        self.version = {'id': 690, 'name': 'base', 'status': 'draft', 'agent_type': 'pipeline', 'llm_settings': {},
                        'instructions': pipeline(), 'instructions_sha256': 'a' * 64, 'tools': attached or []}

    def __call__(self, op, args):
        if op == 'list_toolkits':
            if self.list_error:
                return {'error': self.list_error}
            return {'rows': []} if args.get('mcp') else _list_toolkits(self.toolkits, args)
        if op == 'get_application':
            return {'id': 476, 'name': 'Pokemon Card', 'versions': [{'id': 690, 'name': 'base', 'status': 'draft'}],
                    'version_details': {'id': 690, 'agent_type': 'pipeline'}}
        if op == 'get_version':
            return dict(self.version)
        self.writes.append((op, args))
        if op == 'link_toolkit':
            return {'error': self.link_error} if self.link_error else {'ok': True}
        if op == 'create_application':
            return {'id': 476, 'name': args['name'], 'versions': [{'id': 690, 'name': 'base'}]}
        if op == 'patch_instructions':
            return {'instructions_sha256': 'b' * 64}
        return {'ok': True}


def service(builder, calls):
    return builder.service.BuilderService(project_id=PID, user_id=5, call=calls, store=builder.service.MemoryStore(),
                                          catalog=builder.catalog.Catalog([]), can_write=True)


def create(svc, **changes):
    return svc.propose('pipeline', 'create', {'name': 'Pokemon Card', 'instructions': pipeline(), **changes})


def rules(result):
    return [e['message'].split(']')[0].strip('[') for e in result.get('errors', [])]


# ---- find shows the tool names ------------------------------------------------------------------------------------

def test_find_returns_each_toolkits_tool_names(builder):
    found = service(builder, Calls()).find('toolkit', 'pokemon')
    assert found['candidates'] == [{'id': 486, 'name': 'Pokemon api', 'tools': ['getPokemonByName']}]


# ---- create attaches the toolkits -----------------------------------------------------------------------------------

def test_create_with_toolkits_links_each_one_on_apply(builder):
    calls = Calls()
    svc = service(builder, calls)
    proposal = create(svc, toolkits=[486])
    assert proposal['status'] in ('ready', 'needs_confirmation'), proposal
    result = svc.apply(proposal['changeset_id'])
    assert result['status'] == 'applied' and result['attached_toolkits'] == ['Pokemon api']
    links = [a for op, a in calls.writes if op == 'link_toolkit']
    assert links == [{'tool_id': 486, 'entity_id': 476, 'entity_version_id': 690, 'entity_type': 'agent',
                      'has_relation': True}]
    assert 'Attached toolkits: Pokemon api' in result['summary']


def test_create_without_the_toolkit_is_refused(builder):
    result = create(service(builder, Calls()))
    assert result['status'] == 'invalid' and rules(result) == ['R37']
    assert 'toolkits' in result['errors'][0]['suggestion']


def test_a_guessed_tool_name_is_refused_with_the_real_ones(builder):
    result = service(builder, Calls()).propose('pipeline', 'create', {
        'name': 'Pokemon Card', 'instructions': pipeline(tool='get_pokemon'), 'toolkits': [486]})
    assert result['status'] == 'invalid' and rules(result) == ['R37']
    assert 'getPokemonByName' in result['errors'][0]['suggestion']


def test_an_unknown_toolkit_id_is_refused(builder):
    result = create(service(builder, Calls()), toolkits=[999])
    assert result['status'] == 'invalid' and 'no toolkit with id 999' in result['message']


@pytest.mark.parametrize('value', [['Pokemon api'], [True], 'x'])
def test_toolkits_must_be_ids(builder, value):
    assert create(service(builder, Calls()), toolkits=value)['status'] == 'invalid'


def test_toolkit_names_match_the_way_the_runtime_matches_them(builder):
    # the SDK ignores case, spaces and underscores (toolkit_identity_key)
    result = service(builder, Calls()).propose('pipeline', 'create', {
        'name': 'Pokemon Card', 'instructions': pipeline(toolkit_name='pokemon_api'), 'toolkits': [486]})
    assert result['status'] != 'invalid', result


def test_a_failed_link_is_reported_not_hidden(builder):
    calls = Calls(link_error='Toolkit is not available')
    svc = service(builder, calls)
    result = svc.apply(create(svc, toolkits=[486])['changeset_id'])
    assert result['status'] == 'partial' and result['not_attached'] == ['Pokemon api (Toolkit is not available)']
    assert result['chip']['id'] == 476  # the pipeline itself was saved and still opens


# ---- unknown create fields are refused, not dropped -------------------------------------------------------------------

def test_instructions_under_a_wrong_key_name_the_field(builder):
    result = service(builder, Calls()).propose('pipeline', 'create', {'name': 'P', 'yaml': pipeline()})
    assert result['status'] == 'invalid' and result['errors'] == [{'field': 'yaml', 'message': 'unknown field'}]


def test_tools_on_create_points_at_toolkits(builder):
    result = service(builder, Calls()).propose('pipeline', 'create', {'name': 'P', 'instructions': pipeline(),
                                                                      'tools': [486]})
    assert result['status'] == 'invalid' and 'toolkits: [<toolkit id>]' in result['message']


# ---- update ---------------------------------------------------------------------------------------------------------

def test_update_can_attach_a_missing_toolkit(builder):
    calls = Calls()  # the stored pipeline calls Pokemon api, which isn't attached
    svc = service(builder, calls)
    proposal = svc.propose('pipeline', 'update', {'toolkits': [486]}, entity_id=476, version_id=690)
    assert proposal['status'] in ('ready', 'needs_confirmation'), proposal
    result = svc.apply(proposal['changeset_id'])
    assert result['attached_toolkits'] == ['Pokemon api']
    assert [op for op, _ in calls.writes] == ['link_toolkit']  # nothing else is written


def test_an_already_attached_toolkit_is_not_linked_again(builder):
    calls = Calls(attached=[POKEMON])
    result = service(builder, calls).propose('pipeline', 'update', {'toolkits': [486]}, entity_id=476,
                                             version_id=690)
    assert result['status'] == 'unchanged'


def test_an_old_unconnected_node_does_not_block_an_unrelated_edit(builder):
    calls = Calls()  # already broken: Pokemon api is not attached
    doc = yaml.safe_load(calls.version['instructions'])
    doc['nodes'][0]['structured_output'] = False
    edited = yaml.safe_dump(doc)
    result = service(builder, calls).propose('pipeline', 'update', {'instructions': {'replace': edited}},
                                             entity_id=476, version_id=690)
    assert result['status'] != 'invalid', result


def test_a_new_node_on_an_unattached_toolkit_is_refused_on_update(builder):
    calls = Calls(attached=[POKEMON])
    doc = yaml.safe_load(calls.version['instructions'])
    doc['nodes'][0]['transition'] = 'country'
    doc['nodes'].append({'id': 'country', 'type': 'toolkit', 'toolkit_name': 'REST Countries',
                         'tool': 'readByProperty', 'input_mapping': {'value': {'type': 'fixed', 'value': 'FR'}},
                         'transition': 'END'})
    changes = {'instructions': {'replace': yaml.safe_dump(doc)}}
    refused = service(builder, calls).propose('pipeline', 'update', changes, entity_id=476, version_id=690)
    assert refused['status'] == 'invalid' and refused['errors'][0]['field'] == 'instructions.nodes.country.toolkit_name'
    accepted = service(builder, calls).propose('pipeline', 'update', {**changes, 'toolkits': [485]},
                                               entity_id=476, version_id=690)
    assert accepted['status'] != 'invalid', accepted


def test_read_reports_a_tool_node_whose_toolkit_is_not_attached(builder):
    check = service(builder, Calls()).read('pipeline', 476, 690)['pipeline_check']
    assert check['errors'][0]['field'] == 'instructions.nodes.fetch.toolkit_name'


def test_read_of_a_connected_pipeline_reports_nothing_about_tools(builder):
    check = service(builder, Calls(attached=[POKEMON])).read('pipeline', 476, 690)['pipeline_check']
    assert not any(e['message'].startswith('[R37]') for e in check['errors'])


def test_agents_can_attach_toolkits_too(builder):
    calls = Calls()
    svc = service(builder, calls)
    proposal = svc.propose('agent', 'create', {'name': 'Pokedex', 'description': 'Looks up pokemon.',
                                               'instructions': 'Answer.', 'toolkits': [486]})
    result = svc.apply(proposal['changeset_id'])
    assert result['attached_toolkits'] == ['Pokemon api']


def test_skills_cannot_take_toolkits(builder):
    result = service(builder, Calls()).propose('skill', 'create', {'name': 'x', 'description': 'd',
                                                                   'instructions': 'i', 'toolkits': [486]})
    assert result['status'] == 'invalid'


# ---- review of #817 ---------------------------------------------------------------------------------------------------

def test_an_older_toolkit_beyond_the_default_listing_limit_can_be_attached(builder):
    # 15 toolkits: the default listing (limit 10, newest first) doesn't include Pokemon api (486 is the oldest here)
    newer = [{'id': 1000 + i, 'name': f'Toolkit {i}', 'type': 'openapi', 'settings': {'selected_tools': ['x']}}
             for i in range(14)]
    calls = Calls(toolkits=[POKEMON] + newer)
    assert 486 not in [r['id'] for r in _list_toolkits(calls.toolkits, {})['rows']]  # the case the review describes
    result = create(service(builder, calls), toolkits=[486])
    assert result['status'] in ('ready', 'needs_confirmation'), result


def test_a_failed_toolkit_listing_is_reported_not_called_unknown(builder):
    result = create(service(builder, Calls(list_error='database is unavailable')), toolkits=[486])
    assert result == {'status': 'error', 'message': 'database is unavailable'}


def test_proposals_that_differ_only_in_toolkits_are_separate_changesets(builder):
    calls = Calls()
    svc = service(builder, calls)
    first = svc.propose('pipeline', 'update', {'toolkits': [486]}, entity_id=476, version_id=690)
    second = svc.propose('pipeline', 'update', {'toolkits': [485]}, entity_id=476, version_id=690)
    assert first['changeset_id'] != second['changeset_id']
    svc.apply(second['changeset_id'])
    assert [a['tool_id'] for op, a in calls.writes if op == 'link_toolkit'] == [485]


def test_the_same_proposal_repeated_keeps_its_changeset(builder):
    # re-issued when a HITL card resumes the run: still one changeset
    svc = service(builder, Calls())
    first = svc.propose('pipeline', 'update', {'toolkits': [486]}, entity_id=476, version_id=690)
    again = svc.propose('pipeline', 'update', {'toolkits': [486]}, entity_id=476, version_id=690)
    assert first['changeset_id'] == again['changeset_id']


def test_a_node_naming_the_toolkit_type_is_refused(builder):
    # the runtime matches toolkit_name against the toolkit's name only: "openapi" (its type) would not connect
    result = service(builder, Calls()).propose('pipeline', 'create', {
        'name': 'Pokemon Card', 'instructions': pipeline(toolkit_name='openapi'), 'toolkits': [486]})
    assert result['status'] == 'invalid' and rules(result) == ['R37']
    assert result['errors'][0]['field'] == 'instructions.nodes.fetch.toolkit_name'
    assert 'Pokemon api' in result['errors'][0]['suggestion']


# ---- review of #831 ---------------------------------------------------------------------------------------------------

def test_an_agents_already_attached_toolkit_is_not_linked_again(builder):
    calls = Calls(attached=[POKEMON])
    calls.version['agent_type'] = 'openai'
    calls.version['instructions'] = 'Answer questions about pokemon.'
    result = service(builder, calls).propose('agent', 'update', {'toolkits': [486]}, entity_id=476, version_id=690)
    assert result['status'] == 'unchanged'
    assert not [op for op, _ in calls.writes if op == 'link_toolkit']


def _with_schemas(builder, calls, schemas):
    asked = []

    def lookup(types_):
        asked.append(sorted(types_))
        return schemas
    return builder.service.BuilderService(project_id=PID, user_id=5, call=calls, store=builder.service.MemoryStore(),
                                          catalog=builder.catalog.Catalog([]), can_write=True,
                                          tool_schemas=lookup), asked


POKEMON_SCHEMA = {'openapi': {'getPokemonByName': {'properties': {'name': {}}, 'required': ['name']}}}


def wrong_parameter():
    doc = yaml.safe_load(pipeline())
    doc['nodes'][0]['input_mapping'] = {'pokemon': {'type': 'variable', 'value': 'input'}}  # real one is `name`
    return yaml.safe_dump(doc)


def test_parameters_are_checked_for_a_toolkit_attached_by_the_same_create(builder):
    svc, asked = _with_schemas(builder, Calls(), POKEMON_SCHEMA)
    result = svc.propose('pipeline', 'create', {'name': 'Pokemon Card', 'instructions': wrong_parameter(),
                                                'toolkits': [486]})
    assert asked == [['openapi']]
    assert result['status'] == 'invalid' and 'R36' in rules(result)


def test_parameters_are_checked_for_a_toolkit_attached_by_the_same_update(builder):
    svc, _ = _with_schemas(builder, Calls(), POKEMON_SCHEMA)  # nothing attached yet
    result = svc.propose('pipeline', 'update', {'instructions': {'replace': wrong_parameter()}, 'toolkits': [486]},
                         entity_id=476, version_id=690)
    assert result['status'] == 'invalid' and 'R36' in rules(result)


def test_the_right_parameter_on_a_newly_attached_toolkit_passes(builder):
    svc, _ = _with_schemas(builder, Calls(), POKEMON_SCHEMA)
    result = svc.propose('pipeline', 'create', {'name': 'Pokemon Card', 'instructions': pipeline(),
                                                'toolkits': [486]})
    assert result['status'] != 'invalid', result


def test_playbook_tells_the_model_to_attach_and_not_guess(builder):
    text = builder.prompts.playbook('pipeline')
    assert '"toolkits": [<id>]' in text and 'never a guess' in text and 'partial' in text
