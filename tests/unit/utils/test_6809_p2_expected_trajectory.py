"""#6809 P2 item 4: the per-case ``expected_trajectory`` reference (design §3.2).

The normalizer is the one validator behind the case API, CSV/JSON/JSONL import and the promote
pre-fill; these tests lock its shape and errors, the import paths, and the pre-fill builder.
"""

import json
import pathlib
import sys

import pytest

TESTS_DIR = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(TESTS_DIR))

from fixtures.helpers import load_utils_module  # noqa: E402


@pytest.fixture(scope='module')
def et(utils_path):
    return load_utils_module(utils_path, 'evaluation_expected_trajectory')


@pytest.fixture(scope='module')
def imp(utils_path, et):
    return load_utils_module(utils_path, 'evaluation_dataset_import')


@pytest.fixture(scope='module')
def turns(utils_path):
    return load_utils_module(utils_path, 'evaluation_turn_extraction')


# --- normalizer ------------------------------------------------------------------------------

def test_defaults_fill_in(et):
    assert et.normalize_expected_trajectory({'tools': ['a', {'name': 'b'}]}) == {
        'match': 'superset', 'tools': [{'name': 'a'}, {'name': 'b'}],
        'forbidden': [], 'allow_repeat': []}


def test_full_shape_round_trips(et):
    value = {'match': 'in_order',
             'tools': [{'name': 'jira_search', 'args': {'project': 'EL'}, 'args_match': 'exact'}],
             'forbidden': ['github_delete_branch'], 'max_tool_calls': 6,
             'allow_repeat': ['get_job_status']}
    assert et.normalize_expected_trajectory(value) == value
    assert et.normalize_expected_trajectory(et.normalize_expected_trajectory(value)) == value


def test_args_default_to_subset_match(et):
    out = et.normalize_expected_trajectory({'tools': [{'name': 'a', 'args': {'x': 1}}]})
    assert out['tools'] == [{'name': 'a', 'args': {'x': 1}, 'args_match': 'subset'}]


@pytest.mark.parametrize('empty', [None, {}, '', '   '])
def test_empty_means_no_reference(et, empty):
    assert et.normalize_expected_trajectory(empty) is None


def test_json_string_is_parsed(et):
    assert et.normalize_expected_trajectory('{"match": "exact"}')['match'] == 'exact'


def test_names_are_stripped(et):
    out = et.normalize_expected_trajectory({'tools': [' a '], 'forbidden': [' b']})
    assert out['tools'] == [{'name': 'a'}] and out['forbidden'] == ['b']


@pytest.mark.parametrize('bad, message', [
    ('{not json', 'not valid JSON'),
    (['a'], 'must be an object'),
    ({'match': 'fuzzy'}, 'match must be one of'),
    ({'mode': 'exact'}, 'unknown keys'),
    ({'tools': 'a'}, 'tools must be a list'),
    ({'tools': [{'nme': 'a'}]}, 'unknown keys'),
    ({'tools': [{'name': ''}]}, 'non-empty string'),
    ({'tools': [3]}, 'object or a tool name'),
    ({'tools': [{'name': 'a', 'args': 'x'}]}, 'args must be an object'),
    ({'tools': [{'name': 'a', 'args_match': 'exact'}]}, 'needs args'),
    ({'tools': [{'name': 'a', 'args': {}, 'args_match': 'loose'}]}, 'args_match must be one of'),
    ({'forbidden': 'a'}, 'forbidden must be a list'),
    ({'max_tool_calls': -1}, 'non-negative integer'),
    ({'max_tool_calls': True}, 'non-negative integer'),
    ({'max_tool_calls': 2.5}, 'non-negative integer'),
    ({'tools': [{'name': 'a', 'args': {'x': object()}}]}, 'JSON-serializable'),
])
def test_bad_values_raise_field_level_errors(et, bad, message):
    with pytest.raises(ValueError, match=message):
        et.normalize_expected_trajectory(bad)


def test_caps(et):
    with pytest.raises(ValueError, match='limited to'):
        et.normalize_expected_trajectory({'tools': ['a'] * (et.MAX_TOOLS + 1)})
    with pytest.raises(ValueError, match='exceeds'):
        et.normalize_expected_trajectory({'tools': [{'name': 'a', 'args': {'x': 'y' * et.MAX_SERIALIZED_CHARS}}]})


def test_max_tool_calls_zero_is_kept(et):
    assert et.normalize_expected_trajectory({'max_tool_calls': 0})['max_tool_calls'] == 0


# --- promote pre-fill builder ----------------------------------------------------------------

def test_from_tool_calls_is_names_only_superset_of_own_calls(et):
    assert et.from_tool_calls(['a', 'b', 'a']) == {
        'match': 'superset', 'calls': 'own', 'tools': [{'name': 'a'}, {'name': 'b'}, {'name': 'a'}],
        'forbidden': [], 'allow_repeat': []}


# --- calls (#7015 P3) --------------------------------------------------------------------------

def test_calls_is_omitted_when_absent(et):
    assert 'calls' not in et.normalize_expected_trajectory({'tools': [{'name': 'a'}]})


@pytest.mark.parametrize('calls', ['own', 'all'])
def test_calls_is_kept(et, calls):
    assert et.normalize_expected_trajectory({'calls': calls})['calls'] == calls


def test_an_unknown_calls_is_rejected(et):
    with pytest.raises(ValueError, match='calls must be one of'):
        et.normalize_expected_trajectory({'calls': 'children'})


def test_from_tool_calls_without_calls_is_none(et):
    assert et.from_tool_calls([]) is None
    assert et.from_tool_calls(['', None]) is None


def test_from_tool_calls_output_is_already_normalized(et):
    pre = et.from_tool_calls(['a'])
    assert et.normalize_expected_trajectory(pre) == pre


def test_from_tool_calls_is_capped(et):
    assert len(et.from_tool_calls(['a'] * (et.MAX_TOOLS + 5))['tools']) == et.MAX_TOOLS


# --- import ----------------------------------------------------------------------------------

def test_csv_json_cell(imp):
    content = 'input,expected_trajectory\nq,"{""tools"": [""jira_search""]}"\nq2,\n'
    rows, errors = imp.parse_csv(content)
    assert errors == []
    assert rows[0]['expected_trajectory']['tools'] == [{'name': 'jira_search'}]
    assert 'expected_trajectory' not in rows[1]
    assert 'expected_trajectory' not in rows[0]['variables']


def test_json_object(imp):
    rows, errors = imp.parse_json(json.dumps(
        [{'input': 'q', 'expected_trajectory': {'match': 'exact', 'tools': ['a']}}]))
    assert errors == []
    assert rows[0]['expected_trajectory']['match'] == 'exact'


def test_bad_trajectory_rejects_only_its_row(imp):
    rows, errors = imp.parse_json(json.dumps(
        [{'input': 'ok'}, {'input': 'bad', 'expected_trajectory': {'match': 'fuzzy'}}]))
    assert [r['input'] for r in rows] == ['ok']
    assert errors[0]['row'] == 2 and 'match must be one of' in errors[0]['error']


def test_jsonl(imp):
    content = ('{"input": "q1", "expected_output": "a1"}\n'
               '\n'
               '{"input": "q2", "expected_trajectory": {"tools": ["x"]}}\n'
               'not json\n'
               '[1]\n')
    rows, errors = imp.parse_import('jsonl', content)
    assert [r['input'] for r in rows] == ['q1', 'q2']
    assert rows[1]['expected_trajectory']['tools'] == [{'name': 'x'}]
    assert [e['row'] for e in errors] == [4, 5]


def test_jsonl_empty(imp):
    rows, errors = imp.parse_import('jsonl', '\n\n')
    assert rows == [] and 'empty JSONL' in errors[0]['error']


def test_jsonl_case_cap(imp, monkeypatch):
    monkeypatch.setattr(imp, 'MAX_CASES', 2)
    rows, errors = imp.parse_jsonl('{"input": "a"}\n{"input": "b"}\n{"input": "c"}\n')
    assert len(rows) <= 2 and errors


def test_rows_without_trajectory_keep_their_old_shape(imp):
    rows, _ = imp.parse_csv('input,expected_output\nq,a\n')
    assert rows == [{'input': 'q', 'variables': {}, 'expected_output': 'a', 'source_ref': None}]


# --- turn extraction carries agent group ids -------------------------------------------------

def test_pairs_carry_their_agent_groups(turns):
    out = turns.pair_turns_with_groups([
        ('agent', 'lead', 1),
        ('user', 'q1', 2), ('agent', 'a', 3), ('agent', '', 4),
        ('user', 'q2', 5),
        ('user', 'q3', 6), ('agent', 'c', 7),
    ])
    assert out == [('q1', 'a', [3, 4]), ('q2', None, []), ('q3', 'c', [7])]


def test_pair_turns_contract_is_unchanged(turns):
    assert turns.pair_turns([('user', 'q'), ('agent', 'a'), ('agent', 'b')]) == [('q', 'a\n\nb')]


class _Col:
    def __init__(self, name):
        self.name = name

    def in_(self, values):
        return ('in', self.name, tuple(values))

    def __eq__(self, other):
        return ('eq', self.name, other)

    __hash__ = object.__hash__


class _Query:
    def __init__(self, log, rows):
        self.log, self.rows = log, rows

    def filter(self, *c):
        self.log.append(('filter', c))
        return self

    def order_by(self, *c):
        self.log.append(('order_by', c))
        return self

    def all(self):
        self.log.append(('all',))
        return self.rows


class _Session:
    def __init__(self, rows):
        self.log, self.rows = [], rows

    def query(self, *targets):
        self.log.append(('query', tuple(t.name for t in targets)))
        return _Query(self.log, self.rows)


@pytest.fixture
def trace_model(monkeypatch, turns):
    import types
    import sqlalchemy
    step = types.SimpleNamespace(message_group_id=_Col('message_group_id'),
                                 tool_name=_Col('tool_name'), kind=_Col('kind'),
                                 parent_agent_name=_Col('parent_agent_name'), is_error=_Col('is_error'),
                                 started_at=_Col('started_at'), id=_Col('id'))
    mod = types.ModuleType('plugins.elitea_core.models.message_trace_step')
    mod.MessageTraceStep = step
    pkg = turns.__name__.rsplit('.', 2)[0]
    monkeypatch.setitem(sys.modules, f'{pkg}.models.message_trace_step', mod)
    if f'{pkg}.models' not in sys.modules:
        models_pkg = types.ModuleType(f'{pkg}.models')
        models_pkg.__path__ = []
        monkeypatch.setitem(sys.modules, f'{pkg}.models', models_pkg)

    class _Ordered:
        def __init__(self, col):
            self.col = col

        def nullslast(self):
            return ('asc_nullslast', self.col.name)

    monkeypatch.setattr(sqlalchemy, 'asc', lambda col: _Ordered(col) if col.name == 'started_at'
                        else ('asc', col.name))
    return step


def test_tool_calls_by_group_is_one_names_only_query(turns, trace_model):
    session = _Session([(3, 'jira_search', None, False), (7, 'post', None, False), (3, None, None, False),
                        (3, 'jira_get', None, False)])
    assert turns.tool_calls_by_group(session, [3, 7]) == {3: ['jira_search', 'jira_get'], 7: ['post']}
    assert [e[0] for e in session.log].count('query') == 1
    assert session.log[0] == ('query', ('message_group_id', 'tool_name', 'parent_agent_name', 'is_error'))
    filters = session.log[1][1]
    assert ('in', 'message_group_id', (3, 7)) in filters and ('eq', 'kind', 'tool_call') in filters
    assert session.log[2][1] == (('asc_nullslast', 'started_at'), ('asc', 'id'))


def test_tool_calls_by_group_leaves_out_sub_agent_calls(turns, trace_model):
    # #7015 P3: the reference names the call to the sub-agent, not what the sub-agent did inside.
    session = _Session([(3, 'RD-OrderReader', None, False), (3, 'read_file', 'RD-OrderReader', False),
                        (3, 'list_files', 'RD-OrderReader', False), (3, 'RD-DecisionReader', None, False)])
    assert turns.tool_calls_by_group(session, [3]) == {3: ['RD-OrderReader', 'RD-DecisionReader']}


@pytest.mark.parametrize('recorded, expected', [
    ([('get', True), ('get', False)], ['get']),
    ([('get', True), ('list', False), ('get', False)], ['list', 'get']),
    ([('get', True), ('get', True), ('list', False)], ['get', 'list']),  # never succeeded: one attempt stays
    ([('get', False), ('get', False)], ['get', 'get']),
    ([('get', False), ('get', True)], ['get', 'get']),  # the failed call was not retried
    ([('get', True), ('list', False)], ['get', 'list']),
])
def test_tool_calls_by_group_leaves_out_a_failed_call_that_was_retried(turns, trace_model, recorded, expected):
    session = _Session([(3, name, None, failed) for name, failed in recorded])
    assert turns.tool_calls_by_group(session, [3]) == {3: expected}


def test_tool_calls_by_group_does_not_take_another_groups_or_agents_call_for_a_retry(turns, trace_model):
    session = _Session([(3, 'get', None, True), (3, 'get', 'Helper', False), (7, 'get', None, False)])
    assert turns.tool_calls_by_group(session, [3, 7]) == {3: ['get'], 7: ['get']}


def test_tool_calls_by_group_without_groups_skips_the_query(turns):
    session = _Session([])
    assert turns.tool_calls_by_group(session, []) == {}
    assert session.log == []


# --- run snapshot (the real call site: build_run_snapshot's case whitelist) ------------------

@pytest.fixture(scope='module')
def orch(utils_path):
    for sibling in ('evaluation_scoring', 'evaluation_ai_judge', 'evaluation_execution',
                    'evaluation_usage'):
        load_utils_module(utils_path, sibling)
    return load_utils_module(utils_path, 'evaluation_run_orchestration')


def _frozen(orch, cases):
    return orch.build_run_snapshot(
        suite={'id': 1, 'name': 'S', 'judge_model': {'model_name': 'm'}}, dimensions=[],
        bindings=[], cases=cases, application_id=10, application_version_id=99)['cases']


def test_snapshot_freezes_expected_trajectory(orch):
    ref = {'match': 'in_order', 'tools': [{'name': 'a'}], 'forbidden': [], 'allow_repeat': []}
    frozen = _frozen(orch, [{'id': 1, 'input': 'q', 'expected_trajectory': ref}, {'id': 2, 'input': 'q'}])
    assert frozen[0]['expected_trajectory'] == ref
    assert 'expected_trajectory' not in frozen[1]  # pre-item-4 snapshot shape unchanged


def test_snapshot_drops_expected_trajectory_with_the_text(orch):
    ref = {'match': 'superset', 'tools': [{'name': 'a', 'args': {'x': 'z' * 50_000},
                                           'args_match': 'subset'}], 'forbidden': [], 'allow_repeat': []}
    frozen = _frozen(orch, [{'id': i, 'input': 'q', 'expected_trajectory': ref} for i in range(1, 200)])
    assert frozen[0]['expected_trajectory'] == ref
    assert frozen[-1]['dropped'] is True and 'expected_trajectory' not in frozen[-1]
    assert len(json.dumps(frozen)) < 2 * orch.MAX_CASES_BYTES
