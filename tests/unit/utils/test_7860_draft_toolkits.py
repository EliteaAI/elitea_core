"""#7860: Build / Edit with AI offer the toolkit the user names, with its tool names.

On dev (project 13, 187 toolkits) "...gets it with the Pokemon api toolkit..." offered five bitbucket-like toolkits and
not "Pokemon api", so the draft had a toolkit node on a toolkit it never saw, a guessed tool and no suggested toolkit.
"""
import sys
import types

import pytest

from test_7388_draft_skill_limit import PKG, PROJECT, _Query, _load  # noqa: E402  (same loader and fakes)

POKEMON_REQUEST = ("A pipeline that takes a pokemon name from the user, gets it with the Pokemon api toolkit, "
                   "then writes a short card with the pokemon's name, height and weight.")


def toolkit(id_, name, type_='openapi', tools=(), description=''):
    return types.SimpleNamespace(id=id_, type=type_, name=name, description=description,
                                 settings={'selected_tools': list(tools)})


# Six toolkits whose names or descriptions share more words with the request than "Pokemon api" does
NOISE = [toolkit(100 + i, f'bitbucket openapi {i}', description='get the name from the user with a short api card')
         for i in range(6)]
POKEMON = toolkit(486, 'Pokemon api', tools=['getPokemonByName'])


class _Session:
    def __init__(self, toolkit_rows):
        self.toolkit_rows = toolkit_rows

    def __call__(self, project_id):
        return self

    def query(self, first, *rest):
        if first is sys.modules[f'{PKG}.models.elitea_tools'].EliteATool.id:
            return _Query(self.toolkit_rows)
        return _Query([])


@pytest.fixture
def resources():
    def run(rows, request=POKEMON_REQUEST):
        module = _load(_Session(rows))
        toolkits, *_ = module.fetch_project_resources(PROJECT, request, 6)
        return module, toolkits
    return run


def test_a_toolkit_named_in_the_request_is_offered_first(resources):
    _, toolkits = resources(NOISE + [POKEMON])
    assert toolkits[0]['name'] == 'Pokemon api'


def test_without_the_name_the_best_token_matches_still_lead(resources):
    _, toolkits = resources(NOISE + [POKEMON], request='a pipeline that gets the name from the user')
    assert toolkits[0]['name'].startswith('bitbucket')


def test_each_toolkit_carries_its_tool_names(resources):
    _, toolkits = resources([POKEMON])
    assert toolkits[0]['tools'] == ['getPokemonByName']


def test_the_prompt_lists_the_tool_names(resources):
    module, toolkits = resources([POKEMON, toolkit(7, 'All tools', tools=[])])
    lines = module._format_toolkit_lines(toolkits)
    assert any('name="Pokemon api"  tools=[getPokemonByName]' in line for line in lines)
    assert any('name="All tools"' in line and 'tools=' not in line for line in lines)  # lists none: nothing added


def test_a_long_tool_list_is_cut(resources):
    module, toolkits = resources([toolkit(8, 'Big', tools=[f't{i}' for i in range(40)])])
    line = module._format_toolkit_lines(toolkits)[0]
    assert 't29' in line and 't30' not in line and ', ...]' in line


@pytest.mark.parametrize('settings', [None, {}, {'selected_tools': None}, {'selected_tools': ['a', 3]}, 'x'])
def test_odd_settings_never_break_the_listing(resources, settings):
    row = toolkit(9, 'Odd')
    row.settings = settings
    _, toolkits = resources([row])
    assert toolkits[0]['tools'] in ([], ['a'])
