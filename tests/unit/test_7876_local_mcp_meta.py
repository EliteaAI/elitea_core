"""#7876: a local MCP toolkit is recognised by its ``meta``, not by its type, so it can share a built-in's name.

New rows carry ``meta.local_mcp``; rows saved before it carry ``meta.mcp`` with the MCP schema's ``categories``.
"""
import importlib.util
import pathlib

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]


@pytest.fixture(scope='module')
def toolkit_meta():
    spec = importlib.util.spec_from_file_location('toolkit_meta_7876', PLUGIN_ROOT / 'utils' / 'toolkit_meta.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestIsLocalMcp:
    @pytest.mark.parametrize('meta', [
        {'local_mcp': True},
        {'local_mcp': True, 'mcp': True, 'categories': ['MCP']},
        {'mcp': True, 'categories': ['MCP']},
        {'mcp': True, 'categories': ('MCP',)},
    ])
    def test_the_marker_or_the_legacy_signature_is_a_local_mcp(self, toolkit_meta, meta):
        assert toolkit_meta.is_local_mcp(meta) is True

    @pytest.mark.parametrize('meta', [
        {},
        {'local_mcp': 'true'},
        {'local_mcp': False, 'mcp': True},
        {'mcp': True},
        {'mcp': True, 'categories': ['mcp']},
        {'mcp': True, 'categories': ['MCP', 'Other']},
        {'mcp': True, 'categories': 'MCP'},
        {'mcp': 'true', 'categories': ['MCP']},
        {'categories': ['MCP']},
    ])
    def test_a_built_in_a_prebuilt_or_a_name_inferred_mcp_flag_is_not(self, toolkit_meta, meta):
        assert toolkit_meta.is_local_mcp(meta) is False

    @pytest.mark.parametrize('meta', [None, [], 'local_mcp', True])
    def test_meta_that_is_not_a_dict_is_not(self, toolkit_meta, meta):
        assert toolkit_meta.is_local_mcp(meta) is False


class TestWithLocalMcp:
    def test_a_decided_local_mcp_gets_the_marker_and_keeps_the_rest(self, toolkit_meta):
        meta = {'mcp': True, 'categories': ['MCP'], 'icon_meta': {'name': 'x'}}

        assert toolkit_meta.with_local_mcp(meta, True) == {**meta, 'local_mcp': True}
        assert 'local_mcp' not in meta

    @pytest.mark.parametrize('claim', [
        {'local_mcp': True},
        {'local_mcp': True, 'mcp': True, 'categories': ['MCP']},
        {'mcp': True, 'categories': ['MCP']},
    ])
    def test_a_refused_claim_is_dropped_whichever_way_it_was_made(self, toolkit_meta, claim):
        decided = toolkit_meta.with_local_mcp({**claim, 'icon_meta': {'name': 'x'}}, False)

        assert toolkit_meta.is_local_mcp(decided) is False
        assert decided['icon_meta'] == {'name': 'x'}

    def test_a_prebuilt_rows_mcp_flag_is_left_alone(self, toolkit_meta):
        meta = {'mcp': True, 'categories': ['mcp']}

        assert toolkit_meta.with_local_mcp(meta, False) == meta

    @pytest.mark.parametrize('meta', [None, {}])
    def test_always_a_dict(self, toolkit_meta, meta):
        assert toolkit_meta.with_local_mcp(meta, False) == {}
        assert toolkit_meta.with_local_mcp(meta, True) == {'local_mcp': True}


class TestStripDropsTheLegacySignature:
    """A refused claim leaves nothing a later ``meta.mcp`` could turn back into the legacy signature."""

    @pytest.mark.parametrize('claim', [
        {'mcp': True, 'categories': ['MCP']},
        {'mcp': True, 'categories': ('MCP',)},
        {'local_mcp': True, 'categories': ['MCP']},
        {'local_mcp': True, 'mcp': True, 'categories': ['MCP']},
        {'categories': ['MCP']},
    ])
    def test_the_mcp_categories_and_flag_are_dropped(self, toolkit_meta, claim):
        decided = toolkit_meta.with_local_mcp({**claim, 'icon_meta': {'name': 'x'}}, False)

        assert decided == {'icon_meta': {'name': 'x'}}
        assert toolkit_meta.is_local_mcp({**decided, 'mcp': True}) is False

    @pytest.mark.parametrize('categories', [['mcp'], ['MCP', 'x'], 'MCP'])
    def test_other_categories_and_their_mcp_flag_are_kept(self, toolkit_meta, categories):
        meta = {'mcp': True, 'categories': categories}

        assert toolkit_meta.with_local_mcp(meta, False) == meta
