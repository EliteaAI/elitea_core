"""#7590: the platform's Artifact Files settings (admin configuration) travel with each run as internal tools markers.

Read live from `this.descriptor.config`, so each test swaps the config in place.
"""
import json
import pathlib
import types

import pytest

from unit._tool_spend_loader import load

cf = load("utils/artifact_files_utils.py")

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]


@pytest.fixture
def config(monkeypatch):
    cfg = {}
    monkeypatch.setattr(cf, "this", types.SimpleNamespace(descriptor=types.SimpleNamespace(config=cfg)))
    return cfg


def test_on_with_a_maximum_of_4_when_nothing_is_configured(config):
    assert cf.get_artifact_files_settings() == (True, 4)


@pytest.mark.parametrize('section,expected', [
    ({'enabled': False}, (False, 4)),
    ({'enabled': True, 'max_files': 7}, (True, 7)),
    ({'max_files': '12'}, (True, 12)),
    ({'max_files': 0}, (True, 1)),
    ({'max_files': 500}, (True, 50)),
    ({'max_files': 'many'}, (True, 4)),
    ({'max_files': None}, (True, 4)),
    ({'max_files': True}, (True, 4)),
])
def test_values_are_read_and_clamped(config, section, expected):
    config['artifact_files'] = section
    assert cf.get_artifact_files_settings() == expected


def test_a_non_mapping_section_falls_back_to_the_defaults(config):
    config['artifact_files'] = 'off'
    assert cf.get_artifact_files_settings() == (True, 4)


def test_unreadable_config_keeps_the_defaults(monkeypatch):
    class Broken:
        @property
        def descriptor(self):
            raise RuntimeError('no module')
    monkeypatch.setattr(cf, "this", Broken())
    assert cf.get_artifact_files_settings() == (True, 4)


def test_marker_replaces_an_earlier_one_and_keeps_other_tools():
    tools = ['ask_user', 'artifact_files_max:3', 'artifact_files_disabled']
    assert cf.with_artifact_files_marker(tools, True, 9) == ['ask_user', 'artifact_files_max:9']
    assert cf.with_artifact_files_marker(tools, False, 9) == ['ask_user', 'artifact_files_disabled']
    assert tools == ['ask_user', 'artifact_files_max:3', 'artifact_files_disabled']


def test_payload_gets_the_marker_on_every_list_the_runtime_reads(config):
    config['artifact_files'] = {'enabled': False}
    payload = {
        'internal_tools': ['planner'],
        'meta': {'internal_tools': ['planner'], 'step_limit': 3},
        'application': {'version_details': {'meta': {'internal_tools': None}}},
    }
    cf.apply_artifact_files_settings(payload)
    assert payload['internal_tools'] == ['planner', 'artifact_files_disabled']
    assert payload['meta'] == {'internal_tools': ['planner', 'artifact_files_disabled'], 'step_limit': 3}
    assert payload['application']['version_details']['meta']['internal_tools'] == ['artifact_files_disabled']


def test_a_run_not_allowed_the_tool_gets_it_off_while_the_platform_has_it_on(config):
    payload = {'internal_tools': ['planner'], 'meta': {'internal_tools': []}}
    cf.apply_artifact_files_settings(payload, allowed=False)
    assert payload == {
        'internal_tools': ['planner', 'artifact_files_disabled'], 'meta': {'internal_tools': ['artifact_files_disabled']},
    }


def test_payload_without_metas_still_gets_the_root_list(config):
    payload = {}
    cf.apply_artifact_files_settings(payload)
    assert payload == {'internal_tools': ['artifact_files_max:4']}


def test_predict_payload_applies_the_settings_after_the_internal_tools_are_built():
    source = (PLUGIN_ROOT / 'utils' / 'predict_utils.py').read_text()
    assert 'apply_artifact_files_settings(payload, artifact_files)' in source
    assert source.index('apply_artifact_files_settings(payload, artifact_files)') > source.index("'internal_tools': strip_code_mode(")


def test_admin_schema_declares_both_settings_with_the_defaults():
    props = json.loads((PLUGIN_ROOT / 'admin_schema.json').read_text())['properties']
    assert props['artifact_files_enabled']['path'] == 'artifact_files.enabled'
    assert props['artifact_files_enabled']['default'] is True
    assert props['artifact_files_max_files']['path'] == 'artifact_files.max_files'
    assert props['artifact_files_max_files']['default'] == 4
    assert (props['artifact_files_max_files']['minimum'], props['artifact_files_max_files']['maximum']) == (1, 50)
    assert cf.MIN_ARTIFACT_FILES_MAX == 1 and cf.MAX_ARTIFACT_FILES_MAX == 50 and cf.DEFAULT_ARTIFACT_FILES_MAX == 4
