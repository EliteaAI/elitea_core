"""#7237 - the skill limits moved from Configuration -> Runtime to Features -> Skills Configuration."""
import json
import pathlib

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
SKILL_LIMITS = {
    'max_skills_per_agent': ('skills.max_skills_per_agent', 50, 200),
    'max_invoked_skills_per_turn': ('skills.max_invoked_skills_per_turn', 5, 50),
    'max_instructions_length': ('skills.max_instructions_length', 50000, 200000),
    'max_package_size_mb': ('skills.max_package_size_mb', 30, 500),
    'max_file_size_mb': ('skills.max_file_size_mb', 10, 150),
    'max_package_files': ('skills.max_package_files', 500, 5000),
}


@pytest.fixture(scope='module')
def properties():
    return json.loads((PLUGIN_ROOT / 'admin_schema.json').read_text())['properties']


def test_the_skills_paths_hold_the_skill_limits_and_the_discovery_switch(properties):
    assert [key for key, field in properties.items()
            if field.get('section') == 'skills' and field['path'].startswith('skills.')] == [
        *SKILL_LIMITS, 'capability_discovery_available']


def test_the_skills_section_also_shows_capability_discovery_and_nothing_else(properties):
    """#6748: the admin page lists a section's fields, so discovery sits with the skills it now decides."""
    others = [key for key, field in properties.items()
              if field.get('section') == 'skills' and key not in SKILL_LIMITS]

    assert others and all(key.startswith('capability_discovery_') for key in others)
    assert [field.get('section') for key, field in properties.items()
            if key.startswith('capability_discovery_')] == ['skills'] * len(others)


def test_runtime_no_longer_offers_a_skills_setting(properties):
    assert [key for key, field in properties.items() if field.get('section') == 'runtime' and field.get('path', '').startswith('skills.')] == []


@pytest.mark.parametrize('key', SKILL_LIMITS)
def test_a_moved_limit_keeps_its_path_default_and_range(properties, key):
    path, default, maximum = SKILL_LIMITS[key]
    field = properties[key]

    assert (field['path'], field['default'], field['minimum'], field['maximum']) == (path, default, 1, maximum)
    assert field['value_schema'] == {'type': 'integer', 'minimum': 1, 'maximum': maximum}
    assert field['description'].endswith(f'Allowed range: 1–{maximum}.')
    assert field['requires_restart'] is False


def test_one_switch_covers_skills_and_the_other_kinds_and_defaults_off(properties):
    """#6748: capability discovery replaced the project-skills switch and is stored where it was, so its value carries over."""
    field = properties['capability_discovery_available']

    assert field['title'] == 'Allow automatic discovery of skills, agents, pipelines and toolkits'
    assert (field['path'], field['default'], field['strict_type']) == (
        'skills.project_skills_in_chat.available', False, True)
    assert 'project skills without chat participation' not in field['description']
    assert all(kind in field['description'] for kind in ('skills', 'agents', 'pipelines', 'toolkits'))
    assert [key for key, each in properties.items() if 'project_skills_in_chat' in each.get('path', '')] == [
        'capability_discovery_available']

