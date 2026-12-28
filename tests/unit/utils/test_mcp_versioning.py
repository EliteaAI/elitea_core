import importlib.util
from datetime import datetime, timezone
import pathlib

import pytest


MODULE_PATH = pathlib.Path(__file__).resolve().parents[3] / 'utils' / 'mcp_versioning.py'


@pytest.fixture(scope='module')
def versioning():
    spec = importlib.util.spec_from_file_location('mcp_versioning_under_test', MODULE_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_exact_patch_changes_one_server_side_excerpt(versioning):
    current = 'Keep this. Change this sentence. Keep that.'

    updated = versioning.apply_instructions_patch(
        current,
        expected_sha256=versioning.instructions_sha256(current),
        old_text='Change this sentence.',
        replacement='Use the safer sentence.',
    )

    assert updated == 'Keep this. Use the safer sentence. Keep that.'


def test_patch_rejects_stale_read_without_changing_content(versioning):
    with pytest.raises(versioning.InstructionsPatchConflictError, match='changed'):
        versioning.apply_instructions_patch(
            'new server value',
            expected_sha256=versioning.instructions_sha256('old read value'),
            old_text='value',
            replacement='content',
        )


def test_patch_rejects_ambiguous_match(versioning):
    current = 'same and same'

    with pytest.raises(versioning.InstructionsPatchConflictError, match='found 2'):
        versioning.apply_instructions_patch(
            current,
            expected_sha256=versioning.instructions_sha256(current),
            old_text='same',
            replacement='different',
        )


def test_patch_rejects_empty_result(versioning):
    current = 'do not wipe me'

    with pytest.raises(versioning.InstructionsPatchConflictError, match='empty'):
        versioning.apply_instructions_patch(
            current,
            expected_sha256=versioning.instructions_sha256(current),
            replacement='',
            replace_all=True,
        )


def test_replace_all_is_hash_guarded(versioning):
    current = 'old prompt'

    updated = versioning.apply_instructions_patch(
        current,
        expected_sha256=versioning.instructions_sha256(current),
        replacement='complete new prompt',
        replace_all=True,
    )

    assert updated == 'complete new prompt'


def test_batch_chains_each_patch_onto_the_previous_result(versioning):
    """Only the first patch is hash-checked; the rest see text the earlier ones produced. Checking
    every patch against the original hash would reject any batch longer than one."""
    current = 'Answer briefly. Never cite sources.'

    updated = versioning.apply_instructions_patch_batch(
        current,
        expected_sha256=versioning.instructions_sha256(current),
        patches=[
            {'old_text': 'Answer briefly.', 'replacement': 'Answer thoroughly.'},
            {'old_text': 'Never cite sources.', 'replacement': 'Always cite sources.'},
        ],
    )

    assert updated == 'Answer thoroughly. Always cite sources.'


def test_batch_failure_names_the_offending_patch(versioning):
    """With several edits in flight, "old_text must match exactly once" is untraceable without an
    index — and the usual cause is an earlier patch having consumed the text this one anchors to."""
    current = 'Answer briefly.'

    with pytest.raises(versioning.InstructionsPatchConflictError, match='Patch 1'):
        versioning.apply_instructions_patch_batch(
            current,
            expected_sha256=versioning.instructions_sha256(current),
            patches=[
                {'old_text': 'briefly', 'replacement': 'thoroughly'},
                {'old_text': 'briefly', 'replacement': 'concisely'},
            ],
        )


def test_batch_rejects_a_stale_hash_on_the_first_patch(versioning):
    with pytest.raises(versioning.InstructionsPatchConflictError, match='Patch 0'):
        versioning.apply_instructions_patch_batch(
            'new server value',
            expected_sha256=versioning.instructions_sha256('old read value'),
            patches=[{'old_text': 'value', 'replacement': 'content'}],
        )


def test_batch_rejects_an_empty_list(versioning):
    with pytest.raises(versioning.InstructionsPatchConflictError, match='No patches'):
        versioning.apply_instructions_patch_batch(
            'anything', expected_sha256=versioning.instructions_sha256('anything'), patches=[],
        )


@pytest.mark.parametrize('legacy_value', [None, '', 'current prompt'])
def test_settings_update_strips_non_changes_to_instructions(versioning, legacy_value):
    payload = {'welcome_message': 'Hello!', 'instructions': legacy_value}

    sanitized = versioning.sanitize_mcp_settings_update(payload, 'current prompt')

    assert sanitized == {'welcome_message': 'Hello!'}
    assert payload['instructions'] == legacy_value


def test_settings_update_without_instructions_is_unchanged(versioning):
    payload = {'conversation_starters': ['Start here']}

    assert versioning.sanitize_mcp_settings_update(payload, 'current prompt') == payload


def test_settings_update_rejects_a_real_instruction_change(versioning):
    with pytest.raises(versioning.InstructionsPatchConflictError, match='safe instructions'):
        versioning.sanitize_mcp_settings_update(
            {'welcome_message': 'Hello!', 'instructions': 'different prompt'},
            'current prompt',
        )


def test_backup_name_is_compact_and_stable(versioning):
    now = datetime(2026, 8, 28, 12, 34, 56, 123456, tzinfo=timezone.utc)

    name = versioning.build_mcp_backup_version_name(101, now)

    assert name == 'mcp-backup-101-20260828T123456123456Z'
    assert len(name) <= 128


def test_enhance_version_names_are_distinguishable_from_mcp_backups(versioning):
    """Someone auditing why instructions changed needs to tell "an agent edited this via a tool
    call" from "a human accepted an AI enhancement proposal"."""
    now = datetime(2026, 8, 28, 12, 34, 56, 123456, tzinfo=timezone.utc)

    backup = versioning.build_enhance_backup_version_name(101, now)
    fork = versioning.build_enhance_fork_version_name(101, now)

    assert backup == 'enhance-backup-101-20260828T123456123456Z'
    assert fork == 'enhanced-101-20260828T123456123456Z'
    assert len({backup, fork, versioning.build_mcp_backup_version_name(101, now)}) == 3
    assert len(backup) <= 128 and len(fork) <= 128


STORED = {'step_limit': 25, 'internal_tools': ['planner'], 'notes': 'keep', 'icon_meta': {'url': 'i'}}
UNSET = {'step_limit': None, 'internal_tools': None, 'ignore_project_context': None}


def test_one_setting_changes_and_the_other_metadata_stays(versioning):
    payload = {'name': 'v2', 'step_limit': 50}
    merged = versioning.merge_mcp_meta(payload, {**UNSET, 'step_limit': 50}, STORED)
    assert merged == {'name': 'v2', 'meta': {**STORED, 'step_limit': 50}}
    assert STORED['step_limit'] == 25 and payload == {'name': 'v2', 'step_limit': 50}


def test_a_partial_meta_is_merged_and_a_named_setting_wins(versioning):
    payload = {'meta': {'step_limit': 10, 'icon_meta': {'url': 'new'}}, 'step_limit': 50}
    merged = versioning.merge_mcp_meta(payload, {**UNSET, 'step_limit': 50}, STORED)
    assert merged == {'meta': {**STORED, 'step_limit': 50, 'icon_meta': {'url': 'new'}}}


def test_switching_everything_off_is_a_change(versioning):
    settings = {**UNSET, 'internal_tools': [], 'ignore_project_context': False}
    merged = versioning.merge_mcp_meta(dict(settings), settings, STORED)
    assert merged == {'meta': {**STORED, 'internal_tools': [], 'ignore_project_context': False}}


@pytest.mark.parametrize('payload', [{}, {'meta': None}, {'meta': {}}, dict(UNSET)])
def test_a_client_that_fills_every_field_with_null_changes_no_metadata(versioning, payload):
    assert versioning.merge_mcp_meta({'welcome_message': 'hi', **payload}, UNSET, STORED) == {'welcome_message': 'hi'}


def test_a_version_without_metadata_gets_the_setting(versioning):
    assert versioning.merge_mcp_meta({}, {**UNSET, 'step_limit': 5}, None) == {'meta': {'step_limit': 5}}
