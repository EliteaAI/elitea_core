"""#8045: the tag merge rules."""
import importlib.util
import pathlib

import pytest

SPEC = importlib.util.spec_from_file_location(
    'tag_edit', pathlib.Path(__file__).resolve().parents[2] / 'utils' / 'tag_edit.py')
te = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(te)


def test_add_one_keeps_the_others():
    assert te.plan(['a', 'b'], ['c'], []) == (['a', 'b', 'c'], ['c'], [])


def test_remove_one_keeps_the_others():
    assert te.plan(['a', 'b'], [], ['a']) == (['b'], [], ['a'])


def test_duplicate_add_creates_no_second_copy():
    assert te.plan(['a'], ['a', 'a'], []) == (['a'], [], [])


def test_removing_an_absent_tag_is_a_no_op():
    assert te.plan(['a'], [], ['zzz']) == (['a'], [], [])


def test_add_and_remove_in_one_call():
    assert te.plan(['a', 'b'], ['c'], ['a']) == (['b', 'c'], ['c'], ['a'])


def test_same_name_in_both_lists_is_refused():
    with pytest.raises(te.TagEditError, match="both"):
        te.plan([], ['x'], ['x'])


def test_empty_call_is_refused():
    with pytest.raises(te.TagEditError, match="at least one"):
        te.plan(['a'], [], [])


@pytest.mark.parametrize('bad', ['', '   ', 5])
def test_empty_or_non_string_names_are_refused(bad):
    with pytest.raises(te.TagEditError):
        te.plan([], [bad], [])


def test_names_are_trimmed_and_length_limited():
    assert te.plan([], ['  qa  '], [])[0] == ['qa']
    with pytest.raises(te.TagEditError, match="longer"):
        te.plan([], ['x' * (te.MAX_TAG_LENGTH + 1)], [])


def test_too_many_tags_in_one_call_are_refused():
    with pytest.raises(te.TagEditError, match="at most"):
        te.plan([], [f't{i}' for i in range(te.MAX_TAGS_PER_CALL + 1)], [])


@pytest.mark.parametrize('field', ['add', 'remove'])
def test_a_category_name_is_refused_in_either_list_whatever_its_case(field):
    kwargs = {'add': [], 'remove': []}
    kwargs[field] = ['finance']
    with pytest.raises(te.TagEditError, match="category"):
        te.plan(['Finance'], kwargs['add'], kwargs['remove'], reserved=['Finance', 'Other'])


def test_a_free_tag_passes_when_categories_are_reserved():
    assert te.plan([], ['qa'], [], reserved=['Finance'])[0] == ['qa']
