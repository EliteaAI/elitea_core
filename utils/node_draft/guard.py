"""Edit mode: keep the model from changing fields the request did not name (EL-7863).

A change the request does not name is dropped from the patch, with a warning, when it
  - empties or removes the field, or switches a value object's type (fstring -> fixed): always;
  - rewrites a text or value: only if the request is targeted, i.e. it names at least one field the patch
    changes, so a broad request ("make it better") can still rewrite texts.
Lists (input, output, routes, tool_names.<toolkit>) are guarded only against emptying: a named change often needs
a companion edit (a new {topic} in the task needs `topic` in input). ``routes`` counts as a list also when it is a
dict of targets (hitl).

A field is named when a word of its key is in the request (singular or plural); the request and the keys are split
the same way (camelCase and any separator), and the joined key ("issuekey") also matches; a parent key (``input_mapping``)
names its children only when all its words are. ``tool_names`` is the exception: its children are toolkit names the
user will not say, so any word of it ("tool") names them.
"""
import copy
import re
from typing import List, Tuple

from .context import _tokens
from .merge import _is_value_object

_PROTECTED = ('id', 'type')
_ANY_WORD_PARENTS = ('tool_names',)
_LIST_LIKE = ('routes',)
_MISSING = object()
_MIN_WORD = 3
_WORD = re.compile(r'[A-Z]?[a-z0-9]+|[A-Z]+(?![a-z])')


def keep_unrequested(current: dict, patch: dict, requirement: str) -> Tuple[dict, List[str]]:
    kept, dropped = guard_patch(current, patch, requirement)
    return kept, [f"`{'.'.join(path)}` was not changed: the request did not mention it." for path in dropped]


def guard_patch(current: dict, patch: dict, requirement: str) -> Tuple[dict, List[tuple]]:
    """The patch without the changes the request did not name, and the paths that were dropped."""
    named = _request_words(requirement)
    changes = list(_changes(current, patch, ()))
    targeted = any(_is_named(path, named) for path, _old, _new in changes)
    dropped = {path for path, old, new in changes
               if not _is_named(path, named) and _is_guarded(path, old, new, targeted)}
    return _without(patch, dropped, ()), sorted(dropped)


def _request_words(requirement: str) -> set:
    """Words of the request: split like the keys (camelCase, any separator) plus its plain lowercase tokens."""
    return _words(requirement) | {_stem(token) for token in _tokens(requirement)}


def _changes(current, patch, prefix: tuple):
    """Leaf changes of the patch as (path, old, new); an entry equal to the current value is not a change."""
    for key, value in patch.items():
        path = prefix + (key,)
        if not prefix and key in _PROTECTED:
            continue
        old = current.get(key, _MISSING) if isinstance(current, dict) else _MISSING
        if old is _MISSING or old == value:
            continue
        if _is_container(old) and _is_container(value):
            yield from _changes(old, value, path)
        else:
            yield path, old, value


def _without(patch, dropped: set, prefix: tuple):
    if not isinstance(patch, dict):
        return patch
    kept = {}
    for key, value in patch.items():
        path = prefix + (key,)
        if path in dropped:
            continue
        inner = _without(value, dropped, path) if _is_container(value) else copy.deepcopy(value)
        if _is_container(value) and value and not inner:
            continue  # every child was dropped
        kept[key] = inner
    return kept


def _is_guarded(path: tuple, old, new, targeted: bool) -> bool:
    if _is_shape_mismatch(old, new):
        return False  # left for the shape checks, which run on the raw patch before the guard
    if _is_empty(old):
        return False
    if _is_empty(new):
        return True
    if _is_value_object(old) and _is_value_object(new) and old['type'] != new['type']:
        return True
    if _is_list(old) or _is_list(new) or any(part in _LIST_LIKE for part in path[:-1]):
        return False
    return targeted


def _is_list(value) -> bool:
    """A list, or a value object holding one (chat_history)."""
    return isinstance(_value_of(value), list)


def _value_of(value):
    return value['value'] if _is_value_object(value) else value


def _is_container(value) -> bool:
    return isinstance(value, dict) and not _is_value_object(value)


def _is_shape_mismatch(old, new) -> bool:
    return new is not None and _is_container(old) != _is_container(new)


def _is_empty(value) -> bool:
    value = _value_of(value)
    if isinstance(value, str):
        return not value.strip()
    return value in (None, [], {})


def _is_named(path: tuple, named: set) -> bool:
    """The last segment is named by any of its words; a parent segment only by all of them (tool_names: any)."""
    *parents, last = path
    if _words(last) & named:
        return True
    return any(_words(p) & named if p in _ANY_WORD_PARENTS else (_words(p) and _words(p) <= named) for p in parents)


def _words(text) -> set:
    """Words of a key or of the request: any non-alphanumeric character and camelCase split them; a key also
    contributes its joined lowercase form, so the request "issuekey" names `issueKey`."""
    parts = _WORD.findall(str(text))
    words = {_stem(w.lower()) for w in parts if len(w) >= _MIN_WORD}
    if len(parts) > 1:
        words.add(_stem(''.join(parts).lower()))
    return words


def _stem(word: str) -> str:
    return word[:-1] if len(word) > _MIN_WORD and word.endswith('s') else word
