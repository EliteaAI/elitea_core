"""#8045: add or remove tags on one version without sending the rest of it. Pure, so it needs no database."""
from typing import Iterable, List, Tuple

MAX_TAG_LENGTH = 64     # shortcut: one limit for every tag, until the tag model has its own
MAX_TAGS_PER_CALL = 50


class TagEditError(ValueError):
    pass


def clean_names(names: Iterable[str], field: str) -> List[str]:
    """Trimmed, non-empty, unique (first spelling wins), at most MAX_TAG_LENGTH characters."""
    result, seen = [], set()
    for raw in names or []:
        if not isinstance(raw, str):
            raise TagEditError(f"{field}: tag names must be strings")
        name = raw.strip()
        if not name:
            raise TagEditError(f"{field}: a tag name cannot be empty")
        if len(name) > MAX_TAG_LENGTH:
            raise TagEditError(f"{field}: '{name[:20]}...' is longer than {MAX_TAG_LENGTH} characters")
        if name not in seen:
            seen.add(name)
            result.append(name)
    if len(result) > MAX_TAGS_PER_CALL:
        raise TagEditError(f"{field}: at most {MAX_TAGS_PER_CALL} tags per call")
    return result


def plan(current: Iterable[str], add: Iterable[str], remove: Iterable[str],
         reserved: Iterable[str] = ()) -> Tuple[List[str], List[str], List[str]]:
    """(final names, added, removed). A tag in both lists is refused, not guessed. Absent removals are ignored,
    names already on the version are not added twice. A ``reserved`` name (a category: a version has exactly one,
    set when publishing) is refused in either list."""
    add, remove = clean_names(add, 'add'), clean_names(remove, 'remove')
    reserved = {r.lower() for r in reserved}
    for name in add + remove:
        if name.lower() in reserved:
            raise TagEditError(f"'{name}' is a category, not a free tag; a version's category is set when publishing")
    if not add and not remove:
        raise TagEditError("give at least one tag in 'add' or 'remove'")
    both = set(add) & set(remove)
    if both:
        raise TagEditError(f"'{sorted(both)[0]}' is in both 'add' and 'remove'")
    current = list(current)
    removed = [n for n in remove if n in current]
    kept = [n for n in current if n not in remove]
    added = [n for n in add if n not in kept]
    return kept + added, added, removed
