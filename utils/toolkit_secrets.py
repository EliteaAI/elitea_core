"""Which toolkit settings fields are secret, and how a raw value becomes a vault reference (#7779).

Pure: no DB, models or vault imports. The save path (`application_tools.wrap_provider_hub_secret_fields`) and the
admin migration both call it, so they cannot disagree. Results carry field paths only, never values.
"""
import re
from copy import deepcopy

SECRET_REFERENCE = re.compile(r'^{{secret\.[A-Za-z0-9_]+}}$')

# Fields a schema does not declare `secret: true` for, but which hold credentials. The dynamic MCP schema lists only
# `selected_tools`, so without this a raw OAuth client secret or API key would be stored as typed.
EXTRA_SECRET_FIELDS = {'mcp': ('client_secret', 'api_key')}

_SECRET_KEY = re.compile(r'secret|token|passw|api_?key|private_key|authorization', re.IGNORECASE)
_URL_WITH_CREDENTIALS = re.compile(r'^[A-Za-z][A-Za-z0-9+.-]*://[^/\s:@]+:[^/\s@]+@')


def _family(type_: str) -> str:
    return 'mcp' if type_ == 'mcp' or type_.startswith('mcp_') else type_


def secret_fields_for(type_: str, schema: dict | None) -> list[str]:
    """Top-level settings fields to vault: those the schema marks `secret: true`, plus the extras of the type."""
    fields = [name for name, spec in ((schema or {}).get('properties') or {}).items()
              if isinstance(spec, dict) and spec.get('secret') is True]
    for name in EXTRA_SECRET_FIELDS.get(_family(type_), ()):
        if name not in fields:
            fields.append(name)
    return fields


def _is_raw(value) -> bool:
    return isinstance(value, str) and bool(value) and not SECRET_REFERENCE.match(value)


def _review_paths(node, skip: set[str], prefix: str = '') -> list[str]:
    """Paths of raw strings that look like credentials but are not in the secret fields; never their values."""
    found = []
    items = node.items() if isinstance(node, dict) else enumerate(node) if isinstance(node, list) else ()
    for key, value in items:
        path = f'{prefix}{key}'
        if not prefix and key in skip:
            continue
        if isinstance(value, (dict, list)):
            found.extend(_review_paths(value, skip, f'{path}.'))
        elif _is_raw(value) and (_SECRET_KEY.search(str(key)) or _URL_WITH_CREDENTIALS.match(value)):
            found.append(path)
    return found


def migrate_settings(type_: str, settings: dict, fields: list[str], store, dry_run: bool = False) -> dict:
    """Replace each raw value in `fields` by `store(value)` (a `{{secret.*}}` reference).

    Returns `{'settings': new copy, 'migrated': [field], 'review': [path]}`; `settings` is never mutated. A reference
    or an empty value is left as is. A non-string value in a secret field is not touched and goes to `review`. With
    `dry_run`, `store` is not called and the copy equals the input. A `store` error propagates: no raw fallback.
    """
    result = deepcopy(settings)
    migrated, review = [], []
    for field in fields:
        value = settings.get(field)
        if not value:
            continue
        if not isinstance(value, str):
            review.append(field)
        elif _is_raw(value):
            migrated.append(field)
            if not dry_run:
                result[field] = store(value)
    review.extend(_review_paths(settings, set(fields)))
    return {'settings': result, 'migrated': migrated, 'review': review}
