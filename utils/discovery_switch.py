"""The per-entity switch of capability discovery (#8019): a toolkit, or one version of an agent or pipeline, held
back from automatic discovery while discovery stays on for its project.

The switch is one key in the entity's ``meta``. Only the switch endpoint writes it (``discovery_switch_store``):
every general save keeps the stored value, so a form opened before the entity was turned off cannot turn it back on.
It travels with the entity on export, import, fork and publish. This module is the rules alone and imports nothing.
"""

DISCOVERY_OFF_KEY = 'discovery_off'


def is_switch_off(value) -> bool:
    """Whether a stored switch value holds the entity back: anything but an absent one or False does, so a value
    that was meant as off and stored malformed is never read as on."""
    return value is not None and value is not False


def is_discovery_off(meta) -> bool:
    """Whether an entity's stored ``meta`` holds it back from automatic discovery."""
    return isinstance(meta, dict) and is_switch_off(meta.get(DISCOVERY_OFF_KEY))


def with_discovery_switch(meta, off: bool) -> dict:
    """``meta`` with the switch set: off is stored as true, on by removing the key. Always a dict."""
    switched = {key: value for key, value in (meta if isinstance(meta, dict) else {}).items() if key != DISCOVERY_OFF_KEY}
    if off:
        switched[DISCOVERY_OFF_KEY] = True
    return switched


def with_stored_discovery_switch(meta, stored_meta) -> dict:
    """``meta`` of a general save with the stored switch in place of whatever the client sent. Always a dict."""
    return with_discovery_switch(meta, is_discovery_off(stored_meta))


def with_inherited_discovery_switch(meta, source_off):
    """``meta`` of a new version: held back when the version it was saved from is, else by its own stored value."""
    off = is_discovery_off(meta) if source_off is None else source_off
    return with_discovery_switch(meta, off) if off or DISCOVERY_OFF_KEY in (meta or {}) else meta
