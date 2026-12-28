"""Platform settings of the built-in Artifact Files tool (elitea_issues#7590).

Declared in admin_schema.json (``artifact_files.enabled`` default on, ``artifact_files.max_files`` default 4) and read live
on every run, so an admin change applies without a restart. The runtime reads them from the run's internal tools
lists: ``artifact_files_disabled`` when off, otherwise ``artifact_files_max:<n>``.
"""

from pylon.core.tools import log  # pylint: disable=E0611,E0401
from tools import this  # pylint: disable=E0401

DEFAULT_ARTIFACT_FILES_MAX = 4
MIN_ARTIFACT_FILES_MAX = 1
MAX_ARTIFACT_FILES_MAX = 50

DISABLED_MARKER = 'artifact_files_disabled'
MAX_MARKER_PREFIX = 'artifact_files_max:'


def resolve_artifact_files_settings(config) -> tuple:
    """(enabled, max_files) from a plugin config; anything missing or invalid falls back to the defaults."""
    section = (config or {}).get('artifact_files') or {}
    if not isinstance(section, dict):
        section = {}
    enabled = section.get('enabled', True) is not False
    raw = section.get('max_files', DEFAULT_ARTIFACT_FILES_MAX)
    try:
        max_files = int(raw)
    except (TypeError, ValueError):
        max_files = DEFAULT_ARTIFACT_FILES_MAX
    if isinstance(raw, bool):
        max_files = DEFAULT_ARTIFACT_FILES_MAX
    return enabled, max(MIN_ARTIFACT_FILES_MAX, min(max_files, MAX_ARTIFACT_FILES_MAX))


def get_artifact_files_settings() -> tuple:
    try:
        config = this.descriptor.config
    except Exception as exc:  # pylint: disable=W0718
        log.warning(f"Artifact Files settings unreadable, using the defaults: {exc}")
        config = {}
    return resolve_artifact_files_settings(config)


def with_artifact_files_marker(internal_tools, enabled: bool, max_files: int) -> list:
    """The list without earlier Artifact Files markers, plus the one for the current settings."""
    kept = [
        t for t in (internal_tools or [])
        if not (t == DISABLED_MARKER or (isinstance(t, str) and t.startswith(MAX_MARKER_PREFIX)))
    ]
    kept.append(DISABLED_MARKER if not enabled else f'{MAX_MARKER_PREFIX}{max_files}')
    return kept


def apply_artifact_files_settings(payload: dict, allowed: bool = True) -> None:
    """Put the platform's Artifact Files settings on every list the runtime reads; off for a run not ``allowed`` it."""
    enabled, max_files = get_artifact_files_settings()
    enabled = enabled and allowed

    def mark(tools):
        return with_artifact_files_marker(tools, enabled, max_files)

    payload['internal_tools'] = mark(payload.get('internal_tools'))
    meta = payload.get('meta')
    if isinstance(meta, dict):
        payload['meta'] = {**meta, 'internal_tools': mark(meta.get('internal_tools'))}
    application = payload.get('application')
    version_details = application.get('version_details') if isinstance(application, dict) else None
    if isinstance(version_details, dict) and isinstance(version_details.get('meta'), dict):
        version_details['meta'] = {**version_details['meta'], 'internal_tools': mark(version_details['meta'].get('internal_tools'))}
