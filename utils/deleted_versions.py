"""The names of deleted agent and pipeline versions (EliteaAI/elitea_issues#7855).

Run History keeps a version id on every run (no foreign key), so a run outlives its version, but the version row, and
its name, is gone after a delete. The name is saved on the application row (`meta.deleted_versions`, id -> name) in the
same flush as the delete, so the Version filter can still say "v3 (deleted)". A version deleted before this existed
has no saved name; its name is read from the usage ledger instead, and the filter shows it by id only when the ledger
has none either.
"""
from pylon.core.tools import log
from sqlalchemy import cast, column, func, literal, literal_column, select, table
from sqlalchemy.dialects.postgresql import JSONB

META_KEY = 'deleted_versions'
# The usage plugin's ledger (central schema), read-only. It has no foreign key to a version, so a row outlives its
# version, and its `entity_name` is "<agent name> (<version name>)" (agents and pipelines are both 'application')
USAGE_EVENT = table(
    'usage_event', column('project_id'), column('entity_type'), column('entity_id'), column('entity_version_id'),
    column('entity_name'), column('ts'),
)


def remember_deleted_version(connection, applications, application_id: int, version_id: int, name: str) -> None:
    """Save the name of a version that is being deleted, on its application row.

    One UPDATE that merges into the saved map, so two versions deleted in one flush keep both names and the rest of
    `meta` is untouched. `applications` is the applications Core table, which carries the tenant schema.
    """
    empty = cast(literal('{}'), JSONB)
    meta = func.coalesce(applications.c.meta, empty)
    saved = func.coalesce(meta[META_KEY], empty)
    merged = saved.op('||')(literal({str(version_id): name}, JSONB))
    connection.execute(
        applications.update()
        .where(applications.c.id == application_id)
        .values(meta=func.jsonb_set(meta, literal_column("'{%s}'" % META_KEY), merged, True))
    )


def deleted_version_names(session, application, application_id: int) -> dict[int, str]:
    """The saved names of the deleted versions of one application, by version id."""
    saved = session.execute(
        select(application.meta[META_KEY]).where(application.id == application_id)
    ).scalar()
    if not isinstance(saved, dict):
        return {}
    return {int(key): value for key, value in saved.items() if key.isdigit() and isinstance(value, str)}


def version_name_of(entity_name: str | None) -> str | None:
    """The version name in a ledger name "<agent name> (<version name>)": the text of the last pair of brackets.

    The pair is matched from the end, so an agent named "Digest (EU)" and a version "v3" give "v3", and a version
    name with brackets of its own stays whole. A text without a closing bracket at its end names no version.
    """
    if not entity_name or not entity_name.endswith(')'):
        return None
    depth = 0
    for index in range(len(entity_name) - 1, -1, -1):
        char = entity_name[index]
        if char == ')':
            depth += 1
        elif char == '(':
            depth -= 1
            if depth == 0:
                name = entity_name[index + 1:-1].strip()
                return name or None
    return None


def _central_connection():
    """A connection on the central schema: the ledger is outside the project session's schema path, so the project
    session cannot read it. A function, so a test can point it at its own database."""
    from tools import db  # pylint: disable=C0415 -- late: the platform's engine
    return db.engine.connect()


def ledger_version_names(project_id: int, application_id: int, version_ids) -> dict[int, str]:
    """The names of versions that are gone, read from the usage ledger: the newest event of each version wins.

    Best effort: the ledger belongs to another plugin and has a retention, so a version with no event keeps no name,
    and a ledger that cannot be read leaves every name out instead of failing the filter options.
    """
    ids = {version_id for version_id in version_ids if version_id is not None}
    if not ids:
        return {}
    usage = USAGE_EVENT.c
    statement = (
        select(usage.entity_version_id, usage.entity_name)
        .where(
            usage.project_id == project_id,
            usage.entity_type == 'application',
            usage.entity_id == application_id,
            usage.entity_version_id.in_(ids),
        )
        .distinct(usage.entity_version_id)
        .order_by(usage.entity_version_id, usage.ts.desc())
    )
    try:
        with _central_connection() as connection:
            rows = connection.execute(statement).all()
    except Exception as error:  # noqa: BLE001 -- the filter still lists the version, by id
        log.warning('Run History: the usage ledger cannot name deleted versions: %s', error)
        return {}
    names = ((int(version_id), version_name_of(entity_name)) for version_id, entity_name in rows)
    return {version_id: name for version_id, name in names if name}
