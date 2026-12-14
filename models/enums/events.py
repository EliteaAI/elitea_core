from enum import Enum


class ApplicationEvents(str, Enum):
    application_created = 'application_created'
    application_deleted = 'application_deleted'
    application_updated = 'application_updated'
    application_version_deleted = 'application_version_deleted'
    toolkit_created = 'toolkit_created'
    toolkit_updated = 'toolkit_updated'
    toolkit_deleted = 'toolkit_deleted'
    skill_created = 'skill_created'
    skill_deleted = 'skill_deleted'
    skill_updated = 'skill_updated'
    skill_saved = 'skill_saved'
    skill_unpublished = 'skill_unpublished'
