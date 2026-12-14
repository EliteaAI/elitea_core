"""Notifications of a created or changed entity that start a project's description check early (#6746). A
notification is only a hint: what waits for a check is read from the project itself."""
from pylon.core.tools import web
from tools import this

from ..models.enums.events import ApplicationEvents
from ..utils.discovery_check_fill import check_after_change


class Event:
    @web.event(ApplicationEvents.application_created.value)
    def check_descriptions_after_application_create(self, context, event, payload: dict):
        check_after_change(this.module, (payload or {}).get('owner_id'))

    @web.event(ApplicationEvents.toolkit_created.value)
    def check_descriptions_after_toolkit_create(self, context, event, payload: dict):
        check_after_change(this.module, (payload or {}).get('owner_id'))

    @web.event(ApplicationEvents.skill_created.value)
    def check_descriptions_after_skill_create(self, context, event, payload: dict):
        check_after_change(this.module, (payload or {}).get('owner_id'))

    @web.event(ApplicationEvents.application_updated.value)
    def check_descriptions_after_application_update(self, context, event, payload: dict):
        check_after_change(this.module, (payload or {}).get('owner_id'))

    @web.event(ApplicationEvents.toolkit_updated.value)
    def check_descriptions_after_toolkit_update(self, context, event, payload: dict):
        check_after_change(this.module, (payload or {}).get('owner_id'))

    # ``skill_updated`` tells of a changed chip (name, icon) only, so a description edit would start no check
    @web.event(ApplicationEvents.skill_saved.value)
    def check_descriptions_after_skill_save(self, context, event, payload: dict):
        check_after_change(this.module, (payload or {}).get('owner_id'))
