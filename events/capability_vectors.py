"""Change notifications that start a project's vector fill early (#6748, embedding-ranking ADR, decision 3)."""
from pylon.core.tools import web
from tools import this

from ..models.enums.events import ApplicationEvents
from ..utils.capability_vector_fill import fill_after_change


class Event:
    @web.event(ApplicationEvents.application_updated.value)
    def fill_vectors_after_application_update(self, context, event, payload: dict):
        fill_after_change(this.module, (payload or {}).get('owner_id'))

    @web.event(ApplicationEvents.toolkit_updated.value)
    def fill_vectors_after_toolkit_update(self, context, event, payload: dict):
        fill_after_change(this.module, (payload or {}).get('owner_id'))

    @web.event(ApplicationEvents.skill_updated.value)
    def fill_vectors_after_skill_update(self, context, event, payload: dict):
        fill_after_change(this.module, (payload or {}).get('owner_id'))
