from pylon.core.tools import log, web
from sqlalchemy import and_

from tools import db

from ..models.elitea_tools import EliteATool
from ..models.enums.events import ApplicationEvents
from ..utils.eval_monitoring_service import forget_agent, forget_project


class Event:
    @web.event(ApplicationEvents.application_deleted)
    def application_deleted_handler(self, context, event, application_data: dict):
        """Clean up EliteATool references after an application is deleted.

        Published/embedded versions are blocked from deletion at the RPC
        layer, so no cascade or source-sync logic is needed here.
        """
        with db.get_session(application_data['project_id']) as session:
            session.query(EliteATool).where(
                and_(
                    EliteATool.type == 'application',
                    EliteATool.settings.op("->>")("application_id") == str(application_data['id'])
                )
            ).delete()
            session.commit()
        # Its monitoring pick would otherwise hold a place under the project's limit
        try:
            forget_agent(application_data['project_id'], application_data['id'])
        except Exception:  # pylint: disable=broad-except
            log.exception('Could not drop the monitoring pick of agent %s', application_data.get('id'))

    @web.event('project_deleted')
    def project_deleted_monitoring_handler(self, context, event, project_data: dict):
        """Drop the deleted project's monitoring picks; they live in the shared schema."""
        try:
            forget_project(int(project_data['id']))
        except Exception:  # pylint: disable=broad-except
            log.exception('Could not drop the monitoring picks of project %s', project_data.get('id'))

    @web.event(ApplicationEvents.application_version_deleted)
    def application_version_deleted_handler(self, context, event, version_data: dict):
        """Handle version deletion cleanup.

        Published/embedded versions are blocked from deletion at the RPC
        layer, so no cascade or source-sync logic is needed here.
        Only draft/unpublished versions reach this handler.
        """
        pass

