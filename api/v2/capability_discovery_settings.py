"""Capability discovery in chat (#6748): the platform availability and the project's own choice.

Read by project members, so the chat configuration can show it; set by project admins only.
"""
from flask import request
from pydantic import BaseModel, ValidationError
from pylon.core.tools import log  # pylint: disable=E0611,E0401

from tools import api_tools, auth, config as c, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.capability_discovery_switch import (
    read_capability_discovery_enabled, read_platform_capability_discovery_settings, read_project_choice,
)
from ...utils.discovery_check_fill import recheck_after_turning_on
from ...utils.project_capabilities import CapabilityDiscoveryProjectSettings, save_project_choice
from ...utils.project_settings_access import require_project_settings_admin


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Get capability discovery settings",
        description="Whether the platform makes capability discovery available, and the project's own choice "
                    "(null follows the platform).",
        parameters=[{"name": "project_id", "in": "path", "schema": {"type": "integer"}}],
        tags=["elitea_core/chat"],
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.applications.list"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, **kwargs):
        try:
            enabled = read_project_choice(project_id)
        except Exception:  # pylint: disable=broad-except
            log.exception("Could not read the capability discovery setting of project %s", project_id)
            return {"error": "The setting could not be read"}, 503
        return {**read_platform_capability_discovery_settings(), "enabled": enabled}, 200

    @register_openapi(
        name="Set capability discovery for the project",
        description="true or false sets the project's choice, null follows the platform. Project admins only.",
        request_body=CapabilityDiscoveryProjectSettings,
        parameters=[{"name": "project_id", "in": "path", "schema": {"type": "integer"}}],
        tags=["elitea_core/chat"],
    )
    @auth.decorators.check_api({
        "permissions": ["models.project_context.edit"],
        "recommended_roles": {
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        },
    })
    @api_tools.endpoint_metrics
    @require_project_settings_admin
    def put(self, project_id: int, **kwargs):
        try:
            choice = CapabilityDiscoveryProjectSettings.model_validate(request.json or {})
        except ValidationError as e:
            return e.errors(include_url=False, include_context=False, include_input=False), 400
        was_on = read_capability_discovery_enabled(project_id, unreadable=None) if choice.enabled is not False else None
        try:
            saved = save_project_choice(project_id, choice.enabled)
        except Exception:  # pylint: disable=broad-except
            log.exception("Could not save the capability discovery setting of project %s", project_id)
            return {"error": "The setting could not be saved"}, 503
        recheck_after_turning_on(self.module, project_id, was_on, choice.enabled)
        return saved, 200


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
