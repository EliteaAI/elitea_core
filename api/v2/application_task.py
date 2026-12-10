from flask import request

from ...utils.constants import PROMPT_LIB_MODE
from tools import api_tools, auth, config as c, db


class PromptLibAPI(api_tools.APIModeHandler):
    @auth.decorators.check_api({
        "permissions": ["models.applications.task.get"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def get(self, project_id: int, task_id: str, **kwargs):
        try:
            node = self.module.task_node
            with_meta = request.args.get("meta", "no").lower().strip() in ["yes", "true"]
            with_result = request.args.get("result", "no").lower().strip() in ["yes", "true"]
            current_status = node.get_task_status(task_id)
            try:
                own_result = node.get_task_result(task_id)
            except Exception:  # pylint: disable=W0703
                if with_result:
                    raise
                own_result = None  # status-only poll of a failed task keeps working
            # A parked parent (#7960) is reported through its reconcile chain, never its raw result
            from ...utils.parked_result import platform_park_io, resolve_task_chain  # pylint: disable=C0415
            chain = resolve_task_chain(
                task_id, current_status, own_result, status_of=node.get_task_status,
                result_of=node.get_task_result, io=platform_park_io(self.module),
            )
            current_status = chain['status']
            #
            result = {
                "status": current_status,
            }
            #
            if with_meta:
                result["meta"] = self.module.task_node.get_task_meta(task_id)
            #
            if with_result:
                result["result"] = chain["result"]
                if chain["final_task_id"] != task_id:
                    result["final_task_id"] = chain["final_task_id"]
            #
            return result
        except Exception as e:
            return {
                "ok": False,
                "error": str(e)
            }, 400

    @auth.decorators.check_api({
        "permissions": ["models.applications.task.delete"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    def delete(self, project_id: int, task_id: str, **kwargs):
        """
        DEPRECATED: this endpoint used to stop a running task without deleting its records in a database.
        Use task/{task_id}/stop endpoint instead.
        """
        try:
            self.module.task_node.stop_task(task_id)
        except Exception as e:
            return {
                "ok": False,
                "error": str(e)
            }, 400
        return None, 204


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<string:task_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
