from flask import request

from pydantic import ValidationError

from pylon.core.tools import log
from tools import api_tools, auth, config as c, register_openapi

from ...models.pd.pipeline_run import PipelineRunMcpRequest, PipelineRunRequest
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.exceptions import InputGuardrailBlockedError
from ...utils.predict_utils import PredictPayloadError
from ...utils.mcp_versioning import callback_refusal


class PromptLibAPI(api_tools.APIModeHandler):

    @register_openapi(
        mcp_tool=True,
        name="Run Pipeline",
        description="Run a pipeline from its YAML definition, without saving it. `async_mode`, `?async=true` or a "
                    "callback URL returns a task_id and run_id at once.",
        mcp_description="""
        USE to run a pipeline from YAML text that is not saved as a version, for example to try a draft.
        DO NOT USE when:
        - The pipeline is saved → use post_elitea_core_predict with its version_id
        - The pipeline uses toolkits → save it first, then use post_elitea_core_predict

        By default the call waits and returns the result. With async_mode true it returns { 'task_id', 'run_id' } at once,
        but no tool returns the result of such a run: use it only when you do not need the answer.
        Stop it with delete_elitea_core_task (task_id as message_group_uuid). get_elitea_core_run_progress (run_id) shows
        its current step, where run progress is enabled.

        Example: { 'yaml': '<pipeline YAML with entry_point>', 'user_input': 'Hello' }
        """,
        tags=["elitea_core/applications"],
        request_body=PipelineRunRequest,
        mcp_request_body=PipelineRunMcpRequest,
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.predict.post"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    def post(self, project_id: int):
        request_json = dict(request.json)

        callback_url = request_json.pop("callback_url", None)
        callback_headers = request_json.pop("callback_headers", None)
        async_mode = request_json.pop("async_mode", False)
        return_chat_history = request_json.pop("return_chat_history", False)
        refused = callback_refusal(request.environ, callback_url)
        if refused:
            return refused

        is_async = callback_url is not None or async_mode or \
            request.args.get("async", "no").lower().strip() in ["yes", "true"]

        try:
            result: dict = self.module.do_pipeline_run(
                project_id=project_id,
                user_id=auth.current_user()["id"],
                payload_in=request_json,
                predict_wait=not is_async,
                return_chat_history=return_chat_history,
            )

            if callback_url is not None and "task_id" in result and result["task_id"]:
                if hasattr(self.module, "callback_tasks"):
                    self.module.callback_tasks[result["task_id"]] = {
                        "callback_url": callback_url,
                        "callback_headers": callback_headers,
                    }
        except ValidationError as e:
            return e.errors(), 400
        except PredictPayloadError as e:
            return {"error": str(e)}, 400
        except InputGuardrailBlockedError as e:
            return e.body(), 422
        except BaseException as exc:
            log.exception("Pipeline run error: %s", exc)
            return {"error": "Cannot execute pipeline"}, 500

        response_code = 200
        if "error" in result and result["error"] is not None:
            response_code = 400

        return result, response_code


class API(api_tools.APIBase):

    url_params = api_tools.with_modes([
        '<int:project_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
