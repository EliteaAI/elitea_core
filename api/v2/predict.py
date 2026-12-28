#!/usr/bin/python3
# coding=utf-8
# pylint: disable=W0201

#   Copyright 2024-2025 EPAM Systems
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.

""" API """

from flask import request  # pylint: disable=E0401

from pydantic import ValidationError  # pylint: disable=E0401
from pydantic.v1 import ValidationError as ValidationErrorV1  # pylint: disable=E0401

from pylon.core.tools import log  # pylint: disable=E0401,E0611
from tools import api_tools, auth, config as c, register_openapi  # pylint: disable=E0401

from ...models.pd.predict import ApplicationPredictMcpRequest, ApplicationPredictRequest  # pylint: disable=E0402
from ...utils.constants import PROMPT_LIB_MODE  # pylint: disable=E0402
from ...utils.predict_utils import PredictPayloadError
from ...utils.exceptions import AdmissionDenied, PoolSaturationError, BudgetDoorClosedError, InputGuardrailBlockedError
from ...utils.mcp_versioning import callback_refusal
from ...utils.folder_access import require_folder_access, APPLICATION_ENTITY_TYPES


class PromptLibAPI(api_tools.APIModeHandler):  # pylint: disable=R0903
    """ API """

    @register_openapi(
        mcp_tool=True,
        name="Execute a specific version of an agent or pipeline with user input — supports synchronous and asynchronous modes, returns prediction result",
        description="Execute a specific version of an agent or pipeline with user input — supports synchronous and asynchronous modes, returns prediction result. Sync responses carry the final answer as text in 'output_text' (text only, no images or other non-text content). Set 'return_chat_history': true to also get the full 'chat_history' (larger payload).",
        mcp_description="""
        USE to run an agent or pipeline and get a response to user input. Primary 'invoke' tool.     
        DO NOT USE when:
        - Direct LLM call without any agent → use predict_llm_direct
        - Listing or reading agent config → use list_agents or get_agent_details
        
        CRITICAL: version_id is a numeric integer. Always call list_versions first to get it.
        
        Classic agent (sync):
        Body: { 'user_input': 'Summarize this document.' }
        → Waits and returns agent response. Final answer is in response.output_text (text only).
        Add 'return_chat_history': true to also receive response.chat_history (omitted by default, larger payload).
        
        In the background (async):
        Body: { 'user_input': 'Process ticket JIRA-123', 'async_mode': true }
        → Returns { 'task_id': '...', 'run_id': '...' } immediately, without the answer.
        Get the answer with get_elitea_core_task and stop the run with delete_elitea_core_task (both take the task_id as
        message_group_uuid).
        
        Error in HTTP 200: response.error != null → treat as logical failure.
        HTTP 503: { 'retry_after': 5 } → wait 5 seconds then retry.""",
        tags=["elitea_core/applications"],
        request_body=ApplicationPredictRequest,
        mcp_request_body=ApplicationPredictMcpRequest,
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.predict.post"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        }})
    @api_tools.endpoint_metrics
    @require_folder_access(APPLICATION_ENTITY_TYPES, 'version_id', via_version=True)
    def post(self, project_id: int, version_id: int):
        """ Get task result """
        try:
            payload = ApplicationPredictRequest.model_validate(request.json)
        except ValidationError as e:
            return e.errors(), 400
        #
        callback_url = payload.callback_url
        callback_headers = payload.callback_headers
        refused = callback_refusal(request.environ, callback_url)
        if refused:
            return refused
        async_mode = payload.async_mode or False
        #
        is_async = callback_url is not None or async_mode or \
            request.args.get("async", "no").lower().strip() in ["yes", "true"]
        #
        payload_dict = payload.model_dump(
            exclude={"callback_url", "callback_headers", "async_mode", "return_chat_history"},
            exclude_unset=False,
        )
        #
        self.module.not_starting_task_event.clear()
        #
        try:
            result: dict = self.module.do_predict(
                project_id=project_id,
                user_id=auth.current_user()["id"],
                version_id=version_id,
                payload_in=payload_dict,
                raw=request.data,
                webhook_signature=None,
                predict_wait=not is_async,
                return_chat_history=payload.return_chat_history,
            )
            #
            if callback_url is not None and "task_id" in result and result["task_id"]:
                self.module.callback_tasks[result["task_id"]] = {
                    "callback_url": callback_url,
                    "callback_headers": callback_headers,
                }
        except ValidationErrorV1 as e:
            return e.errors(), 400
        except PredictPayloadError as e:
            return {"error": str(e)}, 400
        except BudgetDoorClosedError as e:
            return e.body(), 429
        except AdmissionDenied as e:
            return {"code": e.reason_code, "error": e.message}, 403
        except InputGuardrailBlockedError as e:
            return e.body(), 422
        except PoolSaturationError as e:
            return {
                "error": "temporarily_unavailable",
                "message": "The service is busy processing other requests. Please try again in a few seconds.",
                "retry_after": e.retry_after,
            }, 503
        except BaseException as exc:  # pylint: disable=W0718
            log.exception("Predict error: %s", exc)
            return {"error": "Can not do predict"}, 500
        finally:
            self.module.not_starting_task_event.set()
        #
        response_code = 200
        if "error" in result and result["error"] is not None:
            response_code = 400
            if not isinstance(result["error"], (str, list, dict)):
                result["error"] = str(result["error"])
        #
        return result, response_code


class API(api_tools.APIBase):  # pylint: disable=R0903
    """ API """

    url_params = api_tools.with_modes([
        '<int:project_id>/<int:version_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }
