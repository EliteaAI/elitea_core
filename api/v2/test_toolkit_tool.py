#!/usr/bin/python3
# coding=utf-8

#   Copyright 2024 EPAM Systems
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

""" API for Testing Toolkit Tools """
import json

from flask import request
from pydantic import ValidationError
from tools import api_tools, auth, config as c, serialize

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.sio_utils import SioValidationError
from ...utils.exceptions import BudgetDoorClosedError, PoolSaturationError

from ...models.pd.test_toolkit_tool import TestToolkitToolInputModel
from ...utils.predict_utils import resolve_test_tool_llm

from pylon.core.tools import log


class PromptLibAPI(api_tools.APIModeHandler):
    @auth.decorators.check_api({
        "permissions": ["models.applications.tool.patch"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": False},
        }})
    @api_tools.endpoint_metrics
    def post(self, project_id: int, **kwargs):
        """
        Test a toolkit tool with given parameters.
        
        Args:
            project_id: Project ID
            
        Returns:
            Dictionary with task ID or result
        """
        raw = dict(request.json)
        await_response = request.args.get('await_response', 'true').lower() == 'true'
        # Configurable timeout with sensible default (5 minutes for sync, no timeout for async)
        timeout = int(request.args.get('timeout', '300' if await_response else '-1'))
        
        # Add project_id to the request data from URL parameter
        raw['project_id'] = project_id
        
        try:
            test_data = TestToolkitToolInputModel.model_validate(raw)
        except ValidationError as e:
            return {"error": e.errors()}, 400
        
        # SID is optional for async calls - it's only needed for Socket.IO streaming
        # If not provided, the caller will need to poll the task status
        
        if await_response:
            test_data.sid = None
        if test_data.sid:
            # the socket an async test streams to stands for the caller (#7229: its holder is who the run is admitted
            # as): it must be the caller's own
            holder = auth.sio_users.get(test_data.sid)
            caller_id = (auth.current_user() or {}).get('id')
            owner_id = (auth.current_user(auth_data=holder) or {}).get('id') if holder is not None else None
            if caller_id is None or owner_id != caller_id:
                return {'error': 'The socket does not belong to the caller'}, 403
        
        try:
            test_data.llm_model, test_data.llm_settings = resolve_test_tool_llm(
                project_id, test_data.llm_model, test_data.llm_settings
            )
            log.debug(f'Test toolkit tool request: {test_data.model_dump()}')
            result = self.module.test_toolkit_tool_sio(
                test_data.sid, test_data.model_dump(), "test_toolkit_tool",
                await_task_timeout=timeout
            )
        except BudgetDoorClosedError as e:
            return e.body(), 429
        except SioValidationError as e:
            if isinstance(e.__cause__, BudgetDoorClosedError):
                return e.__cause__.body(), 429
            if isinstance(e.error, dict) and e.error.get('code'):
                # refused by governance (#7229): the readable reason and its code
                return {'code': e.error['code'], 'message': e.error.get('error')}, 403
            return {'error': str(e.error)}, 400
        except PoolSaturationError as e:
            return {
                "error": "temporarily_unavailable",
                "message": "The service is busy processing other requests. Please try again in a few seconds.",
                "retry_after": e.retry_after,
            }, 503
        except Exception as e:
            log.error(f"Error in test_toolkit_tool API: {str(e)}")
            return {'error': str(e)}, 500
        
        if not result:
            return {'error': 'No response from toolkit tool test'}, 500
        if result.get('code'):
            # refused by governance (#7229): the readable reason and its code, as a refused predict
            return {'code': result['code'], 'message': result.get('error')}, 403
        
        refused = _worker_refusal(result.get('result'))
        if refused is not None:
            # refused by the worker (its context was not valid any more, #7229): the same shape as a refusal by Main
            return refused, 403

        task_id = result.get('task_id')
        if await_response:
            if not result.get('result'):
                # Stop the task if it didn't complete in time
                try:
                    self.module.task_node.stop_task(task_id)
                except:
                    pass
                return {"error": "Timeout"}, 400
        
        return serialize(result), 200


def _worker_refusal(result):
    """``{code, message}`` of a governed refusal the toolkit runner returned (``reason_code``, and the readable
    ``{code, error}`` as its error text), else None."""
    if not isinstance(result, dict) or not isinstance(result.get('reason_code'), str):
        return None
    message = result.get('error')
    try:
        parsed = json.loads(message) if isinstance(message, str) else None
    except ValueError:
        parsed = None
    if isinstance(parsed, dict) and isinstance(parsed.get('error'), str):
        message = parsed['error']
    return {'code': result['reason_code'], 'message': message if isinstance(message, str) else None}


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
