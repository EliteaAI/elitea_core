from tools import api_tools, auth, config as c, register_openapi

from ...utils.constants import PROMPT_LIB_MODE
from ...utils.parked_result import CANCELLED, platform_park_io, resolve_status, resolve_task_chain
from ...utils.run_progress import LIVE_STATUSES, is_paused_result

from pylon.core.tools import log


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        mcp_tool=True,
        name="Get Run Result",
        description="Status and result of an agent or pipeline run you started in the background, by its task_id. "
                    "Kept for about an hour after the run ends.",
        mcp_description="""
        USE to get the answer of a run started with async_mode by post_elitea_core_predict or post_elitea_core_pipeline_run.

        Pass the returned `task_id` (NOT the run_id) as `message_group_uuid`. The call never waits. `status` is one of:
        - running: call again later
        - finished: `result` is what the run returns when you wait for it; the answer is in result.output_text
        - failed: see result.error
        - waiting_input: the run is paused for a person's decision or login; `result` says what it waits for
        - stopped: it ended without a result
        An unknown id, a run of another user or project, or one that ended over an hour ago → 404.
        """,
        tags=["elitea_core/runtime"],
        available_to_users=True,
    )
    @auth.decorators.check_api({
        "permissions": ["models.applications.task.get"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        },
    })
    @api_tools.endpoint_metrics
    def get(self, project_id: int, message_group_uuid: str, **kwargs):
        task_id = message_group_uuid
        user_id = auth.current_user().get('id')
        if self._own_run(project_id, task_id, user_id) is None:
            return {"error": "No such run"}, 404

        def result_of(any_task_id):
            park = self.module.parallel_dispatch_parked_epoch(any_task_id)
            if park:
                return {**park, 'parallel_parked': True}
            try:
                return self.module.task_node.get_task_result(any_task_id)
            except Exception:  # pylint: disable=W0703
                # arbiter raises the worker's traceback, which is not for the caller
                log.exception("Run %s failed", any_task_id)
                return {"error": "The run failed"}

        chain = self._follow(task_id, result_of)
        # The task the run ends with must belong to the caller too
        if chain is None or self._own_run(project_id, chain['final_task_id'], user_id) is None:
            return {"error": "No such run"}, 404
        result = chain['result']
        if chain['status'] in LIVE_STATUSES:
            pause = self.module.parallel_dispatch_pause(chain['final_task_id'])
            return {"status": "waiting_input" if pause else "running", "result": pause}
        if is_paused_result(result):
            status = "waiting_input"
        elif result is None or (isinstance(result, dict) and result.get('phase') == CANCELLED):
            status, result = "stopped", None
        else:
            status = "failed" if isinstance(result, dict) and result.get('error') else "finished"
        return {"status": status, "result": result}

    @register_openapi(
        mcp_tool=True,
        name="Stop Task",
        description="Stop a running chat reply by its message group uuid, or an agent or pipeline run you started by "
                    "its task_id.",
        mcp_description="""
        USE to stop a chat reply that is still being written, or an agent / pipeline run started with async_mode.

        `message_group_uuid` takes either id:
        - the uuid of the reply's message group (chat), or
        - the `task_id` returned by post_elitea_core_predict or post_elitea_core_pipeline_run (NOT the run_id).
        Only what you started can be stopped. An unknown id, or a run of another user or project → 404.
        A pipeline run that has already ended → 400.
        """,
        tags=["elitea_core/runtime"],
        available_to_users=False,
    )
    @auth.decorators.check_api({
        "permissions": ["models.chat.task.delete"],
        "recommended_roles": {
            c.ADMINISTRATION_MODE: {"admin": True, "editor": True, "viewer": False},
            c.DEFAULT_MODE: {"admin": True, "editor": True, "viewer": True},
        },
    })
    @api_tools.endpoint_metrics
    def delete(self, project_id: int, message_group_uuid: str, **kwargs):
        """
        Stop a running chat task for a message group, or a run by its task id (#8048).

        Delegates to chat_stop_task RPC which handles all stop logic:
        1. Stop task via Arbiter
        2. Mark chat run as stopped in Redis
        3. Set is_streaming = False in database
        4. Retire all HITL interrupts
        5. Emit chat_message_sync or chat_message_delete event
        """
        user_id = auth.current_user().get('id')

        result = self.module.context.rpc_manager.call.chat_stop_task(
            project_id=project_id,
            message_group_uuid=message_group_uuid,
            user_id=user_id,
        )
        if result.get('code') == 'NOT_FOUND':
            result = self._stop_run(project_id, message_group_uuid, user_id)

        if result.get('error'):
            code = result.get('code', 'ERROR')
            status_map = {
                'NOT_FOUND': 404,
                'FORBIDDEN': 403,
                'NO_TASK': 400,
            }
            return {"error": result['error']}, status_map.get(code, 500)

        return None, 204

    def _own_run(self, project_id: int, task_id: str, user_id: int) -> dict | None:
        """Task meta of a run this user started in this project; None for any other id."""
        # Redis first: arbiter drops a parked task after an hour and then waits query_wait seconds on every ask
        meta = self.module.parallel_dispatch_parked_epoch(task_id)
        if not (meta or {}).get('user_context'):
            try:
                meta = self.module.task_node.get_task_meta(task_id)
            except RuntimeError:  # arbiter: unknown task
                return None
        owner_id = (meta.get('user_context') or {}).get('user_id')
        run_project_id = meta.get('chat_project_id') or meta.get('project_id')
        return meta if owner_id is not None and owner_id == user_id and run_project_id == project_id else None

    def _follow(self, task_id: str, result_of=None) -> dict | None:
        """Where the run stands now, across fan-outs; None once arbiter has dropped the task it ended with."""
        dropped = set()

        def status_of(any_task_id):
            if self.module.parallel_dispatch_parked_epoch(any_task_id):
                return 'stopped'
            try:
                return self.module.task_node.get_task_status(any_task_id)
            except RuntimeError:
                dropped.add(any_task_id)
                raise

        io = platform_park_io(self.module)
        try:
            status = status_of(task_id)
        except RuntimeError:
            return None
        if result_of is None:
            chain = resolve_status(task_id, status, status_of=status_of, io=io)
        else:
            chain = resolve_task_chain(
                task_id, status, result_of(task_id), status_of=status_of, result_of=result_of, io=io)
        return None if chain['final_task_id'] in dropped else chain

    def _stop_run(self, project_id: int, task_id: str, user_id: int) -> dict:
        """Stop a run by the task id its caller got back; answers as chat_stop_task does."""
        not_found = {"error": "No such message group or run", "code": "NOT_FOUND"}
        meta = self._own_run(project_id, task_id, user_id)
        if meta is None:
            return not_found
        if meta.get('message_id'):  # recorded in Run History: its row has to be closed too
            result = self.module.context.rpc_manager.call.chat_stop_task(
                project_id=project_id, message_group_uuid=meta['message_id'], user_id=user_id,
                only_unfinished=True,
            )
            if result.get('code') != 'NOT_FOUND':
                return result
        # A run that fanned out goes on under another task id
        chain = self._follow(task_id)
        if chain is None or self._own_run(project_id, chain['final_task_id'], user_id) is None:
            return not_found
        if chain['status'] not in LIVE_STATUSES:
            return {"error": "The run has already ended", "code": "NO_TASK"}
        for running_id in {task_id, chain['final_task_id']}:
            self.module.stop_task(running_id)
        return {"success": True}


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        '<int:project_id>/<string:message_group_uuid>',
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI
    }
