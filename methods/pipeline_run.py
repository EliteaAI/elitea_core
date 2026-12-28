from pylon.core.tools import log, web

from tools import VaultClient, serialize, this

from ..models.pd.chat import ApplicationChatRequest
from ..models.pd.llm import llm_settings_family_conflict
from ..utils.draft_llm_utils import resolve_model
from ..utils.pipeline_utils import validate_yaml_from_str
from ..utils.run_id import task_run_id
from ..utils.predict_utils import generate_predict_payload, PredictPayloadError, user_input_preview
from ..utils.application_utils import validate_and_resolve_llm_settings
from ..utils.input_guardrail import inspect_and_unsecret
from ..utils.vectorstore import get_pgvector_connection_string


YAML_MAX_SIZE = 512 * 1024  # 512KB


class Method:

    @web.method()
    def do_pipeline_run(
        self,
        project_id: int,
        user_id: int,
        payload_in: dict,
        predict_wait=True,
        predict_timeout=float(60 * 60),
        return_chat_history: bool = False,
    ):
        raw_yaml = payload_in.get("yaml")
        if not raw_yaml:
            return {"error": "Field 'yaml' is required"}

        if len(raw_yaml) > YAML_MAX_SIZE:
            return {"error": f"YAML exceeds maximum size of {YAML_MAX_SIZE // 1024}KB"}

        try:
            parsed_yaml = validate_yaml_from_str(raw_yaml)
        except ValueError as e:
            return {"error": str(e)}

        if "entry_point" not in parsed_yaml:
            return {"error": "Pipeline YAML must define an 'entry_point' field"}

        llm_settings = payload_in.get("llm_settings")
        if not llm_settings or not llm_settings.get("model_name"):
            default_model = this.for_module('configurations').module.get_default_model(project_id)
            if not default_model or not default_model.get("model_name"):
                return {"error": "No llm_settings provided and no default model configured for project"}
            if llm_settings:
                default_model.update({k: v for k, v in llm_settings.items() if v is not None})
            llm_settings = default_model

        # A model shared from another project is looked up in the caller's project unless its own one is named, and
        # its capabilities are then lost
        if llm_settings.get("model_project_id") is None and not llm_settings.get("selection"):
            _, owning_project_id = resolve_model(project_id, llm_settings["model_name"])
            if owning_project_id is not None:
                llm_settings = {**llm_settings, "model_project_id": owning_project_id}

        # Normalize temperature/reasoning_effort against the resolved model's actual
        # capabilities, and re-resolve if model_name is no longer available (issue #5821).
        # Only pay the RPC cost when something actually needs fixing (missing model_name or a
        # family conflict) — same reasoning as predict_sio's gate: don't call an uncached RPC
        # unconditionally on a path that's exercised by every ad-hoc pipeline run.
        if not llm_settings.get("model_name") or llm_settings_family_conflict(
            llm_settings.get("temperature"), llm_settings.get("reasoning_effort")
        ):
            llm_settings = validate_and_resolve_llm_settings(project_id, llm_settings) or llm_settings
        llm_settings.setdefault("max_tokens", 4096)
        if not llm_settings.get("reasoning_effort"):
            llm_settings.setdefault("temperature", 0.7)

        variables = payload_in.get("variables") or []
        try:
            variables_parsed = [{"name": v["name"], "value": v.get("value", "")} for v in variables]
        except (KeyError, TypeError) as e:
            return {"error": f"Invalid variables format: each variable must have a 'name' field. {e}"}

        version_details = {
            "agent_type": "pipeline",
            "instructions": raw_yaml,
            "llm_settings": llm_settings,
            "tools": payload_in.get("tools", []),
            "variables": variables,
            "meta": {},
            "name": "adhoc_pipeline",
            "status": "published",
        }

        chat_request_data = {
            "project_id": project_id,
            "version_details": version_details,
            "user_input": payload_in.get("user_input", ""),
            "chat_history": payload_in.get("chat_history", []),
            "llm_settings": llm_settings,
            "tools": payload_in.get("tools", []),
            "variables": variables_parsed if variables_parsed else None,
        }

        try:
            parsed = ApplicationChatRequest.model_validate(chat_request_data)
        except Exception as e:
            return {"error": f"Validation error: {e}"}

        try:
            payload = generate_predict_payload(parsed, user_id=user_id, eligible_for_autoapproval=True, return_chat_history=return_chat_history)
        except PredictPayloadError as e:
            return {"error": str(e)}

        # Checkpoint B before {{secret.*}} is resolved: a referenced project secret is not input (#6886)
        payload = inspect_and_unsecret(payload, VaultClient(project_id), project_id, user_id)
        # Pre-fork, as predict does: without it the worker looks the connstr up itself while it forks (#7660)
        try:
            payload['pgvector_connstr'] = get_pgvector_connection_string(project_id)
        except Exception as e:  # pylint: disable=W0703
            log.warning("Failed to prefetch pgvector_connstr for project_id=%s: %s", project_id, e)

        user_context = {
            "user_id": user_id,
            "project_id": project_id,
        }

        task_id = self.task_node.start_task(
            "indexer_agent",
            args=[None, None],
            kwargs=payload,
            pool="agents",
            meta={
                "task_name": "indexer_agent",
                "project_id": project_id,
                "user_context": serialize(user_context),
                "user_input_preview": user_input_preview(payload.get("user_input")),
            }
        )

        if not predict_wait:
            return {
                "message": "Task started",
                "task_id": task_id,
                "run_id": task_run_id(self.task_node, task_id),
            }

        result = self.task_node.join_task(task_id, timeout=predict_timeout)
        if result is ...:
            self.task_node.stop_task(task_id)
            return {"error": "Timeout"}

        return result
