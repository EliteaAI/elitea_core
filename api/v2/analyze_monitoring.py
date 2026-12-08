"""Analyze with AI: propose improvements to a monitored agent from its real usage.

One sync LLM call, nothing persisted, like Enhance with AI (``enhance_from_eval``). The evidence is
the agent's recent monitoring results: the lowest-scoring turns across them (real chat turns for
history results), the Not Evaluated reasons, tool errors and the score trend. Every finding and fix
must cite turns of those runs, or it is dropped. The client applies accepted items through the
existing fork/patch and dataset-case endpoints.

Project admins only: history results hold private chat turns, which only their authors and the
project admins may read (the history evaluation consent).
"""

from flask import request
from pydantic import ValidationError

from pylon.core.tools import log  # pylint: disable=E0611,E0401
from tools import api_tools, auth, register_openapi  # pylint: disable=E0401

from ...models.pd.analyze_monitoring import (
    MAX_ADVISORY, MAX_DATASET_CASES, MAX_FINDINGS, AdvisoryItem, AnalyzeMonitoringRequest,
    AnalyzeMonitoringResponse, DatasetCaseProposal, Finding, MonitoringAgentFix,
)
from ...models.pd.enhance_from_eval import MAX_AGENT_FIXES
from ...utils import monitoring_analysis as analysis
from ...utils.constants import PROMPT_LIB_MODE
from ...utils.enhancement_validation import _patch_applies
from ...utils.evaluation_masking import mask_text
from ...utils.monitoring_analysis_service import (
    default_version, is_monitored, load_executions, load_runs, recent_items,
)
from ...utils.project_settings_access import require_project_settings_admin
from ...utils.service_prompt_utils import get_service_prompt
from .enhance_from_eval import PromptLibAPI as EnhanceAPI
from .eval_monitoring_agents import MONITORING_READ, MONITORING_ROLES

SERVICE_PROMPT_KEY = 'analyze_agent_from_monitoring'
NO_RESULTS = 'NO_MONITORING_RESULTS'


def _mask(text):
    return mask_text(text) if isinstance(text, str) else text


def build_prompt(template: str, *, agent: dict, turns: list, aggr: dict, coverage: dict) -> str:
    return template.format(
        application_name=agent['application_name'],
        instructions=analysis._truncate(agent['instructions'], 20000) or '(no instructions)',  # pylint: disable=W0212
        toolkits=', '.join(agent['agent_context'].get('toolkit_names') or []) or '(none)',
        model_name=agent['agent_context'].get('model_name') or '(project default)',
        coverage=analysis.render_coverage(coverage),
        aggregates=analysis.render_aggregates(aggr),
        turns=analysis.render_turns(turns),
    )


class PromptLibAPI(api_tools.APIModeHandler):
    @register_openapi(
        name="Analyze a monitored agent with AI",
        description="Reads the agent's recent monitoring results (lowest-scoring turns, Not Evaluated "
                    "reasons, tool errors, score trend) and proposes ranked findings, instruction edits, "
                    "new dataset cases and advice, each citing the turns behind it. Nothing is saved. "
                    "Project admins only.",
        request_body=AnalyzeMonitoringRequest,
        parameters=[{"name": "project_id", "in": "path", "schema": {"type": "integer"}}],
        tags=["elitea_core/evaluation"],
    )
    @auth.decorators.check_api({"permissions": [MONITORING_READ], "recommended_roles": MONITORING_ROLES})
    @api_tools.endpoint_metrics
    @require_project_settings_admin
    def post(self, project_id: int, **kwargs):
        try:
            req = AnalyzeMonitoringRequest.model_validate(request.json if request.is_json else {})
        except ValidationError as exc:
            return exc.errors(include_url=False, include_context=False, include_input=False), 400
        user_id = auth.current_user().get("id")

        if not is_monitored(project_id, req.application_id):
            return {"error": "The agent is not monitored in this project"}, 404
        agent = default_version(project_id, req.application_id)
        if agent is None:
            return {"error": "The agent or its default version is gone"}, 404

        items = recent_items(project_id, req.application_id)
        runs, hidden = load_runs(project_id, items, req.runs, user_id)
        if not items:
            return {"error": "No monitoring results to analyze yet", "code": NO_RESULTS}, 409

        turns, turn_coverage = analysis.select_weak_turns(runs, mask=_mask)
        aggr = analysis.aggregates(items, load_executions(project_id, [run['run_id'] for run in runs]))
        coverage = {'runs': len(runs), 'run_ids': [run['run_id'] for run in runs],
                    'hidden_private_cases': hidden, **turn_coverage}
        base = {
            'application_id': req.application_id, 'version_id': agent['version_id'],
            'version_name': agent['version_name'], 'version_status': agent['version_status'],
            'instructions_sha256': agent['instructions_sha256'], 'instructions': agent['instructions'],
            'default_dataset_id': agent.get('default_dataset_id'), 'aggregates': aggr, 'coverage': coverage,
        }
        if not turns and not analysis.has_problems(aggr):
            # A clean record is an answer: asking the model to find fault in it is how ungrounded
            # findings get made.
            return AnalyzeMonitoringResponse(
                **base, diagnosis="Every recent result scored 70 or more and none was Not Evaluated, "
                                  "so there is nothing to improve from this data.").model_dump(), 200
        if not runs:
            # Only Not Evaluated results: no run to read and no turn to cite, so every item the model
            # wrote would be dropped. The reasons are the answer.
            return AnalyzeMonitoringResponse(
                **base, diagnosis=analysis.not_evaluated_diagnosis(aggr)).model_dump(), 200

        template = get_service_prompt(SERVICE_PROMPT_KEY)
        if not template:
            return {"error": f"Service prompt '{SERVICE_PROMPT_KEY}' is not configured"}, 500
        try:
            system_prompt = build_prompt(template, agent=agent, turns=turns, aggr=aggr, coverage=coverage)
        except (KeyError, IndexError, ValueError):
            log.exception("analyze_monitoring: malformed service prompt")
            return {"error": f"Service prompt '{SERVICE_PROMPT_KEY}' template is malformed"}, 500

        # Same model resolution, call and JSON parsing as Enhance with AI
        llm_settings, error = EnhanceAPI._resolve_llm_settings(project_id, req)  # pylint: disable=W0212
        if error:
            return error
        raw_text, error = EnhanceAPI._call_llm(self, project_id, user_id, system_prompt, llm_settings)  # pylint: disable=W0212
        if error:
            return error
        parsed, error = EnhanceAPI._parse_json(raw_text)  # pylint: disable=W0212
        if error:
            return error

        parsed = analysis.mask_strings(parsed, _mask)
        known = analysis.known_turns(runs)
        kept, dropped = {}, {}
        for field, (model, cap) in _ITEM_MODELS.items():
            values = parsed.get(field) if isinstance(parsed.get(field), list) else []
            grounded, ungrounded = analysis.ground([v for v in values if isinstance(v, dict)], known)
            # Each item is validated on its own: one bad value drops that item, not the whole answer
            valid, invalid = analysis.keep_valid(grounded, lambda item, m=model: m.model_validate(item).model_dump(), cap)
            kept[field], dropped[field] = valid, (len(values) - len(grounded)) + invalid
        # An instruction edit must also apply to the text it targets, or Accept would fail at apply
        applicable = [fix for fix in kept['agent_fixes'] if _patch_applies(_Patch(fix), agent['instructions'])]
        dropped['agent_fixes'] += len(kept['agent_fixes']) - len(applicable)
        kept['agent_fixes'] = applicable
        kept['findings'] = analysis.rank_findings(kept['findings'])

        conversations = analysis.turn_conversations(runs)
        for values in kept.values():
            for value in values:
                for ref in value.get('cited_turns') or []:
                    ref['conversation_id'] = conversations.get((ref.get('run_id'), ref.get('case_id')))
        coverage.update({f'discarded_{field}': count for field, count in dropped.items()})
        if any(dropped.values()):
            # Counts only: the items quote chat turns, which must not reach the logs
            log.warning("analyze_monitoring: dropped items for agent %s: %s", req.application_id, dropped)

        response = AnalyzeMonitoringResponse(**base, diagnosis=str(parsed.get('diagnosis') or ''), **kept)
        return response.model_dump(), 200


# The model each list's items must pass, and how many are kept
_ITEM_MODELS = {
    'findings': (Finding, MAX_FINDINGS),
    'agent_fixes': (MonitoringAgentFix, MAX_AGENT_FIXES),
    'dataset_cases': (DatasetCaseProposal, MAX_DATASET_CASES),
    'advisory': (AdvisoryItem, MAX_ADVISORY),
}


class _Patch:  # pylint: disable=R0903
    """The attributes ``_patch_applies`` reads, from a model dict."""

    def __init__(self, fix: dict):
        self.old_text = fix.get('old_text')
        self.replacement = fix.get('replacement') or ''
        self.replace_all = bool(fix.get('replace_all'))


class API(api_tools.APIBase):
    url_params = api_tools.with_modes([
        "<int:project_id>",
    ])

    mode_handlers = {
        PROMPT_LIB_MODE: PromptLibAPI,
    }

