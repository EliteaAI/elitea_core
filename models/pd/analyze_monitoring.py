"""Request/response contract for Analyze with AI over an agent's monitoring results.

Shaped like Enhance with AI (``enhance_from_eval``) so the review dialog reuses its instruction step
and fork/patch apply path. The differences: evidence is real turns across several runs, so every
citation is a ``(run_id, case_id)`` pair; findings are ranked; a new case can be added to the
agent's dataset; and tool, guardrail and HITL suggestions are advice only (never applied).
"""

from typing import List, Literal, Optional

from pydantic import BaseModel, Field, model_validator

from .enhance_from_eval import MAX_AGENT_FIXES, AgentFixItem
from .predict_llm import LLMSettingsRequest

MAX_FINDINGS = 8
MAX_DATASET_CASES = 8
MAX_ADVISORY = 8
MAX_RUNS = 5


class TurnRef(BaseModel):
    run_id: int
    case_id: int
    # Set by the server from the run snapshot, never by the model: the chat the turn came from
    conversation_id: Optional[int] = None


class AnalyzeMonitoringRequest(BaseModel):
    application_id: int = Field(description="Monitored agent to analyse.")
    runs: int = Field(default=3, ge=1, le=MAX_RUNS,
                      description="How many of its latest evaluated monitoring results to read.")
    llm_settings: Optional[LLMSettingsRequest] = Field(
        default=None, description="LLM model override. Defaults to the project's default model.")


class Finding(BaseModel):
    title: str
    impact: Literal['high', 'medium', 'low']
    rationale: str
    cited_turns: List[TurnRef] = Field(default_factory=list)


class MonitoringAgentFix(AgentFixItem):
    """An instruction edit, cited by turn instead of by dataset case."""
    cited_turns: List[TurnRef] = Field(default_factory=list)


class DatasetCaseProposal(BaseModel):
    """A new case for the agent's default eval dataset, built from a failing real turn."""
    input: str = Field(min_length=1)
    expected_output: Optional[str] = None
    rationale: str
    cited_turns: List[TurnRef] = Field(default_factory=list)


class AdvisoryItem(BaseModel):
    """A change outside the instructions (a toolkit setting, a guardrail, an approval step). Shown
    for the admin to act on; the platform does not apply it."""
    kind: Literal['toolkit', 'guardrail', 'hitl', 'other']
    text: str
    cited_turns: List[TurnRef] = Field(default_factory=list)


class AnalyzeCoverage(BaseModel):
    runs: int = 0
    run_ids: List[int] = Field(default_factory=list)
    weak_turns_total: int = 0
    weak_turns_shown: int = 0
    hidden_private_cases: int = 0
    discarded_findings: int = 0
    discarded_agent_fixes: int = 0
    discarded_dataset_cases: int = 0
    discarded_advisory: int = 0


class AnalyzeMonitoringResponse(BaseModel):
    application_id: Optional[int] = None
    # The version the fixes target (the agent's default, which monitoring evaluates) and the hash
    # of its instructions: the fork/patch apply path refuses a patch built on text since changed
    version_id: Optional[int] = None
    version_name: Optional[str] = None
    version_status: Optional[str] = None
    instructions_sha256: Optional[str] = None
    instructions: Optional[str] = None
    default_dataset_id: Optional[int] = None
    # The version whose results were read: only its turns are evidence about its instructions
    evidence_version_id: Optional[int] = None
    evidence_version_name: Optional[str] = None
    diagnosis: str = ''
    findings: List[Finding] = Field(default_factory=list)
    agent_fixes: List[MonitoringAgentFix] = Field(default_factory=list)
    dataset_cases: List[DatasetCaseProposal] = Field(default_factory=list)
    advisory: List[AdvisoryItem] = Field(default_factory=list)
    aggregates: dict = Field(default_factory=dict)
    coverage: AnalyzeCoverage = Field(default_factory=AnalyzeCoverage)

    @model_validator(mode='after')
    def _enforce_caps(self):
        for name, cap in (('findings', MAX_FINDINGS), ('agent_fixes', MAX_AGENT_FIXES),
                          ('dataset_cases', MAX_DATASET_CASES), ('advisory', MAX_ADVISORY)):
            if len(getattr(self, name)) > cap:
                raise ValueError(f'too many {name}: {len(getattr(self, name))} > {cap}')
        return self
