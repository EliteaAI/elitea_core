"""Swagger text of the Schedules API (EL-7011, owner change request 2026-10-21).

One entry per row of `ROUTES` in `api/v2/schedules.py`, with the same (method, URL tail) key; a test
checks that both tables match. `Module._register_openapi` registers every entry under the
`elitea_core/schedules` tag and keeps it out of the MCP tools.
"""
from typing import get_args

from ..models.pd.entity_schedule import (
    ScheduleConnectionsCheck,
    ScheduleCreate,
    ScheduleEdit,
    ScheduleRiskCheck,
    WebhookSecretAction,
)
from ..models.pd.generate_schedule_draft import GenerateScheduleDraftRequest
from ..models.pd.schedule_list import INDEX_NAME_MAX, MAX_DB_ID, EntityType, RunStatus, RunTrigger, SortBy, SortOrder
from ..models.pd.schedule_run import ScheduleRunDecision, ScheduleRunRequest
from .constants import PROMPT_LIB_MODE, SCHEDULES_PROJECT_PATH
from .schedule_item_handlers import ENABLED_NOT_EDITABLE, MAX_RUNS_LIMIT, RUN_NOT_FOUND
from .schedule_project_handlers import MAX_EXPORT_IDS, SchedulePreferenceUpdate
from .error_text import NOT_FOUND_TEXT
from .schedule_settings import ScheduleProjectSettings

BASE_URL = f"/api/v2/elitea_core/schedules/{SCHEDULES_PROJECT_PATH}"
ITEM = "<int:schedule_id>"
OWNER_OR_ADMIN = "the owner with `{permission}`, or a schedules admin (`schedules.admin`)"

PROJECT_PARAMS = [
    {"name": "mode", "in": "path", "required": True, "schema": {"type": "string", "default": PROMPT_LIB_MODE},
     "description": f"Mode (default: {PROMPT_LIB_MODE})"},
    {"name": "project_id", "in": "path", "required": True, "schema": {"type": "integer"}, "description": "Project id"},
]
ITEM_PARAMS = [*PROJECT_PARAMS, {"name": "schedule_id", "in": "path", "required": True,
                                 "schema": {"type": "integer", "minimum": 1, "maximum": MAX_DB_ID},
                                 "description": "Schedule id"}]
RUN = f"{ITEM}/runs/<int:run_id>"
RUN_PARAMS = [*ITEM_PARAMS, {"name": "run_id", "in": "path", "required": True,
                             "schema": {"type": "integer", "minimum": 1, "maximum": MAX_DB_ID},
                             "description": "Run id, from the runs list or the run answer"}]
LIST_QUERY_PARAMS = [
    {"name": "entity_type", "in": "query", "schema": {"type": "string", "enum": list(get_args(EntityType))},
     "description": "Only schedules of this entity kind"},
    {"name": "status", "in": "query", "schema": {"type": "string", "enum": list(get_args(RunStatus))},
     "description": "Only schedules whose last run has this status"},
    {"name": "enabled", "in": "query", "schema": {"type": "boolean"}, "description": "True: active, false: paused"},
    {"name": "owner_ids", "in": "query", "schema": {"type": "array", "items": {"type": "integer"}},
     "description": "Only schedules of these owners, repeated or comma-separated; schedules admin only"},
    {"name": "entity_id", "in": "query", "schema": {"type": "integer"},
     "description": "Only schedules of this agent or pipeline; with `entity_type=toolkit_index`, of this toolkit"},
    {"name": "index_name", "in": "query", "schema": {"type": "string", "maxLength": INDEX_NAME_MAX},
     "description": "Only the schedule of this index name (Toolkit Index schedules)"},
    {"name": "version_id", "in": "query", "schema": {"type": "integer"},
     "description": "Only schedules that run this version"},
    {"name": "search", "in": "query", "schema": {"type": "string"}, "description": "Match on schedule, entity, toolkit or index name"},
    {"name": "trigger_kind", "in": "query", "schema": {"type": "string", "enum": ["cron", "webhook"], "default": "cron"},
     "description": "Row kind; the default lists schedules only"},
    {"name": "webhook_type", "in": "query", "schema": {"type": "string", "enum": ["github", "gitlab", "custom"]},
     "description": "Only webhooks of this sender"},
    {"name": "limit", "in": "query", "schema": {"type": "integer", "default": 20, "minimum": 1, "maximum": 100},
     "description": "Rows per page"},
    {"name": "offset", "in": "query", "schema": {"type": "integer", "default": 0, "minimum": 0},
     "description": "Rows to skip"},
    {"name": "sort_by", "in": "query", "schema": {"type": "string", "default": "next_run", "enum": list(get_args(SortBy))},
     "description": "Sort column"},
    {"name": "sort_order", "in": "query",
     "schema": {"type": "string", "enum": list(get_args(SortOrder)), "default": "asc"}, "description": "Sort direction"},
]
APPLICATION_QUERY = {"name": "application_id", "in": "query", "required": True,
                     "schema": {"type": "integer", "minimum": 1, "maximum": MAX_DB_ID},
                     "description": "Agent or pipeline id"}
RUNS_QUERY_PARAMS = [
    {"name": "limit", "in": "query", "schema": {"type": "integer", "default": 20, "minimum": 1},
     "description": f"Rows per page; a value above {MAX_RUNS_LIMIT} is lowered to {MAX_RUNS_LIMIT}"},
    {"name": "offset", "in": "query", "schema": {"type": "integer", "default": 0, "minimum": 0},
     "description": "Rows to skip"},
    {"name": "status", "in": "query", "schema": {"type": "string", "enum": list(get_args(RunStatus))},
     "description": "Only runs with this status"},
    {"name": "trigger", "in": "query", "schema": {"type": "string", "enum": list(get_args(RunTrigger))},
     "description": "Only runs with this stored trigger; `cron` is a scheduled run"},
    {"name": "version_id", "in": "query", "schema": {"type": "integer", "minimum": 1, "maximum": MAX_DB_ID},
     "description": "Only runs of this version"},
]
EXPORT_QUERY_PARAMS = [
    {"name": "ids", "in": "query", "schema": {"type": "string"},
     "description": f"Comma-separated schedule ids, at most {MAX_EXPORT_IDS}; all schedules when absent"},
]
OWNER_BODY = {"required": True, "content": {"application/json": {"schema": {
    "type": "object", "required": ["owner_id"],
    "properties": {"owner_id": {"type": "integer", "description": "User id of the new owner, a project member",
                                "examples": [20]}},
}, "examples": {"example1": {"value": {"owner_id": 20}}}}}}
IMPORT_BODY = {"required": True, "content": {"multipart/form-data": {"schema": {
    "type": "object", "required": ["file"],
    "properties": {"file": {"type": "string", "format": "binary",
                            "description": "Schedule YAML file, as Export writes it"}},
}}}}

DETAILS_EXAMPLE = {
    "id": 12, "name": "Daily digest", "description": "Send the team digest every work day",
    "entity_type": "agent", "application_id": 42, "version_id": 420, "run_mode": None,
    "prompt": "Write the digest for {{ team }}", "variables": [{"name": "team", "value": "Platform"}],
    "cron": "0 9 * * 1-5", "timezone": "Europe/Warsaw", "expires_at": None, "enabled": True,
    "created_by": 20, "owner": {"id": 20, "name": "Ann Smith"}, "updated_by": 20,
    "next_run": "2026-10-22T07:00:00+00:00", "last_run": None, "last_run_status": None, "disabled_reason": None,
    "approval_rule": "pause_and_ask", "allowed_actions": ["run", "edit", "pause", "delete"],
    "run_without_asking_allowed": False, "needs_reconfirm": False, "signed": None, "recommended": None,
}
SAVED_EXAMPLE = {**DETAILS_EXAMPLE, "warnings": []}
LIST_EXAMPLE = {"total": 1, "run_without_asking_allowed": False, "rows": [{
    "id": 12, "name": "Daily digest", "description": None, "entity_type": "agent", "run_mode": None,
    "application_id": 42, "entity_name": "Digest agent", "version_id": 420, "version_name": "base",
    "cron": "0 9 * * 1-5", "timezone": "Europe/Warsaw", "enabled": True, "disabled_reason": None,
    "next_run": "2026-10-22T07:00:00+00:00", "last_run": "2026-10-21T07:00:00+00:00", "last_run_status": "success",
    "last_run_reason": None, "last_conversation_id": 901, "expires_at": None,
    "owner": {"id": 20, "name": "Ann Smith"}, "allowed_actions": ["run", "edit", "pause", "delete"],
}]}
RUNS_EXAMPLE = {"total": 1, "rows": [{
    "id": 77, "trigger": "cron", "status": "success", "reason": None, "conversation_id": 901, "requested_by": 20,
    "started_at": "2026-10-21T07:00:00+00:00", "finished_at": "2026-10-21T07:01:10+00:00",
    "version_id": 420, "duration_ms": 70000, "version_label": "v3", "tokens": 2140, "cost_usd": 0.03,
}]}
RUN_DETAIL_EXAMPLE = {
    "id": 78, "trigger": "test", "status": "success", "reason": None, "conversation_id": 902, "requested_by": 20,
    "started_at": "2026-10-21T09:00:00+00:00", "finished_at": "2026-10-21T09:00:38+00:00", "version_id": 420,
    "duration_ms": 38000, "version_label": "v3", "principal_label": "Ann Smith (schedule owner)",
    "risk_outcome": "needs_approval", "decider_id": 20, "approval_rule": "pause_and_ask", "approval_expires_at": None,
    "can_approve_all": False,
    "summary": {"duration_ms": 38000, "tokens": 2140, "cost_usd": 0.03},
    "events": [
        {"at": "2026-10-21T09:00:00.120000+00:00", "kind": "started", "level": "info",
         "text": "Test run started · trigger: test · version v3", "trigger": "test", "version_id": 420,
         "owner_id": 20},
        {"at": "2026-10-21T09:00:00.410000+00:00", "kind": "account", "level": "info",
         "text": "Account: Ann Smith (schedule owner)"},
        {"at": "2026-10-21T09:00:00.900000+00:00", "kind": "risk_check", "level": "warning",
         "text": "Risk check: needs approval for github · create_issue"},
        {"at": "2026-10-21T09:00:01.050000+00:00", "kind": "agent_started", "level": "info",
         "text": "Agent started: Digest agent"},
        {"at": "2026-10-21T09:00:06.300000+00:00", "kind": "tool_call", "level": "info",
         "text": "Tool call: github · list_issues (1200 ms): 12 open issues", "toolkit": "github",
         "tool": "list_issues", "summary": "12 open issues", "duration_ms": 1200},
        {"at": "2026-10-21T09:00:09.000000+00:00", "kind": "paused", "level": "warning",
         "text": "Paused for approval: github · create_issue", "toolkit": "github", "tool": "create_issue",
         "tools": [{"toolkit": "github", "tool": "create_issue"}]},
        {"at": "2026-10-21T09:00:30.000000+00:00", "kind": "decision", "level": "info",
         "text": "Approved by the schedule owner", "action": "approve", "by": 20},
        {"at": "2026-10-21T09:00:38.000000+00:00", "kind": "finished", "level": "success",
         "text": "Run finished: success", "status": "success"},
    ],
}
IMPORT_EXAMPLE = {
    "created": [{"name": "Weekly report", "schedule_id": 13}], "updated": [{"name": "Daily digest", "schedule_id": 12}],
    "skipped": [], "failed": [{"name": "Old job", "reason": "The agent of this schedule is not in the project"}],
}
DRAFT_EXAMPLE = {"draft": {
    "name": "Daily digest", "description": None, "entity_type": "agent", "application_id": 42, "version_id": 420,
    "run_mode": None, "prompt": "Write the digest", "variables": [], "cron": "0 9 * * 1-5",
    "timezone": "Europe/Warsaw", "expires_at": None, "approval_rule": "pause_and_ask",
}, "warnings": [{"field": "version_id", "reason": "unknown"}]}

SIGNIN_FINDING = {
    "code": "personal_signin_required", "message": "Toolkit \"github-personal\" needs a personal sign-in; "
    "a scheduled run cannot sign in", "toolkit": "github-personal", "toolkit_type": "github",
    "reason": "needs a personal sign-in", "fix": {"entity_type": "agent", "id": 42, "version_id": 420},
}
SENSITIVE_FINDING = {
    "code": "sensitive_action", "message": "Tool \"send_email\" of toolkit \"Outlook\" needs approval",
    "toolkit": "Outlook", "toolkit_type": "outlook", "tool": "send_email", "risk_level": "needs_approval",
    "badge": "sends_messages", "effect": "Sends e-mail to people inside and outside the company",
}
PERSONAL_FINDING = {
    "code": "personal_credential", "message": "Toolkit \"Jira\" runs with the owner's personal Jira credential",
    "toolkit": "Jira", "toolkit_type": "jira", "tool": None, "risk_level": "needs_approval",
    "badge": "personal_credential", "effect": "Runs with the owner's personal Jira credential.",
}
FINGERPRINT = "3f1c9a0e5b7d4c2a8e6f0b1d3c5a7e9f2b4d6f8a0c2e4a6b8d0f2a4c6e8b0d2f"
CHECK_EXAMPLE = {
    "blocking": [], "sensitive": [SENSITIVE_FINDING, PERSONAL_FINDING],
    "notices": [{"code": "token_may_expire", "message": "The token of toolkit \"Jira\" may expire"}],
    "run_without_asking_allowed": True, "fingerprint": FINGERPRINT,
}
SAVE_CONFLICTS = (
    ("`schedule_blocked`, `risk_confirmation_required` or `risk_changed` (the body has the findings and "
     "the `fingerprint`), `connections_not_ready` for a webhook whose toolkit cannot run unattended (the body "
     "has the `rows` of the Connections check), `index_scheduled` (this toolkit index already has a schedule), "
     "or the project limit of active schedules"), {
        "code": "risk_confirmation_required",
        "error": "Review the sensitive tools, then save again with `risk_ack` and this fingerprint",
        "blocking": [], "sensitive": [SENSITIVE_FINDING], "notices": [], "fingerprint": FINGERPRINT,
    })
SAVE_BAD_INPUT = (
    ("An invalid field; \"Run without asking\" is not allowed (`approval_rule_not_allowed`); or the "
     "`risk_ack` name does not match (`risk_name_mismatch`, `field: risk_ack`)"), {
        "code": "risk_name_mismatch", "error": "Type the schedule name exactly to confirm \"Run without asking\"",
        "field": "risk_ack", "blocking": [], "sensitive": [SENSITIVE_FINDING], "notices": [],
        "fingerprint": FINGERPRINT,
    })
RISK_REVIEW_TEXT = (
    "The risk review runs first and every refusal has a stable `code`, a human `error` text, the findings "
    "(`blocking`, `sensitive`, `notices`) and the `fingerprint`. A blocking finding answers 409 "
    "`schedule_blocked`: fix the agent or pipeline. Sensitive tools or a personal credential without an "
    "acknowledgement answer 409 "
    "`risk_confirmation_required`: save again with `risk_ack: {fingerprint, confirmed_name}`. For "
    "\"Run without asking\", `confirmed_name` must equal the schedule name, else 400 `risk_name_mismatch` "
    "(`field: risk_ack`). A fingerprint that no longer matches the tools answers 409 `risk_changed`: review "
    "the new findings and confirm again. A confirmed \"Run without asking\" records who confirmed and when."
)

ERRORS = {
    400: "Invalid input; the body names the error and, for a field, the `field`",
    403: "No permission for this operation",
    404: "Schedule not found, or another owner's schedule",
    409: "Conflict",
    500: "Server error",
    502: "The model failed or its answer could not be used",
    503: "A service the operation needs is unavailable",
}
# The refusal body of every error answer: a stable `code`, a human `error`, and extra keys (`field`, findings)
DEFAULT_CODES = {400: "invalid_input", 403: "forbidden", 404: "not_found", 409: "conflict", 500: "server_error",
                 502: "model_failed", 503: "service_unavailable"}


REFUSAL_NAME = "ScheduleRefusal"
REFUSAL_REF = {"$ref": f"#/components/schemas/{REFUSAL_NAME}"}
REFUSAL_SCHEMA = {
    "type": "object", "required": ["code", "error"],
    "description": "The body of every refused Schedules call. A refusal may carry more keys that name its findings.",
    "properties": {
        "code": {"type": "string", "description": "A stable code for the refusal", "examples": ["invalid_input"]},
        "error": {"type": "string", "description": "A plain message for the user", "examples": ["Choose a version"]},
        "field": {"type": "string", "description": "The one wrong input, when there is one", "examples": ["version_id"]},
    },
    "additionalProperties": True,
}


CONNECTIONS_EXAMPLE = {"rows": [
    {"toolkit": "Mail", "toolkit_type": "outlook", "status": "ok", "reason": None, "credential_uuid": "5c1e...",
     "credential_type": "outlook", "credential_title": "team_outlook", "private": False, "login": "ok"},
    {"toolkit": "Remote tools", "toolkit_type": "mcp", "status": "unsupported",
     "reason": "Webhooks cannot wait for a sign-in; use a toolkit with a saved login."}],
    "all_ok": False, "blocking": True, "lost_login": False}


def _responses(code: int, text: str, example: dict | None, errors: dict) -> dict:
    """The success answer with its JSON example, then the main error answers; an error text None takes the default.

    Every 4xx answer points to the shared `ScheduleRefusal` schema and keeps its own example; a 404 example
    shows the one not-found text the server answers, its description says when it happens.
    """
    success = {"description": text}
    if example is not None:
        success["content"] = {"application/json": {"example": example}}
    answers = {str(code): success}
    for error, value in errors.items():
        description, error_example = value if isinstance(value, tuple) else (value, None)
        description = description or ERRORS[error]
        error_text = NOT_FOUND_TEXT if error == 404 else description
        refusal = {"code": DEFAULT_CODES[error], "error": error_text, **(error_example or {})}
        body = {"schema": REFUSAL_REF, "example": refusal} if 400 <= error < 500 else {"example": refusal}
        answers[str(error)] = {"description": description, "content": {"application/json": body}}
    return answers


def add_refusal_schema(registry) -> None:
    """Put `ScheduleRefusal` into `components.schemas` of every spec the registry builds.

    lean: the shared registry fills components only from request and response models, so the spec
    builders are wrapped once; drop this when the registry takes extra components.
    """
    for name in ("get_plugin_spec", "get_combined_spec"):
        build = getattr(registry, name)
        if getattr(build, "adds_schedule_refusal", False):
            continue

        def wrapped(*args, _build=build, **kwargs):
            spec = _build(*args, **kwargs)
            if spec:
                spec["components"]["schemas"].setdefault(REFUSAL_NAME, REFUSAL_SCHEMA)
            return spec

        wrapped.adds_schedule_refusal = True
        setattr(registry, name, wrapped)


def _text(what: str, who: str, errors: str) -> str:
    """A description for people: what the operation does, who may call it, the main errors."""
    return f"{what}\n\nWho may call: {who}.\n\nErrors: {errors}."


TEST_RUN_UNAVAILABLE_TEXT = "Test runs are not available: the admin task `migrate_schedule_test_runs` did not run"

OPERATIONS = {
    ("get", ""): {
        "name": "List schedules",
        "summary": "List schedules",
        "description": _text(
            "Answer one page of schedules with filters, sort and paging. Each row has the owner's name "
            "and the actions the caller may take on it.",
            "a project member with `schedules.list`; only a schedules admin sees other owners' schedules",
            "400 an invalid query option; 403 no permission"),
        "parameters": PROJECT_PARAMS + LIST_QUERY_PARAMS,
        "responses": _responses(200, "One page: `total` and `rows`", LIST_EXAMPLE, {
            400: "An invalid query option; the error names it", 403: None}),
    },
    ("post", ""): {
        "name": "Create a schedule",
        "summary": "Create a schedule",
        "description": _text(
            "Create a schedule for an agent or a pipeline version, or for a toolkit index (`entity_type=toolkit_index` "
            "with `toolkit_id` and `index_name`; it has no version, prompt or risk review, and runs the saved index "
            "settings; its cron has a longer minimum interval). The caller becomes the owner; "
            "the body never sets the owner. The answer has the findings of the risk review as `warnings`. "
            + RISK_REVIEW_TEXT,
            "a project member with `schedules.create`",
            "400 an invalid field, `approval_rule_not_allowed` or `risk_name_mismatch` (`risk_ack`); "
            "403 no permission; 404 the agent or pipeline is not found or not visible; 409 "
            "`schedule_blocked`, `risk_confirmation_required`, `risk_changed`, or the project limit of active schedules"),
        "parameters": PROJECT_PARAMS,
        "request_body": ScheduleCreate,
        "responses": _responses(201, "Created: the schedule details and `warnings`", SAVED_EXAMPLE, {
            400: SAVE_BAD_INPUT, 403: None, 404: "The agent or pipeline is not found or not visible",
            409: SAVE_CONFLICTS}),
    },
    ("post", "check"): {
        "name": "Check the risks of a schedule",
        "summary": "Check the risks before a save",
        "description": _text(
            "Run the risk review of a version before a save; nothing is written. `blocking` findings refuse "
            "the save (personal sign-in, human input step, missing credential); each has `fix`, the agent or "
            "pipeline version to open. `sensitive` tools need `risk_ack` on the save; each has `toolkit_type`, "
            "`badge` and `effect`. A toolkit that runs with the owner's personal (private) credential is a "
            "`personal_credential` item in `sensitive`: `tool` is null and `badge` is `personal_credential`. "
            "`notices` never block. `run_without_asking_allowed` is false when the project "
            "does not allow the rule or a tool could not be checked. Send the `fingerprint` back in `risk_ack`. "
            "An edit sends `schedule_id`: the scan runs as the schedule owner, and the answer adds `confirmed`, "
            "true when the schedule keeps \"Run without asking\" with this fingerprint stored, so the save "
            "needs no new `risk_ack`. A waiting run sends `schedule_id` and `run_id`: the scan runs as the user "
            "the run acts as (the person who pressed Run now, else the owner), never as a user the client names, "
            "and the answer has no `confirmed`.",
            "a project member with `schedules.create`, as for a create; with `run_id` also `schedules.run`",
            "400 an invalid field (`run_id` needs `schedule_id`), or a version that is not of the agent or "
            "pipeline; 403 no permission, or `run_id` without `schedules.run`; 404 the agent or pipeline, or the "
            "`schedule_id`, is not visible, or the `run_id` is unknown or of another schedule"),
        "parameters": PROJECT_PARAMS,
        "request_body": ScheduleRiskCheck,
        "responses": _responses(200, "The risk review", CHECK_EXAMPLE, {
            400: ("A version that is not of the agent or pipeline", {
                "error": "The version does not belong to this agent or pipeline", "field": "version_id"}),
            403: None, 404: "The agent or pipeline, the schedule of `schedule_id` or its run `run_id` is not visible"}),
    },
    ("post", "connections"): {
        "name": "Check the connections of a schedule",
        "summary": "Check that every toolkit can run unattended",
        "description": _text(
            "One row per toolkit of the version, its sub-agents included: `ok`, `sign_in_required` or `unsupported` "
            "with a `reason`. A saved Microsoft login (SharePoint, Outlook, Teams, Dataverse) gets a real token "
            "refresh of the login saved on the server; a browser session never counts. A toolkit that signs in "
            "only in a browser (remote MCP, OpenAPI with OAuth) or acts with the signed-in person's account is "
            "`unsupported`. `blocking` is true for a webhook with any row that is not ok: its save is refused. "
            "With `schedule_id` the check runs as the trigger's owner; when the caller is the owner it saves the "
            "credential references, and an expired or removed saved login switches off every trigger of the owner "
            "using that credential (`lost_login` is true when it did).",
            "a project member with `schedules.create`, as for the risk check",
            "400 an invalid field; 403 no permission; 404 the agent or pipeline, or the `schedule_id`, is not visible"),
        "parameters": PROJECT_PARAMS,
        "request_body": ScheduleConnectionsCheck,
        "responses": _responses(200, "The connections", CONNECTIONS_EXAMPLE, {
            400: None, 403: None, 404: "The agent or pipeline, or the schedule of `schedule_id`, is not visible"}),
    },
    ("get", ITEM): {
        "name": "Read a schedule",
        "summary": "Read a schedule",
        "description": _text(
            "Answer the details of one schedule, with the owner's name and the allowed actions.",
            OWNER_OR_ADMIN.format(permission="schedules.details"),
            "403 no permission; 404 not found, or another owner's schedule for a regular user"),
        "parameters": ITEM_PARAMS,
        "responses": _responses(200, "The schedule details", DETAILS_EXAMPLE, {403: None, 404: None}),
    },
    ("put", ITEM): {
        "name": "Edit a schedule",
        "summary": "Edit a schedule",
        "description": _text(
            "Change the fields of a schedule; send only the fields to change. The owner never changes. "
            "This call does not pause or resume: a body with `enabled` answers 400, use the pause and "
            "resume actions. When an admin edits another owner's schedule, the owner gets a notice. "
            "The risk review checks the resulting version, name and rule. " + RISK_REVIEW_TEXT
            + " A change back to \"Pause and ask me\" clears the recorded confirmation.",
            OWNER_OR_ADMIN.format(permission="schedules.update"),
            "400 an invalid field, `enabled` in the body, `approval_rule_not_allowed` or `risk_name_mismatch` "
            "(`risk_ack`); 403 no permission; 404 not found; 409 `schedule_blocked`, "
            "`risk_confirmation_required` or `risk_changed`"),
        "parameters": ITEM_PARAMS,
        "request_body": ScheduleEdit,
        "responses": _responses(200, "The schedule details and `warnings`", SAVED_EXAMPLE, {
            400: (SAVE_BAD_INPUT[0] + "; or `enabled` in the body", ENABLED_NOT_EDITABLE[0]), 403: None, 404: None,
            409: ("`schedule_blocked`, `risk_confirmation_required` or `risk_changed`; the body has the findings",
                  {**SAVE_CONFLICTS[1], "code": "schedule_blocked", "sensitive": [], "blocking": [SIGNIN_FINDING],
                   "error": "You can't save this schedule: a scheduled run cannot do what the blocking findings need"})}),
    },
    ("delete", ITEM): {
        "name": "Delete a schedule",
        "summary": "Delete a schedule",
        "description": _text(
            "Delete a schedule. The conversations of its runs stay. When an admin deletes another "
            "owner's schedule, the owner gets a notice.",
            OWNER_OR_ADMIN.format(permission="schedules.delete"),
            "403 no permission; 404 not found"),
        "parameters": ITEM_PARAMS,
        "responses": _responses(204, "Deleted; no body", None, {403: None, 404: None}),
    },
    ("post", f"{ITEM}/pause"): {
        "name": "Pause a schedule",
        "summary": "Pause a schedule",
        "description": _text(
            "Stop the schedule from starting new runs. A run in progress goes on. No request body. "
            "When an admin pauses another owner's schedule, the owner gets a notice.",
            OWNER_OR_ADMIN.format(permission="schedules.update"),
            "403 no permission; 404 not found"),
        "parameters": ITEM_PARAMS,
        "responses": _responses(200, "The paused schedule", {**SAVED_EXAMPLE, "enabled": False, "allowed_actions": [
            "run", "edit", "resume", "delete"]}, {403: None, 404: None}),
    },
    ("post", f"{ITEM}/resume"): {
        "name": "Resume a schedule",
        "summary": "Resume a schedule",
        "description": _text(
            "Start a paused schedule again and compute its next run. No request body. The schedule "
            "needs a version, and the project must stay within its limit of active schedules.",
            OWNER_OR_ADMIN.format(permission="schedules.update"),
            "400 the schedule has no version (`field: version_id`); 403 no permission; 404 not found; "
            "409 the project limit of active schedules"),
        "parameters": ITEM_PARAMS,
        "responses": _responses(200, "The active schedule with its next run", SAVED_EXAMPLE, {
            400: ("The schedule has no version", {
                "error": "Choose a version before you resume this schedule", "field": "version_id"}),
            403: None, 404: None, 409: "The project limit of active schedules is reached"}),
    },
    ("post", f"{ITEM}/run"): {
        "name": "Run a schedule now",
        "summary": "Run a schedule now",
        "description": _text(
            "Start a run now (`manual`) or a test run (`test`). Only one run of a schedule is active at a time. "
            "A webhook runs only as `test` with a sample `payload` (at most 512 KB, not stored), through the "
            "delivery path. The run acts as the caller. An admin's run always pauses before a sensitive action, and "
            "the owner of the schedule approves or rejects that pause.",
            "the owner or a holder of `schedules.admin`, with `schedules.run`",
            "400 an invalid trigger or payload; 403 no permission; 404 not found, or a schedule outside the caller's "
            "scope; 409 the version is deleted, or a run is active (`run_active`); `active_run_id` is the id of the "
            "active run, or null when that run belongs to another user or is an index run that has no run row; "
            "500 the run could not start"),
        "parameters": ITEM_PARAMS,
        "request_body": ScheduleRunRequest,
        "responses": _responses(202, "The run started", {"run_id": 77, "platform_run_id": "4e8bf494-57fe-4e97-9bfe-640448ef7a4d", "application_id": 12}, {
            400: None, 403: "No permission", 404: None,
            409: ("The version is deleted, or a run is active. `active_run_id` is null when the active run "
                  "belongs to another user or is an index run", {
                "error": "A run of this schedule is active", "active_run_id": 76}),
            500: "The run could not start"}),
    },
    ("post", "test_run"): {
        "name": "Test a schedule that is not saved",
        "summary": "Test run of an unsaved form",
        "description": _text(
            "Start a Test Run of the Save form. The body is the Save body. The values are stored on one run row of "
            "trigger `test` that has no schedule, and the run starts with the same risk, sign-in and credential "
            "checks as a saved run. No schedule row is written, so the schedule list, Last Run, Next Run, the "
            "export, the project cap and the tick never see a Test Run. Only one Test Run is active per agent or "
            "pipeline and caller. The caller keeps the newest 50 Test Runs of an agent or pipeline; an older "
            "run and its chat are deleted.",
            "a project member with `schedules.run`",
            "400 an invalid field (the Save rules) or `approval_rule_not_allowed`; 403 no permission; "
            "404 the agent or pipeline is not visible; 409 `run_active`: `active_run_id` is the id of the "
            "active run, or null when that run belongs to another user or is an index run that has no run row; "
            "500 `run_start_failed`; 503 `test_run_unavailable` (the admin task `migrate_schedule_test_runs` "
            "did not run)"),
        "parameters": PROJECT_PARAMS,
        "request_body": ScheduleCreate,
        "responses": _responses(202, "The test run started", {"run_id": 77, "platform_run_id": "4e8bf494-57fe-4e97-9bfe-640448ef7a4d", "application_id": 12}, {
            400: None, 403: None, 404: None,
            409: ("A test run of this agent or pipeline is active. `active_run_id` is null when the active run "
                  "belongs to another user or is an index run", {
                "error": "A test run of this schedule is active", "active_run_id": 76}),
            500: "The run could not start", 503: TEST_RUN_UNAVAILABLE_TEXT}),
    },
    ("get", "test_run"): {
        "name": "List the test runs of the Save form",
        "summary": "List the Test Runs of an agent",
        "description": _text(
            "Answer the caller's own Test Runs for `application_id`, newest first, with the total before paging. "
            "The rows have the fields of the runs list.",
            "a project member with `schedules.run`; only the caller's own runs are read",
            "400 an invalid query option or a missing `application_id`; 403 no permission; "
            "503 `test_run_unavailable`"),
        "parameters": [*PROJECT_PARAMS, APPLICATION_QUERY, *RUNS_QUERY_PARAMS],
        "responses": _responses(200, "The test runs", {"total": 0, "rows": []}, {
            400: None, 403: None, 503: TEST_RUN_UNAVAILABLE_TEXT}),
    },
    ("get", "test_run/<int:run_id>"): {
        "name": "Read one test run of the Save form",
        "summary": "Read one Test Run",
        "description": _text(
            "Answer one of the caller's own Test Runs for `application_id`, with the body of the run detail of a "
            "saved schedule: status, events, summary, conversation_id, version_label, tokens, cost_usd. "
            "`approval_rule` is the one of the stored form; `can_approve_all` is as for a run of a saved schedule.",
            "a project member with `schedules.run`; another owner's run, a run of a saved schedule and a run of "
            "another agent or pipeline are 404",
            "400 a missing `application_id`; 403 no permission; 404 not found; "
            "503 `test_run_unavailable`"),
        "parameters": [*PROJECT_PARAMS, APPLICATION_QUERY,
                       {"name": "run_id", "in": "path", "required": True,
                        "schema": {"type": "integer", "minimum": 1, "maximum": MAX_DB_ID},
                        "description": "Run id, from the test run answer or the test run list"}],
        "responses": _responses(200, "The run", {"id": 77, "status": "success", "events": [], "summary": "Done", "conversation_id": 410,
                                    "version_label": "base", "tokens": 1200, "cost_usd": 0.004},
                              {400: None, 403: None, 404: "The run is not a Test Run of the caller",
                               503: TEST_RUN_UNAVAILABLE_TEXT}),
    },
    ("post", "test_run/<int:run_id>/decision"): {
        "name": "Decide a waiting test run",
        "summary": "Decide a waiting Test Run",
        "description": _text(
            "Answer a Test Run that waits for the caller to add credentials. `approve` checks the credentials once "
            "more and starts the run again; `reject` ends it as failed. A run with a chat is decided in that chat.",
            "the caller who started the Test Run, with `schedules.run`",
            "400 an invalid action; 403 no permission; 404 the run is not a Test Run of the caller; "
            "409 `run_not_waiting`, `run_has_chat` or `credential_missing`; 500 `run_start_failed`; "
            "503 `test_run_unavailable`"),
        "parameters": [*PROJECT_PARAMS, {"name": "run_id", "in": "path", "required": True,
                                         "schema": {"type": "integer", "minimum": 1, "maximum": MAX_DB_ID},
                                         "description": "Id of the Test Run"}],
        "request_body": ScheduleRunDecision,
        "responses": _responses(200, "The decision was written", {"run_id": 77, "status": "running"}, {
            400: None, 403: None, 404: "The run is not a Test Run of the caller",
            409: "The run is not waiting, has a chat, or a credential is still missing",
            500: "The run could not start", 503: TEST_RUN_UNAVAILABLE_TEXT}),
    },
    ("get", f"{ITEM}/runs"): {
        "name": "List the runs of a schedule",
        "summary": "List the runs of a schedule",
        "description": _text(
            "Answer the run records of one schedule, newest first, with the total before paging. "
            "Each row has `version_label`, `duration_ms`, `tokens` and `cost_usd`; they are null when unknown.",
            OWNER_OR_ADMIN.format(permission="schedules.details"),
            "400 an invalid query option (an unknown `status` or `trigger`, or a `version_id` that is not an id); "
            "403 no permission; 404 not found"),
        "parameters": ITEM_PARAMS + RUNS_QUERY_PARAMS,
        "responses": _responses(200, "`total` and one page of `rows`", RUNS_EXAMPLE, {400: None, 403: None, 404: None}),
    },
    ("post", f"{RUN}/decision"): {
        "name": "Decide a waiting run",
        "summary": "Decide a waiting run",
        "description": _text(
            "Answer a run that waits for a person to add credentials. `approve` starts the run again and checks the "
            "credentials once more, as the user the run acts as; `reject` ends it as failed. A run with a chat is "
            "decided in that chat. The owner of the schedule at the start of the run decides, also when an admin "
            "started the run with Run now, and also after a Change owner. An admin who is not that owner cannot "
            "decide.",
            "the owner of the schedule at the start of the run, with `schedules.run`",
            "400 an invalid action; 403 no permission, or not the owner of the run; 404 not found, or a schedule outside the caller's scope; "
            "409 the run is not waiting, or has a chat; 500 the run could not start"),
        "parameters": RUN_PARAMS,
        "request_body": ScheduleRunDecision,
        "responses": _responses(200, "The decision was written", {"run_id": 77, "status": "running"}, {
            400: None, 403: "No permission, or not the owner of the run", 404: None,
            409: "The run is not waiting, or has a chat", 500: "The run could not start"}),
    },
    ("get", RUN): {
        "name": "Read a run of a schedule",
        "summary": "Read a run with its event log",
        "description": _text(
            "Answer one run for the Test schedule panel: the run fields, the version and its name, the account "
            "(`principal_label`), the risk check outcome (`risk_outcome`: ok, blocked, needs_approval, unknown or "
            "needs_signin, the last when a toolkit has no saved login and its owner must sign in), a `summary` "
            "(duration, tokens, cost) and `events`. "
            "Each event has `at`, `kind`, `text` and `level`; the kinds are started, account, risk_check, "
            "agent_started, tool_call, paused, decision and finished. A `paused` event names every tool of the pause in "
            "`tools` (`toolkit`, `tool`). A `decision` event of an approve for the rest of the run has `approve_all` "
            "true. `can_approve_all` is true when the run waits and the caller may choose \"approve all\" now: the run "
            "acts as the caller (`run_actor_id`: who pressed Run now, else the owner), it is not a run of a webhook, and the project allows \"Run without asking\"; the UI "
            "shows the choice only then. "
            "Tool calls come from the run conversation; "
            "the list holds at most 200 events. A tool call has `summary`, the full tool result as the tool "
            "returned it (raw output, so it can hold sensitive data; cut at 20 000 characters with \" (truncated)\"). "
            "A manual or test run started by another user shows only toolkit, tool and duration. "
            "`decider_id` is the user who approves, rejects or signs in for a waiting run: the owner of the "
            "schedule at the start of the run (for a Test Run of an unsaved form, its starter). "
            "Tokens and cost are null while the usage store has no row for the conversation. Poll every 2 s "
            "while the status is `running` or `waiting_for_approval`.",
            OWNER_OR_ADMIN.format(permission="schedules.details"),
            "403 no permission; 404 the schedule or the run is not found, or another owner's schedule"),
        "parameters": RUN_PARAMS,
        "responses": _responses(200, "The run with `summary` and `events`", RUN_DETAIL_EXAMPLE, {
            403: None, 404: ("The schedule or the run is not found", RUN_NOT_FOUND[0])}),
    },
    ("post", f"{ITEM}/owner"): {
        "name": "Change the owner",
        "summary": "Change the owner of a schedule",
        "description": _text(
            "Give the schedule to another project member. The old and the new owner get a notice.",
            "a schedules admin (`schedules.admin`) only",
            "400 `owner_id` is missing or the user cannot own the schedule; 403 no permission; 404 not found; "
            "503 the access check is unavailable"),
        "parameters": ITEM_PARAMS,
        "request_body": OWNER_BODY,
        "responses": _responses(200, "The schedule details with the new owner", {
            **DETAILS_EXAMPLE, "created_by": 21, "owner": {"id": 21, "name": "Bob Lee"}}, {
            400: None, 403: None, 404: None, 503: "The access check is unavailable"}),
    },
    ("post", f"{ITEM}/secret"): {
        "name": "Rotate or regenerate a webhook secret",
        "summary": "Rotate or regenerate the secret of a webhook",
        "description": _text(
            "`rotate` writes a new secret and keeps the old one valid for 24 hours; `regenerate` replaces it at "
            "once, for a leak. The new secret is in `secret` of this answer only; no read returns it. A GitLab "
            "signing-token webhook takes the new token GitLab issued in `signing_secret_value` and answers no "
            "`secret`. A change by an admin is audited and the owner gets a notice.",
            OWNER_OR_ADMIN.format(permission="schedules.update"),
            "400 not a webhook or an invalid signing token; 403 no permission; 404 not found; "
            "409 `rotation_in_progress`: a rotate while the previous secret still works; "
            "503 the secret store is unavailable"),
        "parameters": ITEM_PARAMS,
        "request_body": WebhookSecretAction,
        "responses": _responses(200, "The webhook details with the new `secret`", {
            **DETAILS_EXAMPLE, "trigger_kind": "webhook", "secret": "<shown once>"}, {
            400: None, 403: None, 404: None, 409: "A previous secret still works; use regenerate",
            503: "The secret store is unavailable"}),
    },
    ("get", "export"): {
        "name": "Export schedules",
        "summary": "Export schedules to YAML",
        "description": _text(
            "Download the schedules of the project as one YAML file, or only the schedules in `ids`.",
            "a schedules admin (`schedules.export`) only",
            "400 invalid or unknown ids; 403 no permission"),
        "parameters": PROJECT_PARAMS + EXPORT_QUERY_PARAMS,
        "responses": _responses(200, "The YAML file (application/x-yaml)", None, {
            400: "Invalid or unknown ids", 403: None}),
    },
    ("post", "import"): {
        "name": "Import schedules",
        "summary": "Import schedules from YAML",
        "description": _text(
            "Read a schedule YAML file (multipart `file`). An item that matches a schedule by key, else by "
            "name, updates it. Every other item creates a paused schedule owned by the caller. An import never "
            "confirms risks: an item with a blocking finding fails with the reason, and \"Run without asking\" "
            "with sensitive tools is saved as \"Pause and ask me\" with a `note`.",
            "a schedules admin (`schedules.import`) only",
            "400 no file, a file over 1 MB, or not a schedule file; 403 no permission"),
        "parameters": PROJECT_PARAMS,
        "request_body": IMPORT_BODY,
        "responses": _responses(200, "The `created`, `updated`, `skipped` and `failed` items", IMPORT_EXAMPLE, {
            400: "No file, or the file is not a schedule file", 403: None}),
    },
    ("post", "draft"): {
        "name": "Draft a schedule with AI",
        "summary": "Draft a schedule with AI",
        "description": _text(
            "Draft the fields of a schedule form from a plain-text description and the current form values. "
            "Uses the project's default LLM. The server checks the draft and adds a warning for each field "
            "it could not use. A draft never confirms risks: \"Run without asking\" with sensitive tools becomes "
            "\"Pause and ask me\" with a warning. Nothing is saved.",
            "a project member with `schedules.create`",
            "400 an invalid body or no default LLM; 403 no permission; 500 the service prompt is not "
            "configured; 502 the model failed; 503 busy, retry after `retry_after` seconds"),
        "parameters": PROJECT_PARAMS,
        "request_body": GenerateScheduleDraftRequest,
        "responses": _responses(200, "The checked `draft` and its `warnings`", DRAFT_EXAMPLE, {
            400: "An invalid body, or no default LLM in the project", 403: None,
            500: "The service prompt is not configured", 502: None,
            503: ("Busy; retry after `retry_after` seconds", {
                "error": "temporarily_unavailable", "retry_after": 5,
                "message": "The service is busy. Please try again in a few seconds."})}),
    },
    ("get", "preferences"): {
        "name": "Read my notice setting",
        "summary": "Read my run notice setting",
        "description": _text(
            "Answer whether the caller gets a notice when a schedule run succeeds. True when never saved.",
            "a project member with `schedules.list`; each caller reads only their own value",
            "403 no permission"),
        "parameters": PROJECT_PARAMS,
        "responses": _responses(200, "The caller's value", {"get_notified": True}, {403: None}),
    },
    ("put", "preferences"): {
        "name": "Save my notice setting",
        "summary": "Save my run notice setting",
        "description": _text(
            "Save the caller's own value. The user id is never taken from the request.",
            "a project member with `schedules.list`",
            "400 `get_notified` is not true or false; 403 no permission"),
        "parameters": PROJECT_PARAMS,
        "request_body": SchedulePreferenceUpdate,
        "responses": _responses(200, "The saved value", {"get_notified": False}, {
            400: ("`get_notified` is not true or false", {"error": "get_notified must be true or false"}),
            403: None}),
    },
    ("get", "settings"): {
        "name": "Read the project schedule settings",
        "summary": "Read the project schedule settings",
        "description": _text(
            "Answer whether the project allows the \"Run without asking\" approval rule. False when never "
            "saved, and false when the setting cannot be read.",
            "a project member with `schedules.list`",
            "403 no permission"),
        "parameters": PROJECT_PARAMS,
        "responses": _responses(200, "The project's value", {"allow_run_without_asking": False}, {403: None}),
    },
    ("put", "settings"): {
        "name": "Save the project schedule settings",
        "summary": "Save the project schedule settings",
        "description": _text(
            "Allow or forbid the \"Run without asking\" approval rule in the project. Saved schedules keep "
            "their rule; while it is off, their runs pause and ask, and a save or an import with that rule "
            "is refused or changed to \"Pause and ask me\".",
            "a schedules admin (`schedules.admin`) only",
            "400 an unknown key or a value that is not true or false (`field` names it); 403 no permission; "
            "503 the settings store is unavailable"),
        "parameters": PROJECT_PARAMS,
        "request_body": ScheduleProjectSettings,
        "responses": _responses(200, "The saved value", {"allow_run_without_asking": True}, {
            400: ("An unknown key, or a value that is not true or false", {
                "error": "enabled is not a schedule setting", "field": "enabled"}),
            403: None, 503: "The settings store is unavailable"}),
    },
}
OPENAPI_ENDPOINTS = [
    {"method": method, "path": f"{BASE_URL}/{tail}".rstrip("/"), **operation}
    for (method, tail), operation in OPERATIONS.items()
]
