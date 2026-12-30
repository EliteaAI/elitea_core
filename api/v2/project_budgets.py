from flask import request
from tools import api_tools, auth, config as c, register_openapi, rpc_tools

OPENAPI_TAG = "elitea_core/usage"


# Only real project columns can be ordered. Limit, spend and used are derived after the
# query — from stored budgets, config defaults and LiteLLM — so ordering by them would
# only ever sort the page that was already fetched. Ranking by cost is done in the export.
SORTABLE_FIELDS = ("name", "id")
DEFAULT_SORT_FIELD = "name"


def _safe_sort_field(sort_by):
    """Fall back to the default for anything not orderable in SQL.

    An unsupported field would otherwise reach the project listing's own silent default
    and appear to work while ordering by something else entirely.
    """
    return sort_by if sort_by in SORTABLE_FIELDS else DEFAULT_SORT_FIELD


def _owner_ids_for_search(rpc, search: str):
    """Ids of users whose name or email matches, so a search can find them by identity.

    A personal project is named project_user_N, which nobody searches for. The project
    query matches ids rather than joining users, so the caller resolves them first.
    """
    if not search:
        return None
    #
    try:
        matched = rpc.timeout(15).auth_search_users(search=search) or []
    except Exception:  # pylint: disable=W0703
        return None
    #
    return [user["id"] for user in matched] or None


def _limit_source(row: dict, effective, project_default=None):
    """Explain where the enforced limit came from, so an admin isn't surprised by it.

    project_default is the project's member default, passed only for member rows: it
    separates "capped by this project" from "capped platform-wide". A member marked exempt
    is still subject to it, so the label follows the resolved limit rather than the flag.
    """
    exempt = bool(row) and not row.get("enabled", True)
    #
    if row and not exempt and row.get("monthly_limit") is not None:
        return "explicit"
    #
    if effective is None:
        return "unlimited"
    #
    if project_default is not None and effective == project_default:
        return "project_default"
    #
    return "default"


def _project_identity(project, owner_map):
    """Who a row is about, shared by the current-month and past-month listings.

    A personal project is really that user's own budget, so it is labelled by the owner's
    identity rather than the opaque project_user_N name.
    """
    project_name = project.get("name") or ""
    is_personal = project_name.startswith("project_user_")
    owner = owner_map.get(project.get("owner_id")) or {}
    owner_label = owner.get("email") or owner.get("name")
    #
    return {
        "project_id": project["id"],
        "name": project_name,
        "display_name": owner_label if (is_personal and owner_label) else project_name,
        # Falls back to email so the owner column is never blank; the two differ
        # only where the identity provider supplies a real display name.
        "owner_name": owner.get("name") or owner.get("email"),
        "owner_email": owner.get("email"),
        "is_personal": is_personal,
    }


def _past_month_rows(rpc, projects, owner_map, period, spend_scope=None):
    """Rows of a finished month: spend only.

    Limits are not stored per month, and applying today's limit to old spend would be wrong,
    so a past row carries no limit, used or source. Spend that could not be read is None, not
    0.0, so a failed read never looks like a month in which nothing was spent.

    spend_scope narrows the spend to one counter, as for a Tool Spend feature (#7547); without
    it the rows carry the project's total spend.
    """
    project_ids = [project["id"] for project in projects]
    #
    try:
        answer = rpc.timeout(30).usage_get_projects_period_spend(
            project_ids=project_ids, period=period, **(spend_scope or {}),
        ) or {}
    except Exception:  # pylint: disable=W0703
        answer = {}
    #
    available = bool(answer.get("available"))
    spend_map = answer.get("spend") or {}
    rows = []
    #
    for project in projects:
        project_id = project["id"]
        #
        rows.append({
            **_project_identity(project, owner_map),
            # Spend is metered in USD (usage_counter holds cost_nano_usd), and no budget row is
            # read for a finished month, so there is no other currency to report
            "currency": "USD",
            "spend": (
                float(spend_map.get(project_id, spend_map.get(str(project_id), 0)) or 0)
                if available else None
            ),
            "spend_available": available,
        })
    #
    return rows


class AdminAPI(api_tools.APIModeHandler):
    """Platform-admin listing of every project's budget and current-month spend."""

    @register_openapi(
        name="List Project Budgets (Admin)",
        description=(
            "Paginated list of projects with their effective budget and spend for a month "
            "(the current one by default). Backs Admin -> Budgets.\n\n"
            "A past month returns spend only: limits are not kept per month, so the limit, "
            "used and source fields are not part of those rows.\n\n"
            "Only name and id can be ordered. Limit, spend and usage are derived after the "
            "query - from stored budgets, configured defaults and the LLM proxy - so "
            "ordering by them would sort only the returned page; an unsupported sort_by "
            "falls back to name. Export the data to rank projects by cost.\n\n"
            "Personal projects can additionally be matched by their owner's name or email."
        ),
        tags=[OPENAPI_TAG],
        parameters=[
            {
                "name": "limit",
                "in": "query",
                "required": False,
                "schema": {"type": "integer", "default": 20},
                "description": "Page size.",
                "example": 20,
            },
            {
                "name": "offset",
                "in": "query",
                "required": False,
                "schema": {"type": "integer", "default": 0},
                "description": "Rows to skip.",
                "example": 0,
            },
            {
                "name": "search",
                "in": "query",
                "required": False,
                "schema": {"type": "string"},
                "description": (
                    "Matches project name or id; for personal projects, also the owner's "
                    "name and email."
                ),
                "example": "analytics",
            },
            {
                "name": "period",
                "in": "query",
                "required": False,
                "schema": {"type": "string", "pattern": "^[0-9]{6}$"},
                "description": (
                    "Month to report, YYYYMM (UTC): the current month or one of the three "
                    "before it. Defaults to the current month. A past month returns spend only."
                ),
                "example": "202610",
            },
            {
                "name": "project_type",
                "in": "query",
                "required": False,
                "schema": {"type": "string", "enum": ["team", "personal"]},
                "description": "Restrict to shared team projects or to users' own projects.",
                "example": "team",
            },
            {
                "name": "sort_by",
                "in": "query",
                "required": False,
                "schema": {"type": "string", "enum": list(SORTABLE_FIELDS), "default": DEFAULT_SORT_FIELD},
                "description": "Anything else falls back to name.",
                "example": DEFAULT_SORT_FIELD,
            },
            {
                "name": "sort_order",
                "in": "query",
                "required": False,
                "schema": {"type": "string", "enum": ["asc", "desc"], "default": "asc"},
                "description": "Sort direction.",
                "example": "asc",
            },
        ],
        responses={
            "200": {
                "description": (
                    "Rows for the requested page, the filtered total, and unfiltered "
                    "per-type counts for tab labels."
                ),
            },
        },
    )
    @auth.decorators.check_api(
        {
            "permissions": ["models.admin.project_budgets.view"],
            "recommended_roles": {
                c.ADMINISTRATION_MODE: {"admin": True, "editor": False, "viewer": False},
            },
        }
    )
    @api_tools.endpoint_metrics
    def get(self, **kwargs):
        rpc = rpc_tools.RpcMixin().rpc
        #
        limit = int(request.args.get("limit", 20))
        offset = int(request.args.get("offset", 0))
        search = request.args.get("search") or None
        project_type = request.args.get("project_type") or None
        sort_order = request.args.get("sort_order", "asc")
        #
        from ...utils import budget_periods  # pylint: disable=C0415
        try:
            period = budget_periods.validate_period(request.args.get("period"))
        except ValueError as error:
            return {"error": str(error)}, 400
        is_current = period == budget_periods.current_period()
        period_start, period_end = budget_periods.period_range(period)
        #
        sort_by = _safe_sort_field(request.args.get("sort_by", DEFAULT_SORT_FIELD))
        # A Tool Spend feature reads its own tables and counters; without one this is the LLM listing
        feature = request.args.get("feature") or None
        if feature:
            from ...utils.tool_spend_features import validate_feature_period  # pylint: disable=C0415
            try:
                validate_feature_period(feature, "month")
            except ValueError as error:
                return {"error": str(error)}, 400
        spend_scope = {"model_name": feature} if feature else {}
        #
        # Owner ids are OR'd into the project search, so resolve them only for personal
        # projects. Doing it always would let a team project match on its owner's email.
        owner_ids = _owner_ids_for_search(rpc, search) if project_type == "personal" else None
        #
        listing = rpc.timeout(15).project_list_paginated(
            limit=limit,
            offset=offset,
            search=search,
            sort_by=sort_by,
            sort_order=sort_order,
            project_type=project_type,
            owner_ids=owner_ids,
        ) or {}
        #
        projects = listing.get("rows") or []
        project_ids = [p["id"] for p in projects]
        #
        budgets = {} if not is_current else (
            rpc.timeout(10).elitea_core_list_project_feature_budgets(feature=feature) if feature
            else rpc.timeout(10).elitea_core_list_project_budgets()
        ) or {}
        #
        # A personal project is really that user's own budget, so resolve the owner
        # to label it by identity rather than the opaque project_user_N name.
        owner_ids = [p["owner_id"] for p in projects if p.get("owner_id") is not None]
        #
        try:
            owners = rpc.timeout(15).auth_list_users(user_ids=owner_ids) if owner_ids else []
        except Exception:  # pylint: disable=W0703
            owners = []
        #
        owner_map = {int(user["id"]): user for user in owners or []}
        #
        if not is_current:
            return {
                "rows": _past_month_rows(rpc, projects, owner_map, period, spend_scope),
                "total": listing.get("total", len(projects)),
                "counts": listing.get("counts") or {},
                "period": period,
                "period_start": period_start,
                "period_end": period_end,
                "is_current": False,
            }, 200
        #
        # One spend call for the whole page rather than one per row
        try:
            spend_map = rpc.timeout(30).usage_get_projects_spend(
                project_ids=project_ids, **spend_scope,
            ) or {}
        except Exception:  # pylint: disable=W0703
            spend_map = {}
        #
        try:
            limit_map = (
                rpc.timeout(20).elitea_core_get_effective_feature_project_limits(
                    project_ids=project_ids, feature=feature,
                ) if feature else rpc.timeout(20).elitea_core_get_effective_project_limits(
                    project_ids=project_ids,
                )
            ) or {}
        except Exception:  # pylint: disable=W0703
            limit_map = {}
        #
        # Asked for only when a temporary budget is on the page; without one the two are the same
        normal_map = limit_map
        if not feature and any(
                (budgets.get(pid) or budgets.get(str(pid)) or {}).get("temporary_limit") is not None
                for pid in project_ids
        ):
            try:
                normal_map = rpc.timeout(20).elitea_core_get_effective_project_limits(
                    project_ids=project_ids, include_temporary=False,
                ) or {}
            except Exception:  # pylint: disable=W0703
                normal_map = limit_map
        #
        rows = []
        #
        for project in projects:
            project_id = project["id"]
            row = budgets.get(project_id) or budgets.get(str(project_id)) or {}
            #
            effective = limit_map.get(project_id, limit_map.get(str(project_id)))
            normal = normal_map.get(project_id, normal_map.get(str(project_id)))
            is_raised = effective is not None and normal is not None and effective > normal
            spend = float(spend_map.get(project_id, spend_map.get(str(project_id), 0)) or 0)
            #
            rows.append({
                **_project_identity(project, owner_map),
                "monthly_limit": row.get("monthly_limit"),
                # Carried so the edit dialog can prefill it without a second read
                "member_default_limit": row.get("member_default_limit"),
                "effective_limit": effective,
                "temporary_limit": row.get("temporary_limit"),
                "normal_limit": normal,
                "limit_source": "temporary" if is_raised else _limit_source(row, effective),
                "currency": row.get("currency", "USD"),
                "enabled": row.get("enabled", False),
                "spend": spend,
                "remaining": None if effective is None else max(0.0, effective - spend),
                "percent_used": None if not effective else round(spend / effective * 100, 2),
                **({"feature": feature, "feature_enabled": row.get("feature_enabled")} if feature else {}),
            })
        #
        return {
            "rows": rows,
            "total": listing.get("total", len(rows)),
            "counts": listing.get("counts") or {},
            "period": period,
            "period_start": period_start,
            "period_end": period_end,
            "is_current": True,
        }, 200


class API(api_tools.APIBase):
    url_params = [
        "<string:mode>",
    ]

    mode_handlers = {
        c.ADMINISTRATION_MODE: AdminAPI,
    }
