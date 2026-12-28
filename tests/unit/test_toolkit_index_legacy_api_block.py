"""The old index schedule routes for one more release: PATCH writes the schedule row, DELETE removes the old settings key."""
import sys
import types
from unittest.mock import MagicMock

import pytest
import sqlalchemy as sa
from fixtures import schedule_sqlite as sqlite_db
from fixtures.helpers import load_module_with_stubs
from sqlalchemy.dialects.postgresql import JSONB
from unit import test_toolkit_index_schedule_service as service_env

PACKAGE, PLUGIN_ROOT, env = service_env.PACKAGE, service_env.PLUGIN_ROOT, service_env.env

DAILY = "0 9 * * *"
DEPRECATED = {"Deprecation": "true"}


class EmbeddingBase(sa.orm.DeclarativeBase):
    pass


class EmbeddingStore(EmbeddingBase):
    """The columns of the pgvector table that the picker query reads; only built into queries, never executed."""
    __tablename__ = "langchain_pg_embedding"
    id = sa.Column(sa.String, primary_key=True)
    cmetadata = sa.Column(JSONB)


def passthrough(*args, **kwargs):
    return lambda func: func


@pytest.fixture
def api(env):
    loaded = load_api(env)
    rights = loaded.access.SCHEDULE_PERMISSIONS
    loaded.permissions = {service_env.INDEX_EDIT, rights["create"], rights["update"]}
    return loaded


def load_api(env):
    """`api/v2/index_schedule.py`, `api/v2/index_meta.py` and the compat helper loaded over the SQLite env; `env.request` holds the query."""
    tools = sys.modules["tools"]
    tools.api_tools = types.SimpleNamespace(
        APIModeHandler=object, APIBase=object, endpoint_metrics=lambda func: func, with_modes=lambda urls: urls)
    tools.auth = types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=passthrough),
                                       current_user=lambda: {"id": 42})
    tools.config.PROMPT_LIB_MODE = "prompt_lib"
    tools.register_openapi = passthrough
    tools.serialize = lambda value: value
    tools.VaultClient = MagicMock()
    env.request = types.SimpleNamespace(args={}, environ={}, json=None, get_json=lambda silent=False: env.request.json)
    flask = types.ModuleType("flask")
    flask.request = env.request
    sys.modules["flask"] = flask
    all_models = sys.modules[f"{PACKAGE}.models.all"]
    sys.modules[f"{PACKAGE}.models.elitea_tools"] = all_models
    indexer = types.ModuleType(f"{PACKAGE}.models.indexer")
    indexer.EmbeddingStore, indexer.IndexRun = EmbeddingStore, MagicMock()
    sys.modules[indexer.__name__] = indexer
    application_tools = sqlite_db.LenientModule(f"{PACKAGE}.utils.application_tools")
    sys.modules[application_tools.__name__] = application_tools
    for name in ("utils.predict_utils", "utils.constants"):
        sys.modules[f"{PACKAGE}.{name}"] = sqlite_db.LenientModule(f"{PACKAGE}.{name}")
    sys.modules[f"{PACKAGE}.utils.constants"].PROMPT_LIB_MODE = "prompt_lib"
    sys.modules[f"{PACKAGE}.utils.constants"].DEPRECATION_HEADERS = DEPRECATED
    folder_access = sys.modules[f"{PACKAGE}.utils.folder_access"]
    folder_access.require_folder_access = passthrough
    for name in ("api", "api.v2"):
        sqlite_db.package(f"{PACKAGE}.{name}")
    env.application_tools = application_tools
    env.compat = load_module_with_stubs(PLUGIN_ROOT / "utils" / "index_schedule_compat.py", f"{PACKAGE}.utils.index_schedule_compat")
    load_module_with_stubs(PLUGIN_ROOT / "utils" / "mcp_versioning.py", f"{PACKAGE}.utils.mcp_versioning")
    for name in ("index_schedule", "index_meta"):
        setattr(env, name, load_module_with_stubs(PLUGIN_ROOT / "api" / "v2" / f"{name}.py", f"{PACKAGE}.api.v2.{name}"))
    return env


def patch(api, payload, toolkit_id=3, index_name="docs"):
    api.request.json = payload
    return api.index_meta.PromptLibAPI().patch(7, toolkit_id, index_name)


def schedule_rows(api):
    with api.session_factory() as session:
        return session.query(api.EntitySchedule).all()


def set_legacy_schedules(api, schedules):
    with api.session_factory() as session:
        toolkit = session.get(sys.modules[f"{PACKAGE}.models.all"].EliteATool, 3)
        toolkit.meta = {"indexes_meta": {"docs": {"schedules": schedules}}}
        session.commit()


def legacy_schedules(api):
    with api.session_factory() as session:
        toolkit = session.get(sys.modules[f"{PACKAGE}.models.all"].EliteATool, 3)
        return toolkit.meta["indexes_meta"]["docs"]["schedules"]


BODY = {"cron": DAILY, "timezone": "Etc/UTC", "enabled": True}
NOT_FOUND = {"ok": False, "code": "not_found", "error": "The requested item could not be found"}, 404


def test_patching_an_unscheduled_index_creates_its_schedule_row(api):
    body, status, headers = patch(api, BODY)
    assert (status, body["ok"], headers) == (200, True, DEPRECATED)
    [row] = schedule_rows(api)
    assert (row.entity_type, row.toolkit_id, row.index_name, row.cron, row.enabled, row.created_by) == (
        "toolkit_index", 3, "docs", DAILY, True, 42)
    assert body["schedule_id"] == row.id and body["next_run"]


def test_patching_a_scheduled_index_changes_its_row_and_pauses_it(api):
    row_id = api.seed_index("docs")
    body, status, headers = patch(api, {**BODY, "cron": "0 4 * * *", "enabled": False})
    assert (status, headers) == (200, DEPRECATED)
    [row] = schedule_rows(api)
    assert (row.id, row.cron, row.enabled, row.next_run) == (row_id, "0 4 * * *", False, None)
    assert body["schedule_id"] == row_id


def test_patching_another_users_schedule_answers_not_found(api):
    sqlite_db.seed_schedule(
        api.session_factory, api.EntitySchedule, service_env.OTHER_ID, entity_type="toolkit_index", application_id=None,
        version_id=None, prompt=None, toolkit_id=3, index_name="docs")
    body, status, _ = patch(api, BODY)
    assert (status, body["code"]) == (404, "not_found")
    assert [row.cron for row in schedule_rows(api)] == [DAILY]


def test_patching_an_index_that_the_settings_still_schedule_answers_409(api):
    set_legacy_schedules(api, {"7": {"cron": DAILY, "enabled": True}})
    body, status, _ = patch(api, BODY)
    assert (status, body["code"]) == (409, "index_scheduled")
    assert schedule_rows(api) == []


def test_patching_without_the_index_edit_permission_changes_nothing(api):
    api.permissions = set()
    body, status, _ = patch(api, BODY)
    assert (status, body["code"]) == (403, "read_only")
    assert schedule_rows(api) == []


@pytest.mark.parametrize("payload, field", [({**BODY, "cron": "* * * * *"}, "cron"), ({**BODY, "timezone": "Mars/Base"}, "timezone"),
                                            ({"cron": DAILY}, "timezone")])
def test_patching_with_a_bad_body_answers_400_with_the_field(api, payload, field):
    body, status, _ = patch(api, payload)
    assert (status, body["code"], body["field"]) == (400, "invalid_input", field)
    assert schedule_rows(api) == []


def test_patching_an_unknown_toolkit_answers_404(api):
    body, status, _ = patch(api, BODY, toolkit_id=99)
    assert (status, body) == (404, {"code": "not_found", "error": "The requested item could not be found"})


def test_el7607_deleting_on_an_unknown_toolkit_answers_the_generic_404(api):
    assert api.index_schedule.PromptLibAPI().delete(7, 99, "docs") == NOT_FOUND


def test_el7607_deleting_an_index_the_settings_do_not_hold_answers_the_generic_404(api):
    assert api.index_schedule.PromptLibAPI().delete(7, 3, "docs") == NOT_FOUND


def test_el7607_a_hidden_toolkit_answers_like_a_missing_one(api):
    missing_delete = api.index_schedule.PromptLibAPI().delete(7, 99, "docs")
    missing_patch = patch(api, BODY, toolkit_id=99)
    api.folder_refusal = ({"ok": False, "error": "Not found"}, 404)
    assert api.index_schedule.PromptLibAPI().delete(7, 3, "docs") == missing_delete
    assert patch(api, BODY) == missing_patch
    assert api.folder_calls[-2:] == [(["toolkit", "mcp"], 3, True)] * 2
    assert schedule_rows(api) == []


@pytest.mark.parametrize("payload", [{"cron": "bad"}, {}])
def test_el7607_a_hidden_toolkit_answers_like_a_missing_one_whatever_the_body(api, payload):
    missing = patch(api, payload, toolkit_id=99)
    api.folder_refusal = ({"ok": False, "error": "Not found"}, 404)
    assert patch(api, payload) == missing
    assert missing[1] == 404


@pytest.mark.parametrize("verb, args, write", [("get", (), False), ("delete", ("meta-1",), True)])
def test_el7607_index_meta_answers_a_hidden_toolkit_like_a_missing_one(api, verb, args, write):
    route = getattr(api.index_meta.PromptLibAPI(), verb)
    missing = route(7, 99, *args)
    api.folder_refusal = ({"ok": False, "error": "Not found"}, 404)
    assert route(7, 3, *args) == missing == NOT_FOUND
    assert api.folder_calls[-1] == (["toolkit", "mcp"], 3, write)


def test_el7607_index_meta_delete_that_removed_the_index_succeeds_when_the_toolkit_goes_during_the_cleanup(api, monkeypatch):
    gone = {"ok": False, "error": "Toolkit 3 not found (project_id=7, index_name='docs')"}, 404
    monkeypatch.setattr(api.index_meta, "load_toolkit_for_index", lambda *args: ("3", "conn", None))
    monkeypatch.setattr(api.index_meta, "get_session_for_schema", MagicMock())
    monkeypatch.setattr(api.index_meta, "clean_up_schedule_in_toolkit", lambda *args: gone)
    assert api.index_meta.PromptLibAPI().delete(7, 3, "meta-1") == ({"ok": True}, 200)


def test_el7607_a_read_only_folder_keeps_its_403_on_both_routes(api):
    api.folder_refusal = ({"ok": False, "error": "You have read-only access to this folder"}, 403)
    assert api.index_schedule.PromptLibAPI().delete(7, 3, "docs") == api.folder_refusal
    assert patch(api, BODY) == (*api.folder_refusal, DEPRECATED)


def test_deleting_a_settings_schedule_removes_the_key_of_the_caller(api):
    set_legacy_schedules(api, {"42": {"cron": DAILY}, "-1": {"cron": DAILY}})
    body, status, headers = api.index_schedule.PromptLibAPI().delete(7, 3, "docs")
    assert (status, headers) == (200, DEPRECATED)
    assert set(legacy_schedules(api)) == {"-1"}
    assert body == {"ok": True}


def test_deleting_the_team_key_needs_the_user_id_argument(api):
    set_legacy_schedules(api, {"42": {"cron": DAILY}, "-1": {"cron": DAILY}})
    api.permissions = {service_env.INDEX_EDIT, api.access.SCHEDULE_PERMISSIONS["admin"]}
    api.request.args = {"user_id": "-1"}
    assert api.index_schedule.PromptLibAPI().delete(7, 3, "docs")[1] == 200
    assert set(legacy_schedules(api)) == {"42"}


def test_deleting_an_index_without_a_settings_schedule_answers_404(api):
    set_legacy_schedules(api, {"-1": {"cron": DAILY}})
    assert api.index_schedule.PromptLibAPI().delete(7, 3, "docs") == NOT_FOUND


def test_deleting_leaves_the_schedule_rows_alone(api):
    api.seed_index("docs")
    set_legacy_schedules(api, {"42": {"cron": DAILY}})
    api.index_schedule.PromptLibAPI().delete(7, 3, "docs")
    assert [row.index_name for row in schedule_rows(api)] == ["docs"]


@pytest.mark.parametrize("target", ["43", "-1"])
def test_deleting_another_users_key_without_the_schedule_admin_right_changes_nothing(api, target):
    set_legacy_schedules(api, {"42": {"cron": DAILY}, target: {"cron": DAILY}})
    api.request.args = {"user_id": target}
    assert api.index_schedule.PromptLibAPI().delete(7, 3, "docs") == NOT_FOUND
    assert set(legacy_schedules(api)) == {"42", target}


def test_deleting_a_missing_key_answers_like_a_key_of_another_user(api):
    set_legacy_schedules(api, {"42": {"cron": DAILY}})
    api.request.args = {"user_id": "43"}
    assert api.index_schedule.PromptLibAPI().delete(7, 3, "docs") == NOT_FOUND


def test_the_schedule_admin_deletes_the_key_of_another_user(api):
    set_legacy_schedules(api, {"42": {"cron": DAILY}, "43": {"cron": DAILY}})
    api.permissions = {service_env.INDEX_EDIT, api.access.SCHEDULE_PERMISSIONS["admin"]}
    api.request.args = {"user_id": "43"}
    body, status, _ = api.index_schedule.PromptLibAPI().delete(7, 3, "docs")
    assert (status, body) == (200, {"ok": True})
    assert set(legacy_schedules(api)) == {"42"}


def test_patching_to_create_a_row_needs_the_schedule_create_right(api):
    api.permissions = {service_env.INDEX_EDIT}
    body, status, _ = patch(api, BODY)
    assert (status, body["code"]) == (403, "read_only")
    assert schedule_rows(api) == []


def test_patching_to_change_a_row_needs_the_schedule_update_right(api):
    row_id = api.seed_index("docs")
    api.permissions = {service_env.INDEX_EDIT, api.access.SCHEDULE_PERMISSIONS["create"]}
    body, status, _ = patch(api, {**BODY, "cron": "0 4 * * *"})
    assert (status, body["code"]) == (403, "read_only")
    [row] = schedule_rows(api)
    assert (row.id, row.cron) == (row_id, DAILY)


def test_patching_with_the_create_right_creates_the_row(api):
    api.permissions = {service_env.INDEX_EDIT, api.access.SCHEDULE_PERMISSIONS["create"]}
    assert patch(api, BODY)[1] == 200
    assert len(schedule_rows(api)) == 1


def test_a_model_reads_an_index_without_its_history_and_with_the_hash_a_save_needs(api):
    api.index_meta.index_configuration_sha256 = lambda configuration: f"hash of {configuration}"
    entry = {"id": "1", "stale": False, "metadata": {
        "collection": "docs", "index_configuration": {"a": 1}, "history": [1] * 365, "report": {"big": True}}}

    assert api.index_meta._for_model(entry) == {
        "id": "1", "stale": False, "metadata": {"collection": "docs", "index_configuration": {"a": 1}},
        "index_configuration_sha256": "hash of {'a': 1}"}
    assert "history" in entry["metadata"]
