"""#7847: a Toolkit Index run checks the saved logins of its toolkit before the index task starts.

`run_prerun_check` and `check_index_logins` are real; the toolkit read, the login lookup, the run writers and the
notices are stand-ins that record what the check did.
"""
import pathlib
import sys
import types

import pytest
from fixtures.helpers import load_module_with_stubs

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = 'plugins.elitea_core'
PROJECT_ID, OWNER_ID, TOOLKIT_ID, SCHEDULE_ID, RUN_ID = 7, 11, 3, 12, 20
CREDENTIAL = {'configuration_uuid': 'cred-1', 'elitea_title': 'sharepoint_project', 'private': False,
              'oauth_discovery_endpoint': 'https://login.microsoftonline.com/t'}


def _package(name):
    module = sys.modules.get(name) or types.ModuleType(name)
    module.__path__ = []
    sys.modules[name] = module
    return module


class Recorder:
    def __init__(self):
        self.tool = {'type': 'sharepoint', 'name': 'Sharepoint',
                     'settings': {'sharepoint_configuration': dict(CREDENTIAL), 'site_url': 'https://x'}}
        self.login = 'ok'
        self.failed, self.parked, self.disabled_by_credential, self.notices = [], [], [], []


@pytest.fixture
def prerun(monkeypatch):
    rec = Recorder()
    for name in ('plugins', PACKAGE, f'{PACKAGE}.utils', f'{PACKAGE}.models', f'{PACKAGE}.models.enums'):
        _package(name)
    stubs = {
        'pylon.core.tools': types.SimpleNamespace(log=types.SimpleNamespace(
            exception=lambda *a, **k: None, warning=lambda *a, **k: None, info=lambda *a, **k: None,
            debug=lambda *a, **k: None)),
        'tools': types.SimpleNamespace(rpc_tools=types.SimpleNamespace(RpcMixin=None)),
        f'{PACKAGE}.utils.predict_utils': types.SimpleNamespace(
            get_toolkit_config=lambda project_id, user_id, toolkit_id: rec.tool,
            PredictPayloadError=type('PredictPayloadError', (Exception,), {}),
            get_predict_token_and_session=lambda *a, **k: ('t', None)),
        f'{PACKAGE}.utils.stored_oauth_tokens': types.SimpleNamespace(
            UNATTENDED_LOGIN_TYPES=frozenset({'sharepoint_configuration', 'dataverse_configuration',
                                              'mcp_login_configuration'}),
            STATIC_LOGIN_RESOLVERS=frozenset({'sharepoint_configuration', 'dataverse_configuration',
                                              'mcp_login_configuration'}),
            mcp_login_fits_tool=lambda tool, url: True, saved_login_supported=lambda tool: True),
        f'{PACKAGE}.utils.credential_decision': types.SimpleNamespace(DELEGATED_AUTH_MODE='entra_delegated'),
        f'{PACKAGE}.models.enums.all': types.SimpleNamespace(NotificationEventTypes=types.SimpleNamespace(
            schedule_run_failed='schedule_run_failed', schedule_disabled='schedule_disabled')),
        f'{PACKAGE}.utils.schedule_notifications': types.SimpleNamespace(
            notify_schedule_event=lambda project_id, owner_id, event, schedule, run=None, **k: rec.notices.append(
                (event, getattr(run, 'reason', None)))),
        f'{PACKAGE}.utils.schedule_runs': types.SimpleNamespace(
            disable_schedule=lambda *a, **k: None,
            fail_schedule_run=lambda project_id, run_id, reason: rec.failed.append(reason),
            park_for_credentials=lambda *a, **k: rec.parked.append(a) or True,
            disable_by_credential=lambda project_id, owner_id, uuid, reason, title, private, also_id:
                rec.disabled_by_credential.append((uuid, also_id))),
    }
    for name, stub in stubs.items():
        monkeypatch.setitem(sys.modules, name, stub)
    module = load_module_with_stubs(PLUGIN_ROOT / 'utils/schedule_prerun.py', f'{PACKAGE}.utils.schedule_prerun')
    module.check_principal = lambda schedule: None
    module.check_owner_access = lambda project_id, owner_id: None
    module.check_owner_rights = lambda *a, **k: None
    module.check_stored_login = lambda project_id, owner_id, key, uuid, refresh, fresh=False: rec.login
    module.check_owner_credentials = lambda *a: pytest.fail('an index run has no version to expand')
    rec.module = module
    return rec


def _index_schedule(schedule_id=SCHEDULE_ID):
    return types.SimpleNamespace(id=schedule_id, name='Shadu 2', entity_type='toolkit_index', toolkit_id=TOOLKIT_ID,
                                 index_name='new sharepoint', application_id=None, created_by=OWNER_ID,
                                 principal=None, trigger_kind='cron')


def test_a_saved_login_lets_the_index_run_start(prerun):
    result = prerun.module.run_prerun_check(PROJECT_ID, _index_schedule(), RUN_ID)
    assert result.ok and result.owner_id == OWNER_ID
    assert prerun.failed == [] and prerun.notices == []


def test_no_saved_login_fails_the_index_run_at_once_and_tells_the_owner(prerun):
    prerun.login = 'gone'
    result = prerun.module.run_prerun_check(PROJECT_ID, _index_schedule(), RUN_ID)
    assert not result.ok
    assert prerun.failed == [prerun.module.NO_SAVED_LOGIN]
    assert prerun.parked == []  # an index run has no approval to restart it, so it never waits
    assert prerun.notices == [('schedule_run_failed', prerun.module.NO_SAVED_LOGIN)]


def test_an_expired_login_switches_off_the_triggers_using_it(prerun):
    prerun.login = 'expired'
    result = prerun.module.run_prerun_check(PROJECT_ID, _index_schedule(), RUN_ID)
    assert not result.ok and isinstance(result.reason, prerun.module.LoginLost)
    assert prerun.disabled_by_credential == [('cred-1', SCHEDULE_ID)]
    assert prerun.failed == [result.reason]
    assert prerun.notices == []  # the switch-off already sent the one notice naming the credential


def test_a_test_run_with_an_expired_login_fails_without_switching_anything_off(prerun):
    prerun.login = 'expired'
    result = prerun.module.run_prerun_check(PROJECT_ID, _index_schedule(schedule_id=None), RUN_ID)
    assert not result.ok and result.reason == prerun.module.LOGIN_EXPIRED_TEXT
    assert prerun.disabled_by_credential == [] and prerun.notices == []


def test_a_lookup_outage_lets_the_run_go_on(prerun):
    prerun.login = 'transient'
    assert prerun.module.run_prerun_check(PROJECT_ID, _index_schedule(), RUN_ID).ok


def test_a_toolkit_without_a_saved_login_type_is_not_checked(prerun):
    prerun.tool = {'type': 'confluence', 'settings': {'confluence_configuration': {'configuration_uuid': 'c2'}}}
    prerun.login = 'gone'
    assert prerun.module.run_prerun_check(PROJECT_ID, _index_schedule(), RUN_ID).ok


def test_a_toolkit_that_cannot_be_read_leaves_the_failure_to_the_starter(prerun):
    prerun.tool = {'error': 'No such toolkit with id 3'}
    assert prerun.module.run_prerun_check(PROJECT_ID, _index_schedule(), RUN_ID).ok


def test_a_toolkit_read_that_raises_leaves_the_failure_to_the_starter(prerun):
    def boom(*args):
        raise ValueError('settings not expanded')
    sys.modules[f'{PACKAGE}.utils.predict_utils'].get_toolkit_config = boom
    assert prerun.module.run_prerun_check(PROJECT_ID, _index_schedule(), RUN_ID).ok
    assert prerun.failed == []
