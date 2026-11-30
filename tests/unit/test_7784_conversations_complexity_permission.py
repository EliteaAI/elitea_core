"""EL-7784: the Run History complexity filter is complexity data, so the list endpoint denies it without the permission.

Reuses the API loader of the schedule-filter test: the endpoint runs from source with fake neighbours.
"""
import pytest

from unit.test_7011_conversation_schedule_filter import _get, api  # noqa: F401  (api is a pytest fixture)

COMPLEXITY_VIEW = 'models.monitoring.complexity.view'
ENTITY = {'entity_meta_id': '4', 'entity_meta_project_id': '3'}


def _caller(api, permissions):  # noqa: F811
    api.module.auth.resolve_permissions = lambda mode, project_id: list(permissions)


def test_a_caller_without_the_permission_is_denied_the_complexity_filter(api):  # noqa: F811
    _caller(api, ['models.chat.conversations.list', 'models.monitoring.tracing.view'])

    body, status = _get(api, complexity='H', **ENTITY)

    assert status == 403
    assert body == {'error': 'Permission denied.'}
    assert api.calls == []


def test_the_denial_comes_before_the_entity_check(api):  # noqa: F811
    # A viewer must not learn from the 400 which input the filter needs
    _caller(api, ['models.chat.conversations.list'])

    _, status = _get(api, complexity='H')

    assert status == 403


def test_a_caller_with_the_permission_gets_the_filtered_list(api):  # noqa: F811
    _caller(api, [COMPLEXITY_VIEW])

    _, status = _get(api, complexity='H,not_scored', **ENTITY)

    assert status == 200
    assert api.calls[0]['complexity'] == ['H', 'not_scored']


@pytest.mark.parametrize('permissions', [[], [COMPLEXITY_VIEW]])
def test_a_list_without_the_complexity_filter_needs_no_permission(api, permissions):  # noqa: F811
    _caller(api, permissions)

    _, status = _get(api, **ENTITY)

    assert status == 200
    assert api.calls[0]['complexity'] is None
