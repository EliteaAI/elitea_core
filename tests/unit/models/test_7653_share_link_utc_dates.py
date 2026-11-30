"""Issue #7653 — share link dates are sent as UTC, with the zone.

The share token table stores naive UTC datetimes. Sent without a zone, a browser reads them as local
time, so in UTC+3 a 1 hour link already looks expired when it is created. The share link response and
the public shared view now mark these dates as UTC, so their JSON form ends with `Z`.

Run via:
    python tests/run_tests.py unit/models/test_7653_share_link_utc_dates.py -v
"""
from datetime import datetime, timedelta, timezone

import pytest

from fixtures.helpers import load_module_with_stubs


CREATED = datetime(2026, 11, 23, 5, 51, 1, 87235)
EXPIRES = CREATED + timedelta(hours=1)


@pytest.fixture(scope='module')
def share_models(models_path):
    return load_module_with_stubs(models_path / 'pd' / 'shared_chat_link.py', 'test_share_link_utc_dates_7653')


def _link(share_models, **overrides):
    fields = dict(
        id=41, token='t', conversation_id=17870, conversation_name='Share Test',
        created_at=CREATED, expires_at=EXPIRES, has_password=False, is_revoked=False,
        access_count=0, scope='messages',
    )
    fields.update(overrides)
    return share_models.SharedLinkResponse(**fields).model_dump(mode='json')


class TestSharedLinkResponse:
    def test_naive_dates_are_sent_as_utc(self, share_models):
        dumped = _link(share_models)
        assert dumped['created_at'] == '2026-11-23T05:51:01.087235Z'
        assert dumped['expires_at'] == '2026-11-23T06:51:01.087235Z'

    def test_never_expiring_link_keeps_null_expiry(self, share_models):
        assert _link(share_models, expires_at=None)['expires_at'] is None

    def test_aware_dates_keep_their_zone(self, share_models):
        kyiv = timezone(timedelta(hours=2))
        dumped = _link(share_models, created_at=CREATED.replace(tzinfo=kyiv))
        assert dumped['created_at'] == '2026-11-23T05:51:01.087235+02:00'

    def test_expiry_is_the_same_instant_as_stored(self, share_models):
        dumped = _link(share_models)
        sent = datetime.fromisoformat(dumped['expires_at'].replace('Z', '+00:00'))
        assert sent == EXPIRES.replace(tzinfo=timezone.utc)


class TestSharedConversationView:
    def test_view_and_message_dates_are_sent_as_utc(self, share_models):
        group = share_models.SharedMessageGroup(id=1, author_type='user', created_at=CREATED, items=[])
        view = share_models.SharedConversationView(
            conversation_id=17870, conversation_name='Share Test', created_at=CREATED,
            expires_at=EXPIRES, scope='messages', messages=[group],
        ).model_dump(mode='json')
        assert view['created_at'].endswith('Z')
        assert view['expires_at'].endswith('Z')
        assert view['messages'][0]['created_at'] == '2026-11-23T05:51:01.087235Z'


def test_as_utc_leaves_none_alone(share_models):
    assert share_models.as_utc(None) is None
