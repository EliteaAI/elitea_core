"""#7893: deleting a whole skill must not change a published or embedded agent version.

Runs the real ``utils/skill_utils.py`` over the in-memory session of ``fixtures/skill_file_env.py``: a skill that a
published or embedded agent version uses is refused with a 409 and every row stays; a skill used only by draft agent
versions is deleted and detached from them, as before.
"""
import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from fixtures.skill_file_env import (  # noqa: E402  pylint: disable=C0413
    FakeApplication, FakeApplicationVersion, FakeEntitySkillMapping, FakeSkill, FakeSkillVersion, install,
)

PROJECT = 7
SKILL = 3
OTHER_SKILL = 4


@pytest.fixture
def env(monkeypatch, isolated_sys_modules):
    return install(monkeypatch, {})


@pytest.fixture
def session(env):
    s = env.session_of(PROJECT)
    s.add(FakeSkill(id=SKILL))
    s.add(FakeSkillVersion(id=10, skill_id=SKILL))
    s.add(FakeSkill(id=OTHER_SKILL, name='other'))
    s.add(FakeSkillVersion(id=20, skill_id=OTHER_SKILL))
    return s


def _agent_version(session, version_id, status, agent_name='helper', version_name='base', skill_id=SKILL):
    application_id = version_id * 10
    session.add(FakeApplication(id=application_id, name=agent_name))
    session.add(FakeApplicationVersion(id=version_id, application_id=application_id, name=version_name, status=status))
    skill_version_id = 10 if skill_id == SKILL else 20
    session.add(FakeEntitySkillMapping(skill_version_id, skill_id=skill_id, entity_version_id=version_id))


def _mapped_agent_versions(session, skill_id=SKILL):
    return sorted(m.entity_version_id for m in session.rows[FakeEntitySkillMapping] if m.skill_id == skill_id)


def _skill_ids(session):
    return sorted(skill.id for skill in session.rows[FakeSkill])


@pytest.mark.parametrize('status', ['published', 'embedded'])
def test_a_skill_a_locked_agent_version_uses_is_refused_and_every_row_stays(env, session, status):
    _agent_version(session, 1, 'draft')
    _agent_version(session, 2, status, agent_name='helper', version_name='v1')

    with pytest.raises(env.utils.SkillUsedByPublishedAgentsError) as raised:
        env.utils.delete_skill(PROJECT, SKILL, session=session)

    assert raised.value.http_status == 409
    assert str(raised.value) == (
        'Cannot delete a skill used by published agent versions: helper (v1). Unpublish them first.'
    )
    assert _skill_ids(session) == [SKILL, OTHER_SKILL]
    assert [v.id for v in session.rows[FakeSkillVersion] if v.skill_id == SKILL] == [10]
    assert _mapped_agent_versions(session) == [1, 2]


def test_the_message_names_every_locked_agent_version_in_order_and_skips_drafts(env, session):
    _agent_version(session, 1, 'published', agent_name='zeta', version_name='v2')
    _agent_version(session, 2, 'draft', agent_name='draft-only')
    _agent_version(session, 3, 'embedded', agent_name='alpha', version_name='v1')

    with pytest.raises(env.utils.SkillUsedByPublishedAgentsError) as raised:
        env.utils.delete_skill(PROJECT, SKILL, session=session)

    assert raised.value.agent_versions == ['alpha (v1)', 'zeta (v2)']


def test_a_skill_only_draft_agent_versions_use_is_deleted_and_detached_from_them(env, session):
    _agent_version(session, 1, 'draft')
    _agent_version(session, 2, 'draft')

    env.utils.delete_skill(PROJECT, SKILL, session=session)

    assert _skill_ids(session) == [OTHER_SKILL]
    assert _mapped_agent_versions(session) == []


def test_another_skills_published_agent_version_does_not_block_the_delete(env, session):
    _agent_version(session, 1, 'draft')
    _agent_version(session, 2, 'published', skill_id=OTHER_SKILL)

    env.utils.delete_skill(PROJECT, SKILL, session=session)

    assert _skill_ids(session) == [OTHER_SKILL]
    assert _mapped_agent_versions(session, OTHER_SKILL) == [2]


def test_a_published_skill_keeps_its_own_error_first(env, session):
    session.rows[FakeSkillVersion][0].status = 'published'
    _agent_version(session, 1, 'published')

    with pytest.raises(env.utils.SkillPublishedError):
        env.utils.delete_skill(PROJECT, SKILL, session=session)


def test_the_published_agent_skill_ids_are_those_locked_agent_versions_use(env, session):
    _agent_version(session, 1, 'draft', skill_id=OTHER_SKILL)
    _agent_version(session, 2, 'published')
    _agent_version(session, 3, 'embedded')

    assert env.utils.published_agent_skill_ids(session) == {SKILL}
