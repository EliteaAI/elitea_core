"""#7760: the catalog reads the files of a published skill version only.

Runs the real ``utils/skill_files.py`` over the in-memory skill file environment of #7185, so the status filter is
checked against version rows, not a stub.
"""
import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from fixtures.skill_file_env import FakeSkill, FakeSkillVersion, install  # noqa: E402  pylint: disable=C0413

PUBLIC = 1
SKILL = 3


@pytest.fixture
def env(monkeypatch, isolated_sys_modules):
    return install(monkeypatch, {})


@pytest.fixture
def session(env):
    s = env.session_of(PUBLIC)
    s.add(FakeSkill())
    return s


def _version_with_file(env, session, version_id, status):
    session.add(FakeSkillVersion(id=version_id, status='draft'))
    env.files.write_version_file(PUBLIC, SKILL, version_id, 'FORMS.md', b'# Forms', session=session)
    version = next(row for row in session.rows[FakeSkillVersion] if row.id == version_id)
    version.status = status
    return version


class TestPublishedOnly:
    def test_lists_and_reads_the_files_of_a_published_version(self, env, session):
        _version_with_file(env, session, 10, 'published')

        manifest = env.files.list_version_files(PUBLIC, SKILL, 10, session=session, published_only=True)
        entry, content = env.files.read_version_file(
            PUBLIC, SKILL, 10, 'forms.md', session=session, published_only=True,
        )

        assert [f['path'] for f in manifest] == ['FORMS.md']
        assert (entry['path'], content) == ('FORMS.md', b'# Forms')

    @pytest.mark.parametrize('status', ['draft', 'embedded'])
    def test_a_version_that_is_not_published_is_not_found(self, env, session, status):
        _version_with_file(env, session, 11, status)

        with pytest.raises(env.utils.SkillVersionNotFoundError) as listed:
            env.files.list_version_files(PUBLIC, SKILL, 11, session=session, published_only=True)
        with pytest.raises(env.utils.SkillVersionNotFoundError) as read:
            env.files.read_version_file(PUBLIC, SKILL, 11, 'FORMS.md', session=session, published_only=True)

        assert listed.value.http_status == read.value.http_status == 404

    def test_without_the_flag_any_status_is_read_as_before(self, env, session):
        _version_with_file(env, session, 12, 'draft')

        assert [f['path'] for f in env.files.list_version_files(PUBLIC, SKILL, 12, session=session)] == ['FORMS.md']
