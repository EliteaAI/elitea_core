"""#7760: the catalog skill file endpoints - the catalog permission, the public project, published versions only.

Loads the real ``api/v2/public_skill_files.py`` and ``api/v2/public_skill_file.py`` over stubs that record the
storage calls, so the handlers and their decorators run for real.
"""
import functools
import importlib.util
import pathlib
import sys
import types

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = 'plugins.elitea_core'
CATALOG_READ = 'models.applications.public_application.details'
PROJECT_READ = 'models.applications.skills.details'
PUBLIC_PROJECT = 1
ENTRY = {'path': 'scripts/fill.py', 'size': 3, 'sha256': 'abc', 'content_type': 'text/x-python', 'is_text': True}


class SkillError(Exception):
    http_status = 400


class NotPublished(SkillError):
    http_status = 404


class SentFile:
    def __init__(self, stream, **kwargs):
        self.content = stream.read()
        self.kwargs = kwargs
        self.headers = {}


def _package(name):
    module = types.ModuleType(name)
    module.__path__ = []
    sys.modules[name] = module


def _load(relative_path, module_name):
    spec = importlib.util.spec_from_file_location(module_name, PLUGIN_ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


class Harness:
    def __init__(self):
        self.user_permissions = set()
        self.calls = []
        self.outcome = None
        self.raises = None

    def check_api(self, descriptor):
        required = set(descriptor['permissions'])

        def decorator(func):
            @functools.wraps(func)
            def wrapper(*args, **kwargs):
                if not required & self.user_permissions:
                    return {'error': 'access_denied'}, 403
                return func(*args, **kwargs)
            return wrapper
        return decorator

    @staticmethod
    def add_public_project_id(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            kwargs['project_id'] = PUBLIC_PROJECT
            return func(*args, **kwargs)
        return wrapper

    def storage(self, name):
        def call(**kwargs):
            self.calls.append((name, kwargs))
            if self.raises:
                raise self.raises
            return self.outcome
        return call


@pytest.fixture
def harness(isolated_sys_modules):
    harness = Harness()
    for name in ('plugins', PACKAGE, f'{PACKAGE}.api', f'{PACKAGE}.api.v2', f'{PACKAGE}.utils'):
        _package(name)

    flask = types.ModuleType('flask')
    flask.send_file = SentFile
    sys.modules['flask'] = flask

    tools = types.ModuleType('tools')
    tools.api_tools = types.SimpleNamespace(
        APIModeHandler=type('APIModeHandler', (), {}),
        APIBase=type('APIBase', (), {}),
        endpoint_metrics=lambda func: func,
        with_modes=lambda params: params,
    )
    tools.auth = types.SimpleNamespace(decorators=types.SimpleNamespace(check_api=harness.check_api))
    tools.config = types.SimpleNamespace(ADMINISTRATION_MODE='administration', DEFAULT_MODE='default')
    tools.register_openapi = lambda **meta: (lambda func: func)
    sys.modules['tools'] = tools

    stubs = {
        'utils.constants': {'PROMPT_LIB_MODE': 'prompt_lib'},
        'utils.utils': {'add_public_project_id': harness.add_public_project_id},
        'utils.skill_utils': {'SkillError': SkillError},
        'utils.skill_files': {name: harness.storage(name) for name in ('list_version_files', 'read_version_file')},
    }
    for name, attrs in stubs.items():
        module = types.ModuleType(f'{PACKAGE}.{name}')
        module.__dict__.update(attrs)
        sys.modules[module.__name__] = module

    harness.files_api = _load('api/v2/public_skill_files.py', f'{PACKAGE}.api.v2.public_skill_files')
    harness.file_api = _load('api/v2/public_skill_file.py', f'{PACKAGE}.api.v2.public_skill_file')
    return harness


def _list(harness, **kwargs):
    return harness.files_api.PromptLibAPI().get(skill_id=188, version_id=215, **kwargs)


def _read(harness, path='scripts/fill.py', **kwargs):
    return harness.file_api.PromptLibAPI().get(skill_id=188, version_id=215, path=path, **kwargs)


class TestCatalogPermission:
    def test_the_catalog_permission_opens_both_endpoints(self, harness):
        harness.user_permissions = {CATALOG_READ}
        harness.outcome = [ENTRY]
        assert _list(harness) == ({'files': [ENTRY]}, 200)
        harness.outcome = (ENTRY, b'x=1')
        assert _read(harness).content == b'x=1'

    def test_the_project_skill_permission_alone_does_not(self, harness):
        harness.user_permissions = {PROJECT_READ}
        assert _list(harness)[1] == 403
        assert _read(harness)[1] == 403
        assert harness.calls == []


class TestPublishedVersionOfThePublicProject:
    def test_lists_published_files_of_the_public_project_whatever_project_is_asked(self, harness):
        harness.user_permissions = {CATALOG_READ}
        harness.outcome = [ENTRY]

        _list(harness, project_id=2)

        assert harness.calls == [('list_version_files', {
            'project_id': PUBLIC_PROJECT, 'skill_id': 188, 'version_id': 215, 'published_only': True,
        })]

    def test_reads_a_published_file_of_the_public_project_sandboxed(self, harness):
        harness.user_permissions = {CATALOG_READ}
        harness.outcome = (ENTRY, b'x=1')

        sent = _read(harness, project_id=2)

        assert harness.calls == [('read_version_file', {
            'project_id': PUBLIC_PROJECT, 'skill_id': 188, 'version_id': 215, 'path': 'scripts/fill.py',
            'published_only': True,
        })]
        assert sent.kwargs == {'mimetype': 'text/x-python', 'download_name': 'fill.py', 'as_attachment': False}
        assert sent.headers == {'ETag': 'abc', 'X-Content-Type-Options': 'nosniff', 'Content-Security-Policy': 'sandbox'}

    def test_a_version_that_is_not_published_is_a_404(self, harness):
        harness.user_permissions = {CATALOG_READ}
        harness.raises = NotPublished('Skill version with id 215 not found for skill 188')

        assert _list(harness) == ({'error': 'Skill version with id 215 not found for skill 188'}, 404)
        assert _read(harness) == (
            {'error': 'Skill version with id 215 not found for skill 188'}, 404, {'Cache-Control': 'no-store'})
