"""#8044: the handlers listed here must stay exposed as MCP tools, and the ones deliberately left off must stay off.

Static check on the decorator source, so it needs no running platform.
"""
import ast
import pathlib
import re

import pytest

API = pathlib.Path(__file__).resolve().parents[2] / 'api' / 'v2'

EXPOSED = {
    'skill': ['post', 'delete'], 'skill_default_version': ['patch'], 'skill_file': ['patch'],
    'skill_categories': ['get'], 'versions': ['get'], 'version': ['delete'], 'attach_public_skill': ['post'],
    'agents_with_skill': ['get'], 'publish': ['post'], 'unpublish': ['post'], 'publish_validate': ['post'],
    'publish_skill': ['post'], 'unpublish_skill': ['post'], 'publish_skill_validate': ['post'],
    'application': ['put', 'delete'], 'version_tags': ['patch'], 'skill_version_tags': ['patch'], 'default_version': ['patch'], 'tool': ['delete'],
    'messages': ['get'], 'message': ['get', 'patch', 'delete'], 'conversation': ['delete'],
    'regenerate': ['post'], 'pipeline_run': ['post'], 'predict': ['post'], 'task': ['delete'],
    'run_history_facets': ['get'],
}
# raw bytes, multipart upload, secrets or admin-only: see #8044
KEPT_OFF = {'skill_import': ['post'], 'credential_form': ['post'], 'mcp_exposed_versions': ['get'],
            'index_config': ['put'], 'skill_file': ['get'],
            'mcp_sync_tools': ['post']}   # SSRF: the server would open a connection to a URL the model chose


def _flag(module, method):
    lines = (API / f'{module}.py').read_text().split('\n')
    i = next(k for k, l in enumerate(lines) if re.match(rf'    def {method}\(', l))
    start = next(n for n in range(i - 1, max(0, i - 80), -1) if '@register_openapi(' in lines[n])
    block = '\n'.join(lines[start:i])
    return bool(re.search(r'mcp_tool\s*=\s*True', block))


@pytest.mark.parametrize('module,method', [(m, x) for m, ms in EXPOSED.items() for x in ms])
def test_exposed(module, method):
    assert _flag(module, method)


@pytest.mark.parametrize('module,method', [(m, x) for m, ms in KEPT_OFF.items() for x in ms])
def test_kept_off(module, method):
    assert not _flag(module, method)


def test_reading_updating_and_deleting_an_agent_register_the_same_route():
    """Without the override the update tool gets the `version_name` route, which its handler rejects, on some starts."""
    calls = [node for node in ast.walk(ast.parse((API / 'application.py').read_text()))
             if isinstance(node, ast.Call) and getattr(node.func, 'id', '') == 'register_openapi']
    routes = [keyword.value.value for call in calls for keyword in call.keywords
              if keyword.arg == 'path_suffix_override']
    assert routes == ['<string:mode>/<int:project_id>/<int:application_id>'] * 3 and len(calls) == 3
