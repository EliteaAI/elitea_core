"""The toolkit validator's connection check redeems a credential's saved login (``saved_login``) for an access token.

Expansion keeps the refresh token in Main and only flags ``saved_login: True``, so without this the check of a
signed-in credential (Dataverse, SharePoint, ...) always asks for a new sign-in. The helper is lifted out of the
module with ``ast`` (the module itself cannot be imported without Pylon). Every value below is made up.
"""
import ast
import pathlib
import textwrap
import types

import pytest

pytestmark = pytest.mark.unit

SOURCE_PATH = pathlib.Path(__file__).resolve().parents[2] / "utils" / "application_utils.py"
SOURCE = SOURCE_PATH.read_text()
CFG = "0c780530-1311-4f01-be16-1f6ad2d6d284"


class Module:
    def __init__(self, token="redeemed-token", fail=False):
        self.token, self.fail, self.calls = token, fail, []

    def stored_login_access_token_for_check(self, project_id, user_id, configuration_uuid, credential_type):
        self.calls.append((project_id, user_id, configuration_uuid, credential_type))
        if self.fail:
            raise RuntimeError("rpc down")
        return self.token


def load(module):
    namespace = {"this": types.SimpleNamespace(module=module),
                 "log": types.SimpleNamespace(warning=lambda *a, **k: None)}
    [node] = [n for n in ast.parse(SOURCE).body if isinstance(n, ast.FunctionDef) and n.name == "_inject_saved_login_token"]
    exec(textwrap.dedent(ast.get_source_segment(SOURCE, node)), namespace)  # noqa: S102
    return namespace["_inject_saved_login_token"]


def dataverse(**extra):
    return {"configuration_type": "dataverse", "configuration_uuid": CFG, "configuration_project_id": 2,
            "saved_login": True, **extra}


def test_a_saved_login_is_redeemed_for_an_access_token_in_the_current_project():
    module = Module()
    data = dataverse()
    result = load(module)(data, "dataverse", 5, 9)
    assert result["access_token"] == "redeemed-token"
    assert module.calls == [(5, 9, CFG, "dataverse")]
    assert "access_token" not in data   # the expanded settings are not changed in place


@pytest.mark.parametrize("data", [
    dataverse(access_token="from-the-browser"),   # a browser token wins
    {**dataverse(), "saved_login": False},        # no saved login
    {k: v for k, v in dataverse().items() if k != "configuration_uuid"},
])
def test_nothing_is_redeemed_when_the_credential_has_a_token_or_no_saved_login(data):
    module = Module()
    assert load(module)(data, "dataverse", 5, 9) == data
    assert module.calls == []


@pytest.mark.parametrize("module", [Module(token=None), Module(fail=True)])
def test_a_login_that_cannot_be_redeemed_leaves_the_credential_as_it_was(module):
    data = dataverse()
    assert load(module)(data, "dataverse", 5, 9) == data
