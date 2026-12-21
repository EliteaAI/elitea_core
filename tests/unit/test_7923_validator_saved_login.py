"""#7923: the toolkit validator checks a signed-in credential with the token Main redeems from its saved login.

Scenario: the toolkit page showed "Not signed in" for a GitHub credential that was signed in. Expanded settings carry
only `saved_login: True` (the login never leaves Main), so the validator must ask for the access token first.
Governance off; helpers are lifted with ast exactly as in test_7281. Every value is made up.
"""
import sys
import types

import pytest

from unit import test_7281_validator_governed_probe as base

pytestmark = pytest.mark.unit

base.NAMES = (*base.NAMES, "_with_saved_login_token")
UUID = "5b9a8a1e-0000-4000-8000-000000000001"


def _settings(**data):
    return {"github_configuration": {"configuration_type": "github", "elitea_title": "gh", "configuration_uuid": UUID,
                                     "configuration_project_id": 3, "base_url": "https://api.github.com", **data}}


@pytest.fixture
def check(monkeypatch):
    calls = []
    stub = types.ModuleType("stored_login_check")
    stub.CHECKED_TYPES = frozenset({"github"})
    stub.access_token_for_check = lambda module, project_id, user_id, uuid, ctype: (
        calls.append((project_id, user_id, uuid, ctype)), "gho_redeemed")[1]
    rpc = base.Rpc()
    base.load(base.Module(enabled=False), rpc)
    # The lifted helper imports `.stored_login_check`; give it a package to resolve against
    pkg = types.ModuleType("t7923pkg")
    pkg.__path__ = []
    monkeypatch.setitem(sys.modules, "t7923pkg", pkg)
    monkeypatch.setitem(sys.modules, "t7923pkg.stored_login_check", stub)
    # Re-run the lifted helpers in a namespace that names a package, so the relative import resolves
    namespace = {**base.LOADED, "__name__": "t7923pkg.application_utils", "__package__": "t7923pkg"}
    for name in ("_with_saved_login_token", "_check_configurations_connection_from_expanded_settings"):
        node = next(n for n in base.TREE.body if getattr(n, "name", None) == name)
        exec(base.textwrap.dedent(base.ast.get_source_segment(base.SOURCE, node)), namespace)  # noqa: S102
    run = namespace["_check_configurations_connection_from_expanded_settings"]
    return types.SimpleNamespace(run=run, rpc=rpc, calls=calls)


def test_a_signed_in_credential_is_checked_with_the_redeemed_token(check):
    assert check.run(_settings(saved_login=True), project_id=3, user_id=3) is None
    assert check.calls == [(3, 3, UUID, "github")]
    assert check.rpc.calls[0][1]["access_token"] == "gho_redeemed"


def test_a_credential_without_a_saved_login_is_checked_as_before(check):
    check.run(_settings(access_token="ghp_pat"), project_id=3, user_id=3)
    assert check.calls == [] and check.rpc.calls[0][1]["access_token"] == "ghp_pat"
