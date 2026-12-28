"""#8086: the Connections check and the schedule checks of a pre-configured MCP toolkit with a saved login."""
import pytest
from unit.utils.test_7401_connections import env  # noqa: F401  (fixture reuse)

SERVER = "https://mcp.example.com/mcp"


@pytest.fixture
def check(env, monkeypatch):  # noqa: F811
    from unit._tool_spend_loader import load
    tokens = load("utils/stored_oauth_tokens.py")
    servers = {"epam_levelup": {"url": SERVER}}
    monkeypatch.setattr(tokens, "_catalogue_servers", lambda: servers)

    def run(login=None, refresh=False, **settings):
        login = {"url": SERVER, "token_endpoint": "https://auth.example.com/token", "configuration_uuid": "u",
                 "refresh_token": "rt", "client_id": "c", **(login or {})}
        env.stored["u"] = login
        tool = {"type": "mcp_Epam LevelUP", "name": "LevelUP", "settings": {
            "server_name": "Epam LevelUP", "mcp_login_configuration": {"configuration_uuid": "u", "url": login["url"]},
            **settings}}
        return env.prerun._connection_row(3, 3, tool, refresh)
    run.servers, run.env = servers, env
    return run


def test_a_saved_login_makes_the_toolkit_ready(check):
    assert check()["status"] == check.env.prerun.CONNECTION_OK


@pytest.mark.parametrize("settings", [{}, {"url": SERVER}])
def test_a_changed_server_url_is_reported(check, settings):
    check.servers["epam_levelup"]["url"] = "https://moved.example.com/mcp"

    row = check(**settings)

    assert row["status"] == check.env.prerun.CONNECTION_UNSUPPORTED
    assert "different MCP server" in row["reason"]


def test_a_browser_only_toolkit_stays_not_ready(check):
    row = check(mcp_login_configuration=None)

    assert row["reason"] == check.env.prerun.BROWSER_ONLY_TEXT


def test_a_removed_admin_app_is_named_as_the_reason(check):
    row = check(login={"client_id": None})

    assert row["status"] == check.env.prerun.CONNECTION_UNSUPPORTED and "administrator" in row["reason"]
    check.servers["epam_levelup"].update(client_id="admin", client_secret="s")
    assert check(login={"client_id": None})["status"] == check.env.prerun.CONNECTION_OK


@pytest.mark.parametrize("settings", [{}, {"mcp_login_configuration": None}], ids=["login still linked", "no login"])
def test_a_server_without_refresh_tokens_works_in_chats_only(check, settings):
    check.servers["epam_levelup"]["refresh_supported"] = False

    row = check(**settings)

    assert row["status"] == check.env.prerun.CONNECTION_UNSUPPORTED
    assert row["reason"] == check.env.prerun.NO_REFRESH_SERVER_TEXT
