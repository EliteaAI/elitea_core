"""#7191: a caller cannot choose the run id of an MCP connection test or tool sync, so its log lines never show up
under someone else's run. ``strip_platform_fields`` removes it with everything else only Main may set on a dispatch.
"""
import ast
import builtins
import sys
import types
from pathlib import Path
from unittest import mock

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PLUGIN_ROOT / "tests"))

from fixtures import admission_env  # noqa: E402  pylint: disable=C0413

RUN_KEY = "_elitea_predict_run_id"


@pytest.fixture(scope="module")
def ns(tmp_path_factory):
    saved = dict(sys.modules)
    yield admission_env.install(PLUGIN_ROOT, tmp_path_factory.mktemp("mcp_run_id"))
    sys.modules.clear()
    sys.modules.update(saved)


def dispatched(ns, name, data):
    """What the real handler hands to start_task, with only ``strip_platform_fields`` and auth not mocked."""
    tree = ast.parse((PLUGIN_ROOT / "rpc" / "application.py").read_text())
    node = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name)
    node.decorator_list = []
    names = {n.id for n in ast.walk(node) if isinstance(n, ast.Name) and not hasattr(builtins, n.id)}
    namespace = {global_name: mock.MagicMock() for global_name in names}
    namespace.update(
        Optional=mock.MagicMock(), uuid4=lambda: "id", strip_platform_fields=ns.adm.strip_platform_fields,
        SioValidationError=type("SioValidationError", (Exception,), {}),
        InternalMcpPatError=type("InternalMcpPatError", (Exception,), {}),
        PoolSaturationError=type("PoolSaturationError", (Exception,), {}),
        auth=types.SimpleNamespace(sio_users={"sid": {"id": 3}}, current_user=lambda auth_data=None: {"id": 3}),
        get_predict_token_and_session=lambda *a, **k: ("token", None),
        expand_toolkit_settings=lambda _type, settings, **k: settings,
    )
    exec(compile(ast.Module([node], []), "rpc/application.py", "exec"), namespace)  # pylint: disable=W0122
    module = mock.MagicMock()
    namespace[name](module, "sid", data, name)
    return module.task_node.start_task.call_args.kwargs["kwargs"]


@pytest.mark.parametrize("name, data", [
    ("test_mcp_connection_sio", {"toolkit_config": {"type": "mcp", "settings": {"url": "https://mcp.test"}}}),
    ("mcp_sync_tools_sio", {"url": "https://mcp.test"}),
])
def test_a_run_id_from_the_caller_never_reaches_the_dispatch(ns, name, data):
    sent = dispatched(ns, name, {**data, "project_id": 2, "timeout": 5, RUN_KEY: "someone-elses-run", "envelope": {"x": 1}})

    assert RUN_KEY not in sent and "envelope" not in sent
    assert sent["project_id"] == 2 and sent["timeout"] == 5
