"""Run a standalone broker with a native PTY and an in-process Manager worker.

Keeping Core in this fixture lets the test create a disposable terminal using the
adapter's private HTTP client. Neither the broker nor Conductor can create PTYs.
"""

import asyncio
import json
from pathlib import Path
import sys


async def serve(root, suite, executable):
    sys.path.insert(0, str(suite / "mcps/orchestration/src"))
    from agent_manager import Manager
    from conversation_manager import ConversationClient, PreparedLaunch
    from conversation_manager.client import Connection
    from conversation_manager.core import Core
    from conversation_manager.store import Store
    from orchestration_mcp.backend import LocalBackend
    from orchestration_mcp.broker import Host
    from orchestration_mcp.executions import ExecutionServices

    workspace = root / "workspace"
    workspace.mkdir()
    config = root / "providers.toml"
    config.write_text("[providers.opencode]\nexecutable=" + json.dumps(str(executable))
                      + "\nnative_home=" + json.dumps(str(root / "native")) + "\n")
    manager = Manager("opencode", config=config, root=root / "agents")
    manager.new_profile("work")
    environment = manager.resolve_profile("work").environment_id
    with manager.lease_native_environment(environment) as lease:
        descriptor = lease.descriptor
    prepared = PreparedLaunch(
        backend_id="opencode", adapter_id="opencode-native", protocol="opencode-v2",
        connection_id="fixture-connection", argv=[descriptor["executable"]], cwd=str(workspace),
        transport={"kind": "opencode-http", "agent_environment_ref": descriptor},
    )
    ref = dict(schema="conversation-manager/connection-ref-1", connection_id=prepared.connection_id,
               backend_id="opencode", adapter_id="opencode-native", protocol="opencode-v2",
               runtime_ref={"owner": "fixture", "id": "local"}, transport={"kind": "fixture"})
    core = Core(Store(root / "worker"), prepared, ref)

    class Handle:
        async def call(self, method, params):
            return await core.dispatch(method, params)

        async def close(self):
            pass

    class LocalClient(ConversationClient):
        async def start_conversation(self, *, agent, cwd, settings, operation_id):
            if Path(cwd) != workspace or agent["environment_id"] != environment:
                raise ValueError("Unexpected fixture owner")
            connection = Connection(self, ref, None, Handle())
            chat = await connection.create_conversation(settings, operation_id=operation_id)
            session = chat.reference["native_session_id"]
            terminal = (await core.adapter.http("POST", f"/api/experimental/session/{session}/terminal", {
                "command": sys.executable, "args": ["-c", "import time; time.sleep(120)"],
                "title": "Reviewed background process", "cwd": cwd, "env": {},
            }))["data"]
            (root / "terminal").write_text(terminal["id"])
            return chat

    backend = LocalBackend(home=root / "orchestration", config=config, manager_home=root / "agents",
                           groups=["shared", "agents", "conversations"])
    backend.executions = ExecutionServices(backend.home, config=config, manager_home=root / "agents",
                                           conversation_factory=LocalClient)
    host = Host(backend)
    try:
        await core.adapter.start()
        await host.start()
        print(json.dumps(dict(descriptor=str(host.descriptor), workspace=str(workspace),
                              environmentId=environment)), flush=True)
        await asyncio.to_thread(sys.stdin.read)
    finally:
        await host.close()
        await core.adapter.close()
        await asyncio.gather(*core.tasks, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(serve(*map(Path, sys.argv[1:])))
