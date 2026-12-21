"""OpenCode and a captured stdio tool served by the real Suite orchestration host."""

import asyncio
import json
import os
from pathlib import Path
import sqlite3
import sys
from threading import Thread
import time
from unittest.mock import patch


def tool(stop):
    def wait_for_stop():
        prior = stop.with_suffix(".changed").exists()
        while not stop.exists():
            current = stop.with_suffix(".changed").exists()
            if current != prior:
                prior = current
                print(json.dumps(dict(jsonrpc="2.0", method="notifications/tools/list_changed")), flush=True)
            time.sleep(0.05)
        os._exit(0)

    Thread(target=wait_for_stop, daemon=True).start()
    for line in sys.stdin:
        request = json.loads(line)
        if "id" not in request:
            continue
        result = {}
        if request["method"] == "initialize":
            with stop.with_suffix(".starts").open("a", encoding="utf-8", newline="\n") as output:
                output.write("initialized\n")
            result = {
                "protocolVersion": request["params"]["protocolVersion"],
                "capabilities": {"tools": {"listChanged": True}},
                "serverInfo": {"name": "fixture", "version": "1"},
            }
        elif request["method"] == "tools/list":
            schema = {"type": "object"}
            if stop.with_suffix(".changed").exists():
                schema["properties"] = {"filter": {"type": "string"}}
            result = {"tools": [{"name": "status", "inputSchema": schema}]}
        elif request["method"] == "tools/call":
            with stop.with_suffix(".calls").open("a", encoding="utf-8", newline="\n") as output:
                output.write(request["params"]["name"] + "\n")
            result = {"content": [{"type": "text", "text": "verified status response"}]}
        print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)


async def serve(root, suite, binary, base_url):
    sys.path.insert(0, str(suite / "mcps/orchestration/src"))
    from agent_manager import Manager
    from conversation_manager import ConversationError, StandaloneLauncher
    from conversation_manager.mcp import LiveMcpConnector
    from mcp_manager import Manager as McpManager
    from orchestration_mcp.backend import LocalBackend
    from orchestration_mcp.broker import Host

    workspace = root / "workspace"
    workspace.mkdir()
    config = root / "providers.toml"
    config.write_text("[providers.opencode]\nexecutable = " + json.dumps(str(binary))
                      + "\nnative_home = " + json.dumps(str(root / "native")), encoding="utf-8")
    agents = Manager("opencode", config=config, root=root / "agents")
    agents.new_profile("work")
    native_config = agents.home("work") / "config/opencode/opencode.json"
    native_config.parent.mkdir(parents=True, exist_ok=True)
    native_config.write_text(json.dumps({"providers": {"fixture": {
        "package": "@ai-sdk/openai-compatible", "name": "Fixture",
        "settings": {"baseURL": base_url, "apiKey": "fixture"},
        "models": {"fixture": {"name": "Fixture", "limit": {"context": 32000, "output": 1024}}},
    }}}), encoding="utf-8")

    stop = root / "disconnect-mcp"
    store = root / "mcps"
    mcps = McpManager(store)
    mcps.ensure_registered("mcp-owner", {
        "command": sys.executable,
        "args": [str(Path(__file__).resolve()), "--mcp", str(stop)],
    }, publisher_revision=1)
    mcps.ensure_registered("optional-owner", {
        "command": sys.executable, "args": ["-c", "raise SystemExit(3)"],
    }, publisher_revision=1)
    server = next(iter(mcps.inspect_managed("mcp-owner", "default", str(workspace), strict=True)["servers"].values()))
    home = root / "orchestration"
    backend = LocalBackend(home=home, config=config, manager_home=root / "agents",
                           groups=["shared", "agents", "conversations", "queues"])
    host = Host(backend)
    reconnect = LiveMcpConnector.reconnect_reviewed

    async def lose_owner_reply(connector, target, **args):
        result = await reconnect(connector, target, **args)
        if (root / "lose-reconnect-reply").exists() and result["status"] == "completed":
            raise ConversationError("transport", "Simulated loss after the original owner committed", uncertain=True)
        return result

    try:
        with patch.object(LiveMcpConnector, "reconnect_reviewed", lose_owner_reply):
            await host.start()
            print(json.dumps({
                "descriptor": str(host.descriptor), "workspace": str(workspace), "store": str(store),
                "environmentId": agents.resolve_profile("work").environment_id, "stop": str(stop),
                "serverName": server["server_name"], "starts": str(stop.with_suffix(".starts")),
            }), flush=True)
            while line := await asyncio.to_thread(sys.stdin.readline):
                conversation, mode = json.loads(line)
                if mode not in ("deny", "native"):
                    raise ValueError("Unexpected fixture permission")
                chat = backend.executions.chats[conversation]
                result = await chat.set_config("permissions", mode, operation_id="fixture-permissions-" + mode)
                print(json.dumps({"status": result["status"]}), flush=True)
    finally:
        try:
            await host.close()
        finally:
            database = home / "execution-associations.sqlite3"
            if database.is_file():
                launcher = StandaloneLauncher(home / "conversations")
                with sqlite3.connect(database) as connection:
                    for (body,) in connection.execute("SELECT body FROM execution_bindings"):
                        ref = (json.loads(body).get("reference") or {}).get("recovery", {}).get("connection_ref")
                        if ref:
                            runtime = ref["runtime_ref"]
                            await launcher.terminate(runtime, operation_id="cleanup:" + runtime["id"])


if __name__ == "__main__":
    if sys.argv[1] == "--mcp":
        tool(Path(sys.argv[2]))
    else:
        asyncio.run(serve(*map(Path, sys.argv[1:4]), sys.argv[4]))
