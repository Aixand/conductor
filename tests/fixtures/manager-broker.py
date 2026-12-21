"""Exercise the standalone Suite broker without a live conversation provider."""

import asyncio
import json
from pathlib import Path
import sys

from orchestration_mcp.broker import Host


class Backend:
    def __init__(self, home, native=False):
        self.home = home
        self.native = native

    async def prepare_host(self):
        pass

    def tools(self):
        tools = [{"name": "conversation_send"}]
        if self.native:
            marker = self.home / "tool-revision"
            revision = marker.read_text(encoding="ascii") if marker.exists() else "initial"
            if revision != "missing":
                tools.extend(
                    {
                        "name": name,
                        "inputSchema": {"type": "object", "description": revision},
                    }
                    for name in ("start_terminal_execution", "stop_terminal_execution",
                                 "inspect_terminal_execution", "read_terminal_output")
                )
        return tools

    async def execute(self, name, arguments, _request_id):
        if self.native and name == "inspect_terminal_execution":
            return {"lifecycle": "running"}
        if self.native and name == "read_terminal_output":
            raise AssertionError("A stale page authorization reached the owner")
        if self.native and name in ("start_terminal_execution", "stop_terminal_execution"):
            with (self.home / "native-dispatches").open(
                "a", encoding="ascii", newline="\n"
            ) as stream:
                stream.write(name + "\n")
            return {
                "operation_id": arguments["operation_id"],
                "child_operation_id": arguments["operation_id"],
                "tool": name,
                "status": "completed",
                "result": {"execution_id": "native-execution"},
            }
        if name != "list_execution_agents":
            raise ValueError("Unknown broker fixture operation")
        return {"provider": arguments["provider"], "targets": []}

    async def close(self):
        pass


async def main():
    host = Host(Backend(Path(sys.argv[1]), native="--native" in sys.argv[2:]))
    while True:
        await host.start()
        try:
            print(json.dumps({"descriptor": str(host.descriptor)}), flush=True)
            command = await asyncio.to_thread(sys.stdin.readline)
        finally:
            await host.close()
        if command.strip() != "restart":
            return


if __name__ == "__main__":
    asyncio.run(main())
