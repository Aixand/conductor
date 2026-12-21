"""One read-only MCP tool for observing native queue admission on an active assignment."""

import json
from pathlib import Path
import sys
import time

root = Path(sys.argv[1])
tool = {
    "name": "wait_for_release",
    "description": "Wait for the offline assignment fixture to finish its check.",
    "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    "annotations": {"readOnlyHint": True},
}
for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    method = request["method"]
    result = {}
    if method == "initialize":
        result = {"protocolVersion": request["params"]["protocolVersion"], "capabilities": {"tools": {}},
                  "serverInfo": {"name": "assignment-gate", "version": "1"}}
    elif method == "tools/list":
        result = {"tools": [tool]}
    elif method == "tools/call":
        params = request["params"]
        if params["name"] != tool["name"] or params.get("arguments"):
            raise ValueError("Unexpected tool or arguments")
        (root / "assignment-mcp-started").touch(exist_ok=False)
        deadline = time.monotonic() + 30
        while not (root / "workspace/.tool-ready").exists():
            if time.monotonic() > deadline:
                raise TimeoutError("The test did not release the assignment tool")
            time.sleep(.05)
        result = {"content": [{"type": "text", "text": "assignment-tool-released"}]}
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
