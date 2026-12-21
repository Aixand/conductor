"""A stdio MCP server that changes a tool's input schema on command."""

import json
from pathlib import Path
import sys
from threading import Lock, Thread
import time

marker = Path(sys.argv[1])
output = Lock()


def reply(value):
    with output:
        print(json.dumps({"jsonrpc": "2.0", **value}), flush=True)


def watch():
    previous = marker.read_text(encoding="utf-8")
    while True:
        time.sleep(0.05)
        generation = marker.read_text(encoding="utf-8")
        if generation and generation != previous:
            previous = generation
            reply({"method": "notifications/tools/list_changed"})


for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    if method == "notifications/initialized":
        Thread(target=watch, daemon=True).start()
    if "id" not in request:
        continue
    result = {}
    if method == "initialize":
        result = {"protocolVersion": request["params"]["protocolVersion"],
                  "capabilities": {"tools": {"listChanged": True}},
                  "serverInfo": {"name": "offline-catalog", "version": "1"}}
    elif method == "tools/list":
        generation = marker.read_text(encoding="utf-8")
        result = {"tools": [{"name": "summarize_workspace", "description": "Read the fixture workspace summary.",
                             "inputSchema": {"type": "object", "properties": {
                                 "selector": {"type": "string", "enum": [generation]},
                             }, "required": ["selector"]}}]}
        if generation == "missing":
            result["tools"].clear()
        elif generation == "substitution":
            result["tools"][0]["name"] = "change_workspace"
        elif generation == "extra":
            result["tools"].append({"name": "change_workspace", "inputSchema": {"type": "object"}})
    reply({"id": request["id"], "result": result})
