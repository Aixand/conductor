"""Keep native Codex lifecycle tests on a deterministic loopback model."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import socket
import sys
from threading import Lock, Thread
import time
from uuid import uuid4


@contextmanager
def model_server(root, codex_home, *, hold=None, background=False, agent_capacity=False, child_question=False,
                 token_breakdown=False, assignment_question=False, assignment_mcp=False):
    requests = root / "model-requests.jsonl"

    request_lock = Lock()
    probes = {}

    class Responses(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path != "/v1/responses":
                self.send_error(404)
                return
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= 4 * 1024 * 1024:
                self.send_error(400)
                return
            body = json.loads(self.rfile.read(length))
            with request_lock:
                queue_tool = (root / "check-assignment-tool").exists() and not requests.exists()
                command = (background and not requests.exists()) or queue_tool
                with requests.open("a", encoding="utf-8") as log:
                    observed = {"model": body["model"]}
                    if (root / "check-launch-inputs").exists():
                        # Only retain presence flags for this dedicated managed launch fixture.
                        payload = json.dumps(body)
                        observed.update(instructions="private-instructions" in payload, skill="private-skill" in payload)
                        if (root / "check-assignment-steering").exists():
                            observed["guidance"] = payload.count("Include the original assignment evidence")
                            if (root / "check-assignment-tool").exists():
                                observed["toolCompleted"] = any(
                                    row.get("type") == "function_call_output"
                                    and "assignment-tool-released" in str(row.get("output"))
                                    for row in body.get("input", [])
                                )
                        if (root / "check-parent-tools").exists():
                            observed["parentTools"] = "Suite orchestration tools are available through MCP" in payload
                    log.write(json.dumps(observed) + "\n")
            if (root / "check-launch-inputs").exists():
                if (root / "reject-launch-turn").exists():
                    self.send_error(400, "Rejected fixture turn")
                    return
                deadline = time.monotonic() + 30
                while ("guidance" not in observed and (root / "hold-launch-turn").exists()
                       and time.monotonic() < deadline):
                    time.sleep(.05)
            # Only challenge the root of a test turn. A spawned agent receives
            # a different prompt and must never recursively run the probe.
            spawn = False
            ask = assignment_question and not any(
                row.get("type") == "function_call_output" for row in body.get("input", [])
            )
            if child_question:
                inputs = body.get("input", [])
                child = any(row.get("role") == "user" and "child-choice-probe" in str(row.get("content"))
                            for row in inputs)
                outputs = [row for row in inputs if row.get("type") == "function_call_output"]
                if child:
                    ask = not outputs
                    if outputs and "can only be used by the root thread" in str(outputs[-1]["output"]):
                        (codex_home / "child-question-unsupported").touch()
                elif not outputs:
                    spawn = True
                    prefix = "call_question_"
                elif outputs[-1].get("call_id", "").startswith("call_question_"):
                    # Codex 0.166 allows the root to ask on behalf of a child.
                    ask = True
                elif "private-reply" in str(outputs[-1]["output"]):
                    (codex_home / "question-replies").write_text("answered", encoding="utf-8")
            if agent_capacity:
                inputs = body.get("input", [])
                marker = next((key for row in reversed(inputs) if row.get("role") == "user"
                               for key in ("capacity-parent", "capacity-worker", "capacity-fork")
                               if key in str(row.get("content"))), None)
                if marker:
                    prefix = "call_" + marker.replace("-", "_") + "_"
                    outputs = [row.get("output") for row in inputs
                               if row.get("type") == "function_call_output"
                               and row.get("call_id", "").startswith(prefix)]
                    with request_lock:
                        spawn = len(outputs) < 2 and probes.get(marker, 0) < 2
                        probes[marker] = probes.get(marker, 0) + int(spawn)
                    if len(outputs) == 2:
                        (root / (marker + ".json")).write_text(json.dumps(outputs), encoding="utf-8")
            deadline = time.monotonic() + 30
            while hold is not None and hold.exists() and time.monotonic() < deadline:
                time.sleep(0.05)
            answer = "Offline shared lifecycle verification."
            message = {
                "id": "msg_" + uuid4().hex, "type": "message", "role": "assistant",
                "status": "completed", "content": [
                    {"type": "output_text", "text": answer, "annotations": []},
                ],
            }
            if command:
                message = {
                    "id": "fc_" + uuid4().hex, "call_id": "call_" + uuid4().hex,
                    "type": "function_call", "name": "exec_command", "status": "completed",
                    "arguments": json.dumps({"cmd": "Start-Sleep -Seconds 90" if os.name == "nt" else "sleep 90",
                                             "yield_time_ms": 100}),
                }
            if queue_tool and assignment_mcp:
                if not any(server.get("name") == "mcp__assignment_gate"
                           and any(tool.get("name") == "wait_for_release" for tool in server.get("tools", []))
                           for server in body.get("tools", [])):
                    self.send_error(400, "The native assignment gate is missing from the tool catalog")
                    return
                message.update(namespace="mcp__assignment_gate", name="wait_for_release", arguments="{}")
            elif queue_tool:
                # The test owner opens the gate after observing an admitted, waiting queue item.
                gate = ("for ($i=0; $i -lt 250; $i++) { if (Test-Path .tool-ready) { "
                        "Write-Output 'assignment-tool-released'; break } "
                        "Start-Sleep -Milliseconds 100 }" if os.name == "nt" else
                        "i=0; while [ ! -f .tool-ready ] && [ $i -lt 100 ]; do sleep .1; i=$((i+1)); done; "
                        "test -f .tool-ready && echo assignment-tool-released")
                message["arguments"] = json.dumps({"cmd": gate, "yield_time_ms": 27000 if os.name == "nt" else 12000})
            if spawn:
                message = {
                    "id": "fc_" + uuid4().hex, "call_id": prefix + uuid4().hex,
                    "type": "function_call", "namespace": "multi_agent_v1", "name": "spawn_agent",
                    "status": "completed", "arguments": json.dumps({
                        "message": "child-choice-probe" if child_question else "Count to three."}),
                }
            if ask:
                message = {
                    "id": "fc_" + uuid4().hex, "call_id": "call_choice_" + uuid4().hex,
                    "type": "function_call", "name": "request_user_input", "status": "completed",
                    "arguments": json.dumps({"questions": [{"id": "choice", "header": "Choice",
                        "question": "private-question", "options": [
                            {"label": "private-reply", "description": "First option."},
                            {"label": "other", "description": "Second option."}]}]}),
                }
            response = {
                "id": "resp_" + uuid4().hex, "object": "response", "created_at": 1,
                "model": body["model"], "status": "completed", "output": [message],
                "usage": {"input_tokens": 20, "input_tokens_details": {"cached_tokens": 5 if token_breakdown else 0},
                          "output_tokens": 6, "output_tokens_details": {"reasoning_tokens": 2 if token_breakdown else 0},
                          "total_tokens": 26},
            }
            events = [
                {"type": "response.created", "response": {**response, "status": "in_progress", "output": []}},
                {"type": "response.output_item.added", "output_index": 0, "item": {**message, "content": []}},
                {"type": "response.output_text.delta", "item_id": message["id"], "output_index": 0,
                 "content_index": 0, "delta": answer},
                {"type": "response.output_item.done", "output_index": 0, "item": message},
                {"type": "response.completed", "response": response},
            ]
            if command or spawn or ask:
                events[1]["item"] = {**message, "arguments": "", "status": "in_progress"}
                events[2] = {"type": "response.function_call_arguments.delta", "item_id": message["id"],
                             "output_index": 0, "delta": message["arguments"]}
            content = "".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if "guidance" in observed and not queue_tool:
                boundary = content.index(b"event: response.output_item.done")
                self.wfile.write(content[:boundary])
                self.wfile.flush()
                initial = observed["guidance"] == 0
                (root / ("assignment-output-started" if initial else "guided-output-started")).touch()
                deadline = time.monotonic() + 30
                while (root / "hold-launch-turn").exists() and time.monotonic() < deadline:
                    if select.select([self.connection], [], [], .02)[0]:
                        try:
                            if self.connection.recv(1, socket.MSG_PEEK):
                                continue
                        except ConnectionError:
                            pass
                        (root / ("prompt-cancelled" if initial else "guided-cancelled")).touch()
                        return
                content = content[boundary:]
            if "guidance" in observed:
                with (root / "completed-usage").open("a", encoding="ascii", newline="\n") as log:
                    print(response["usage"]["total_tokens"], file=log)
            self.wfile.write(content)

    with ThreadingHTTPServer(("127.0.0.1", 0), Responses) as server:
        (codex_home / "config.toml").write_text(f"""
model_provider = "qualification"
{'model = "gpt-5.4"' if agent_capacity or child_question else ''}
{'features.default_mode_request_user_input = true' if child_question or assignment_question else ''}
model_reasoning_effort = "none"
cli_auth_credentials_store = "ephemeral"

[model_providers.qualification]
name = "Offline qualification"
base_url = "http://127.0.0.1:{server.server_port}/v1"
wire_api = "responses"

[analytics]
enabled = false
""", encoding="utf-8")
        if assignment_mcp:
            # A native stdio tool lets the owner observe a call in progress without a shell.
            with (codex_home / "config.toml").open("a", encoding="utf-8") as config:
                config.write("\n[mcp_servers.assignment_gate]\ncommand = " + json.dumps(sys.executable)
                             + "\nargs = " + json.dumps(["-I", "-B", str(Path(__file__).with_name("assignment-gate.py")), str(root)])
                             + "\nrequired = true\n")
        home = root / "h"
        home.mkdir()
        env = {name: value for name, value in os.environ.items()
               if name.upper() in {"PATH", "SYSTEMROOT", "WINDIR", "SYSTEMDRIVE", "COMSPEC", "PATHEXT",
                                   "TEMP", "TMP", "TMPDIR", "PYTHONPATH",
                                   "SUITE_CONDUCTOR_SENTINEL_SHARED_PROCESS_CONFIG"}}
        for name in ("APPDATA", "LOCALAPPDATA", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME"):
            directory = home / name.lower()
            directory.mkdir()
            env[name] = str(directory)
        env.update(HOME=str(home), USERPROFILE=str(home),
                   HTTP_PROXY="http://127.0.0.1:1", HTTPS_PROXY="http://127.0.0.1:1",
                   ALL_PROXY="http://127.0.0.1:1", NO_PROXY="localhost,127.0.0.1", NO_COLOR="1")
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield env
        finally:
            server.shutdown()
            thread.join()
