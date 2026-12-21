"""Offline OpenCode metadata and native launch for a disposable Manager profile."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hmac
import json
import os
from pathlib import Path
import shutil
import sys
import time
from threading import Thread
from urllib.parse import urlsplit


MODEL = "openrouter/openai/fixture"


def initialize(root, credits=False):
    from agent_manager import Manager

    program = root / ("opencode.exe" if os.name == "nt" else "opencode")
    if os.name == "nt":
        script = root / "opencode-fixture.py"
        shutil.copyfile(__file__, script)
        shutil.copyfile(os.environ["CM_TEST_COMMAND_LAUNCHER"], program)
        program.with_name("opencode.aixand-command.json").write_text(json.dumps({
            "root": str(root), "commands": {"opencode": {
                "program": sys.executable, "args": ["-B", str(script)],
            }},
        }), encoding="utf-8")
    else:
        program.write_text("#!" + sys.executable + "\n" + Path(__file__).read_text(), encoding="utf-8")
        program.chmod(0o700)
    config = root / "providers.toml"
    config.write_text("[providers.opencode]\nexecutable=" + json.dumps(str(program)) + "\n", encoding="utf-8")
    if credits:
        from agent_manager.services.loader import DEFINITIONS
        service = (DEFINITIONS / "openrouter.toml").read_text(encoding="utf-8")
        (root / "services").mkdir()
        (root / "services/openrouter.toml").write_text(
            service.replace('"openrouter-key"', '"openrouter-key-credits"'), encoding="utf-8")
    manager = Manager("opencode", config=config, root=root / "manager")
    manager.new_profile("work")


def serve(root):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def send_json(self, result):
            raw = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def active_connection(self):
            state = json.loads((root / "provider.json").read_text(encoding="utf-8"))
            return state, dict(type="credential", method="key", id=state["connection"])

        def do_GET(self):
            endpoint = urlsplit(self.path).path
            if endpoint == "/api/integration":
                _, connection = self.active_connection()
                self.send_json(dict(data=[dict(id="openrouter", name="OpenRouter",
                                               methods=[dict(type="key")], connections=[connection])]))
            elif endpoint == "/api/model":
                state, _ = self.active_connection()
                self.send_json(dict(data=[dict(providerID="openrouter", id=state.get("model", "openai/fixture"), name="Fixture")]))
            else:
                self.send_error(404)

        def do_POST(self):
            if urlsplit(self.path).path != "/api/rpc/aixand.agent.budgets.v2/read":
                self.send_error(404)
                return
            probe = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))["input"]
            state, connection = self.active_connection()
            remaining = state["remaining"]
            # The private key version can change without a public connection or cap change.
            version = (root / "key-version").read_text() if (root / "key-version").exists() else "original"
            proof = {}
            if challenge := probe.get("launch_challenge"):
                proof["launch_binding"] = hmac.digest(bytes.fromhex(challenge), version.encode(), "sha256").hex()
            route = {}
            if selection := probe.get("selection"):
                route = dict(selection=selection, directory=os.getcwd())
                if probe.get("start_route") and challenge:
                    proof["start_route"] = "native-openrouter:" + hmac.digest(
                        version.encode(), b"agent-manager/openrouter-provider-start-1", "sha256").hex()
                if (selection != dict(provider_id="openrouter", model_id=state.get("model", "openai/fixture"))
                        or (root / "unreviewed-model").exists()):
                    self.send_json(dict(output=dict(schema="agent-manager/opencode-bridge-2", version="2.0.18",
                                                   providers=[], integrations=[], **route)))
                    return
            caps = dict(limit=100, remaining=remaining, used=100 - remaining,
                        unlimited=False, reset_interval=None, resets_at=state.get("reset"), budgets=[])
            if "purchased" in state:
                caps["purchased_microusd"] = state["purchased"]
            if "requests" in state:
                caps["free_model_daily_requests"] = dict(limit=50, remaining=state["requests"], used=50 - state["requests"],
                                                        resets_at=(int(time.time()) // 86400 + 1) * 86400)
            with (root / "probes.jsonl").open("a", encoding="utf-8") as log:
                log.write(json.dumps(state) + "\n")
            self.send_json(dict(output=dict(
                schema="agent-manager/opencode-bridge-2", version="2.0.18", default_model=MODEL, **route,
                providers=[dict(id="openrouter", integration_id="openrouter",
                                package="@opencode/ai/providers/openrouter", endpoint_reviewed=True)],
                integrations=[dict(id="openrouter", active_connection=connection,
                                   budget=dict(status="ok" if "purchased" in state else "partial",
                                               reason="purchased-credits" if "purchased" in state else "account-balance-unavailable",
                                               observation=caps, **proof))],
            )))

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        def shutdown_on_eof():
            sys.stdin.buffer.read()
            server.shutdown()

        print(json.dumps(dict(url=f"http://127.0.0.1:{server.server_port}")), flush=True)
        Thread(target=shutdown_on_eof, daemon=True).start()
        server.serve_forever()


if __name__ == "__main__":
    root = Path(__file__).resolve().parent
    if sys.argv[1:2] == ["initialize"]:
        initialize(Path(sys.argv[2]), sys.argv[3:] == ["credits"])
    elif sys.argv[1:2] == ["--version"]:
        print("2.0.18")
    elif sys.argv[1:2] == ["serve"]:
        serve(root)
    else:
        config = json.loads(os.environ.get("OPENCODE_CONFIG_CONTENT", "{}"))
        with (root / "launches.jsonl").open("a", encoding="utf-8") as log:
            log.write(json.dumps(dict(args=sys.argv[1:], cwd=os.getcwd(), model=config.get("model"))) + "\n")
