"""Disposable Codex executable for quota inspection and finite CLI dispatch."""

import json
import os
from pathlib import Path
import shutil
import sys


def initialize(root):
    from agent_manager import Manager

    program = root / ("codex.exe" if os.name == "nt" else "codex")
    if os.name == "nt":
        script = root / "fixture.py"
        shutil.copyfile(__file__, script)
        shutil.copyfile(os.environ["CM_TEST_COMMAND_LAUNCHER"], program)
        (root / "codex.aixand-command.json").write_text(json.dumps({
            "root": str(root), "commands": {"codex": {"program": sys.executable, "args": ["-B", str(script)]}},
        }), encoding="utf-8")
    else:
        program.write_text("#!" + sys.executable + "\n" + Path(__file__).read_text(), encoding="utf-8")
        program.chmod(0o700)
    config = root / "providers.toml"
    config.write_text("[providers.codex]\nexecutable=" + json.dumps(str(program)) + "\n", encoding="utf-8")
    manager = Manager("codex", config, root / "manager")
    manager.new_profile("work")


def serve(root, workspace=None):
    data = json.loads((root / "account.json").read_text())
    payer = data["payer"]
    for line in sys.stdin:
        request = json.loads(line)
        method = request["method"]
        if method == "initialized":
            continue
        if method == "initialize":
            result = {}
        elif method == "config/read":
            assert Path(request["params"]["cwd"]).resolve() == Path.cwd().resolve() == (workspace or root / "workspace")
            result = dict(config={"model_provider": data["route"]})
        elif method == "account/read":
            assert request["params"] == {"refreshToken": False}
            result = dict(account=dict(type="chatgpt"), requiresOpenaiAuth=True,
                          workspaceRouting=dict(chatgptAccountId=payer, backendOrigin="https://chatgpt.com",
                                                accountRoutingOverride="NO_CONSTRAINT"))
        elif method == "account/rateLimits/read":
            result = dict(accountId=payer, ordinaryUsageAllowed=data["allowed"],
                          rateLimits=dict(limitId="codex", primary=dict(usedPercent=data["used"]),
                                          credits=dict(unlimited=False, balance="0")))
        else:
            raise ValueError("Unexpected provider request")
        print(json.dumps(dict(id=request["id"], result=result)), flush=True)


if __name__ == "__main__":
    root = Path(__file__).resolve().parent
    if sys.argv[1:2] == ["initialize"]:
        initialize(Path(sys.argv[2]))
    elif sys.argv[1:] == ["--version"]:
        print("codex-cli 0.166.0")
    elif sys.argv[1:] == ["app-server", "--listen", "stdio://"]:
        serve(root)
    elif sys.argv[1:3] == ["--no-daemon", "exec"]:
        with (root / "launched.jsonl").open("a") as output:
            output.write(json.dumps(sys.argv[1:]) + "\n")
    else:
        raise ValueError("Unexpected command")
