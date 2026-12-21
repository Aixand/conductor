"""Supply deterministic provider replies through a real Agent Manager quota owner."""

import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

from agent_manager import Manager
from agent_manager.budgets.admission import QuotaEvidenceChanged
from agent_manager.budgets.adapters import CodexBudgetRows, parse_codex
from agent_manager.budgets.models import BudgetError
from agent_manager.providers.loader import DEFINITIONS
from agent_manager.providers.paths import definitions_directory


root = Path(sys.argv[1]).resolve()
action = sys.argv[2]
payload = json.loads(sys.argv[3])
config = root / "agent-providers.toml"
user = root / "provider-user"
user.mkdir(exist_ok=True)
os.environ.update(HOME=str(user), USERPROFILE=str(user))
if action == "initialize":
    config.write_text(f"[providers.codex]\nexecutable={json.dumps(sys.executable)}\n")
    definitions = definitions_directory(config)
    definitions.mkdir()
    manifest = (DEFINITIONS / "codex.toml").read_text(encoding="utf-8")
    (definitions / "codex.toml").write_text(
        manifest.replace("[terminal.budget]\n", "[terminal.budget]\nmin_refresh_interval = 10\n", 1),
        encoding="utf-8",
    )
manager = Manager("codex", config, root / "manager")
probe_log = root / "quota-probes.jsonl"
launch_log = root / "quota-launches.jsonl"


def mock_provider(*args):
    with probe_log.open("a", encoding="utf-8") as output:
        output.write(json.dumps(payload["result"]) + "\n")
    if payload["result"] == "authentication":
        raise BudgetError("authentication")
    account = {
        "account": {"type": "chatgpt"},
        "requiresOpenaiAuth": True,
        "workspaceRouting": {
            "chatgptAccountId": "fixture-payer",
            "backendOrigin": "https://chatgpt.com",
            "accountRoutingOverride": "NO_CONSTRAINT",
        },
    }
    limits = {
        "accountId": "fixture-payer",
        "ordinaryUsageAllowed": True,
        "rateLimits": {"limitId": "codex", "primary": {"usedPercent": 20, "resetsAt": 4102444800}},
    }
    if payload["result"] == "exhausted":
        limits["ordinaryUsageAllowed"] = False
        limits["rateLimits"].update(
            primary={"usedPercent": 100, "resetsAt": payload["reset"] - 60},
            secondary={"usedPercent": 100, "resetsAt": payload["reset"]},
        )
    return CodexBudgetRows(parse_codex(limits), account, limits)


if action == "initialize":
    manager.new_profile("work")
    manager.alias_profile("short", "work")
    result = {"environmentId": manager.resolve_profile("work").environment_id}
elif action == "refresh":
    with patch("time.time", return_value=payload["time"]), patch(
        "agent_manager.budgets.adapters.read", side_effect=mock_provider
    ):
        result = manager.budget(payload["profile"], refresh=True)
elif action == "counts":
    def count(path):
        return len(path.read_text(encoding="utf-8").splitlines()) if path.exists() else 0

    result = {"probes": count(probe_log), "launches": count(launch_log)}
elif action == "inspect":
    result = manager.inspect_conversation_launch_quota(
        payload["environmentId"], cwd=payload["cwd"], model=payload["model"],
        max_age_seconds=payload["maxAge"],
    )
elif action == "admit":
    try:
        with manager.lease_native_environment(payload["environmentId"]) as lease:
            with manager.guard_conversation_launch_quota(
                lease, cwd=payload["cwd"], model=payload["model"], expected=payload["expectedQuota"],
            ):
                with launch_log.open("a", encoding="utf-8") as output:
                    output.write(json.dumps(payload["operationId"]) + "\n")
    except QuotaEvidenceChanged as error:
        result = {"admitted": False, "code": error.code, "message": str(error)}
    else:
        result = {"admitted": True}
else:
    raise ValueError(f"Unknown fixture action {action}")

print(json.dumps(result))
