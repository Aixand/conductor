"""Run classified transfers through the real Agent Manager CLI owner."""

import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

from tests.test_opencode_continuation import CopyFixture


class ClassifiedTransfers(CopyFixture, unittest.TestCase):
    def test_history_classification_stops_before_the_owner_import(self):
        source = self.saved["origin_environment_id"]
        target = self.manager.resolve_profile("target").environment_id
        policy = self.base / "history-classification.json"
        settings = {
            "workspace": str(self.base),
            "sources": [{"environmentId": source, "classification": "restricted"}],
            "destinations": [{"environmentId": target, "profile": "target",
                              "classifications": ["restricted", "internal"]}],
        }
        env = {
            **os.environ,
            "CONDUCTOR_WORKSPACE": str(self.base),
            "CONDUCTOR_SENTINEL_NATIVE_HISTORY_CLASSIFICATION_FILE": str(policy),
        }

        def transfer(config):
            policy.write_text(json.dumps(config), encoding="utf-8")
            return subprocess.run(
                [sys.executable, "-m", "agent_manager.interfaces.cli.dispatch", "--config", str(self.config),
                 "--home", str(self.manager.root.parent), "opencode", "continue", self.saved["ref"],
                 "--profile", "target"],
                cwd=self.base, env=env, capture_output=True, text=True, timeout=18,
            )

        def denied(config, reason):
            outcome = transfer(config)
            self.assertEqual(outcome.returncode, 2, outcome.stderr)
            self.assertIn(reason, outcome.stderr)
            self.assertEqual(self.imports("target"), [])
            self.assertEqual(self.manager.state()["opencode_continuation"]["transfers"], {})

        other = Path(self.base, "different-workspace")
        other.mkdir()
        denied(settings | {"workspace": str(other)}, "belongs to a different workspace")
        denied(settings | {"sources": []}, "does not authorize this exact OpenCode destination")
        denied(settings | {"destinations": [settings["destinations"][0] | {"profile": "third"}]},
               "does not authorize this exact OpenCode destination")
        denied(settings, "Sentinel denied the operation (deny_rule_matched)")
        allowed = transfer(settings | {"sources": [{"environmentId": source, "classification": "internal"}]})
        self.assertEqual(allowed.returncode, 0, allowed.stderr)
        self.assertEqual(len(self.imports("target")), 1)
        receipt, = self.manager.state()["opencode_continuation"]["transfers"].values()
        self.assertEqual(receipt["status"], "complete")
        self.assertTrue(receipt["policy_decision_id"])
        self.assertEqual(self.observed("target")["account"], "target-account")


if __name__ == "__main__":
    unittest.main()
