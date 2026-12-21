"""Qualify resolved local SDK provider placement through native Runner and Sentinel."""

from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
import time
import unittest
from unittest.mock import patch


SDK_FIXTURE = '''
from contextlib import contextmanager
import asyncio
import json
import os
from pathlib import Path
import sys

sys.path[:0] = json.loads(os.environ["SDK_PLACEMENT_PYTHON_PATHS"])
import agent_manager
import aixand
import undercurrent
from agent_manager.interfaces import sdk
from agent_manager.runtime.runs import read_run
from agent_manager.runtime.supervisor import supervise
from agent_manager.runtime.workspace_placement import runtime_directory_binding

root = Path(os.environ["SDK_PLACEMENT_FIXTURE"])
native_client = undercurrent.Client
bridge = os.environ.get("SDK_PLACEMENT_BRIDGE")

@contextmanager
def replace_directory(cwd, suffix):
    directory = Path(cwd)
    original = directory.with_name(suffix)
    directory.rename(original)
    directory.mkdir()
    try:
        yield
    finally:
        directory.rmdir()
        original.rename(directory)

class Runtime:
    home = str(root / "runtime")
    connection_options = {"home": home}

    def __init__(self, **kwargs):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def connect(self):
        pass

    async def list(self, **kwargs):
        if bridge:
            async with native_client(home=self.home, bridge=bridge) as client:
                return await client.list(**kwargs)
        return []

    async def start(self, *, cwd, labels, **kwargs):
        run = labels["agent_manager.run_id"]
        record = read_run(manager(), run)
        assert kwargs["expected_working_directory"] == runtime_directory_binding(cwd, record["workspace_digest"])
        if bridge:
            kwargs.update(profile=None, detection=False)
            async with native_client(home=self.home, bridge=bridge) as client:
                fault = root / "swap-before-daemon"
                if fault.exists():
                    fault.unlink()
                    with replace_directory(cwd, "daemon-original"):
                        try:
                            session = await client.start(cwd=cwd, labels=labels, **kwargs)
                        except undercurrent.UndercurrentError as error:
                            (root / "daemon-refusal.json").write_text(json.dumps({
                                "category": error.product_category, "effect_certainty": error.effect_certainty,
                                "sessions": len(await client.list(labels={"agent_manager.run_id": run})),
                            }), encoding="utf-8")
                            raise
                else:
                    try:
                        session = await client.start(cwd=cwd, labels=labels, **kwargs)
                    except undercurrent.UndercurrentError as error:
                        print(f"Native placement fixture launch failed ({error.category}): {error}", file=sys.stderr)
                        raise
        else:
            session = await self.stop("session-" + run)
        with (root / "launches.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"run_id": run, "cwd": str(cwd), "environment": record["environment_id"]}) + "\\n")
        if (root / "lose-launch-reply").exists():
            raise undercurrent.UndercurrentError("lost start response", effect_certainty="unknown")
        return session

    async def wait(self, session, **kwargs):
        if bridge:
            async with native_client(home=self.home, bridge=bridge) as client:
                return await client.wait(session, **kwargs)
        return await self.stop(session)

    async def stop(self, session, **kwargs):
        if bridge:
            async with native_client(home=self.home, bridge=bridge) as client:
                return await client.stop(session, **kwargs)
        return undercurrent.Session(dict(id=session, name="test", revision=1,
            lifecycle={"state":"stopped"}, foreground={"execution":{"state":"running"},
            "interaction":{"state":"available"}, "constraint":{"state":"clear"}},health={"status":"healthy"}))

def manager():
    # Reopen the persisted administrative state as the detached worker would.
    return agent_manager.Manager("test", config=root / "providers.toml", root=root / "homes")

def start_worker(owner, run):
    fault = root / "swap-at-handoff"
    if not fault.exists():
        try:
            asyncio.run(supervise(manager(), run))
        except undercurrent.UndercurrentError:
            # A detached supervisor reports the outcome through its run record.
            if not (root / "lose-launch-reply").exists():
                raise
            assert read_run(owner, run)["status"] == "uncertain"
        return
    fault.unlink()
    prepared = read_run(owner, run)
    assert prepared["status"] == "prepared" and prepared["workspace_digest"]
    with replace_directory(prepared["launch"]["cwd"], "handoff-original"):
        asyncio.run(supervise(manager(), run))
        result = read_run(manager(), run)
        (root / "handoff-receipt.json").write_text(json.dumps({
            "status": result["status"], "error_code": result["error_code"],
            "workspace_digest": result["workspace_digest"], "session_id": result["session_id"],
        }), encoding="utf-8")

spawn = aixand.agents.spawn
async def delayed_spawn_reply(**kwargs):
    agent = await spawn(**kwargs)
    delay = root / "delay-launch-reply"
    if delay.exists():
        delay.unlink()
        (root / "accepted-run").write_text(agent.run_id, encoding="utf-8")
        await asyncio.Event().wait()
    return agent

aixand.agents.spawn = delayed_spawn_reply
connect = aixand.connect
sdk.launch_worker = start_worker
undercurrent.Client = Runtime
aixand.connect = lambda **kwargs: connect(**kwargs, runtime=Runtime())
'''


PROVIDER = '''schema_version = 3
id = "test"
label = "Placement fixture"
description = "Offline provider for workspace placement qualification"
aliases = []
[terminal]
executable = "fixture-provider"
[terminal.home]
strategy = "environment-directory"
environment = "TEST_AGENT_HOME"
default_path = "~/.fixture"
binding = "environment"
settings_scope = "environment"
history_scope = "environment"
[terminal.login]
args = ["login"]
[terminal.sessions]
strategy = "native-picker"
resume_args = ["--resume"]
cross_environment_resume = "disabled"
[terminal.models]
strategy = "native-argument"
'''


def digest(value):
    return "sha256:" + sha256(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


@unittest.skipUnless(os.environ.get("RUNNER_TEST_BIN"), "Build Runner with its embedded SDK feature")
class EmbeddedPlacementTests(unittest.TestCase):
    def test_sdk_checks_the_resolved_workspace_and_environment_at_launch(self):
        from agent_manager import Manager
        import aixand_conductor as runner_client
        from sentinel import Sentinel
        from sentinel.api import SentinelHTTPServer

        with TemporaryDirectory(prefix="sdk-placement-") as directory:
            root = Path(directory).resolve()
            workspace = root / "workspace"
            workspace.mkdir()
            forbidden = root / "other"
            forbidden.mkdir()
            definitions = root / "providers"
            definitions.mkdir()
            (definitions / "test.toml").write_text(PROVIDER, encoding="utf-8")
            manager_config = root / "providers.toml"
            provider_args = ["-c", "from pathlib import Path; Path('provider-started').write_text('started')"]
            manager_config.write_text("[providers.test]\nexecutable=" + json.dumps(sys.executable)
                                      + "\nrun_args=" + json.dumps(provider_args) + "\n",
                                      encoding="utf-8")
            manager_home = root / "homes"
            manager = Manager("test", config=manager_config, root=manager_home)
            manager.new_profile("work")
            environment = manager.resolve_profile("work").environment_id
            (root / "placement_fixture.py").write_text(SDK_FIXTURE, encoding="utf-8")
            (root / "placement_fixture.pth").write_text("import placement_fixture\n", encoding="ascii")
            config = root / "sdk.json"
            config.write_text(json.dumps({"python_paths": [str(root)], "connection": {
                "state_dir": str(root / "sdk-state"), "timeout": 1, "stable_for": 0,
                "manager_config": str(manager_config), "manager_home": str(manager_home),
            }}), encoding="utf-8")

            project = "sdk-placement"
            policy = Sentinel(root / "sentinel.sqlite3")
            policy.initialize()
            approved_directories = []
            for path in (root, workspace):
                path_digest = digest(os.path.normcase(str(path.resolve())))
                identity = path.stat()
                approved_directories.append(digest([path_digest, identity.st_dev, identity.st_ino]))
            for operation, effect, when in (
                ("job.run", "ALLOW", {"field": "actor_id", "op": "eq", "value": "runner-actor"}),
                ("runner.workflow.place", "ALLOW",
                 {"field": "context.runner_placement", "op": "eq", "value": "local-sdk"}),
                ("runner.sdk.agent.place", "REQUIRE_APPROVAL", {"all": [
                    {"field": "context.runner_placement", "op": "eq", "value": "local-sdk"},
                    {"field": "context.provider_workspace.provider", "op": "eq", "value": "test"},
                    {"field": "context.provider_workspace.environment", "op": "eq", "value": environment},
                    {"field": "context.provider_workspace.directory_digest", "op": "in", "value": approved_directories},
                ]}),
            ):
                draft = policy.save_draft({
                    "schema_version": 1, "id": operation, "operation": operation,
                    "scope": {"type": "project", "id": project},
                    "rules": [{"id": "qualified", "effect": effect, "reason": "Qualify the embedded launch.",
                               "when": when, **({"independent_reviewer": True} if effect == "REQUIRE_APPROVAL" else {})}],
                })
                policy.publish(operation, expected_generation=draft["draft_generation"])
            binding_operation = "runner.binding.invoke"
            draft = policy.save_draft({
                "schema_version": 1, "id": binding_operation, "operation": binding_operation,
                "scope": {"type": "project", "id": project},
                "rules": [
                    {"id": "sdk", "effect": "ALLOW", "reason": "Permit the fixture SDK operation.",
                     "when": {"field": "context.binding_id", "op": "eq", "value": "aixand.agents.spawn"}},
                    {"id": "held-or-edited", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
                     "reason": "Review binding dispatch under the current plan.",
                     "when": {"field": "context.invocation_id", "op": "eq", "value": "reviewed-launch"}},
                ],
            })
            policy.publish(binding_operation, expected_generation=draft["draft_generation"])
            token = policy.issue_credential(project, "runner-actor", "client")["token"]
            with SentinelHTTPServer(policy, 0) as sentinel:
                thread = Thread(target=sentinel.serve_forever, kwargs={"poll_interval": .02}, daemon=True)
                thread.start()
                try:
                    self.exercise(root, workspace, forbidden, manager, environment, config, policy, {
                        **os.environ, "PYTHONHOME": sys.base_prefix,
                        "SDK_PLACEMENT_FIXTURE": str(root),
                        "SDK_PLACEMENT_PYTHON_PATHS": json.dumps(sys.path),
                        "RUNNER_SENTINEL_URL": f"http://127.0.0.1:{sentinel.server_port}",
                        "RUNNER_SENTINEL_TOKEN": token, "RUNNER_SENTINEL_PROJECT": project,
                        "RUNNER_SENTINEL_ACTOR": "runner-actor", "RUNNER_SENTINEL_SCOPE": "local",
                        "RUNNER_SENTINEL_ROUTE": "embedded-sdk", "RUNNER_SENTINEL_PLACEMENT": "local-sdk",
                        "RUNNER_SENTINEL_EFFECTS": "1",
                    }, runner_client)
                finally:
                    sentinel.shutdown()
                    thread.join(5)

    def exercise(self, root, workspace, forbidden, manager, environment, config, policy, env, runner_client):
        from sentinel import ConflictError

        daemon_bin = os.environ.get("SDK_PLACEMENT_RUNTIME_BIN")
        daemon = None
        if daemon_bin:
            binaries = Path(daemon_bin)
            suffix = ".exe" if os.name == "nt" else ""
            env["SDK_PLACEMENT_BRIDGE"] = str(binaries / ("uc-python-bridge" + suffix))
            daemon_env = {**os.environ, "UNDERCURRENT_HOME": str(root / "runtime")}
            daemon = subprocess.Popen([str(binaries / ("uc-daemon" + suffix))], env=daemon_env)

            def stop_daemon():
                if daemon.poll() is None:
                    try:
                        subprocess.run([str(binaries / ("uc" + suffix)), "daemon", "stop"],
                                       env=daemon_env, check=True, timeout=12)
                        daemon.wait(timeout=12)
                    finally:
                        if daemon.poll() is None:
                            daemon.kill()
                            daemon.wait(timeout=12)

            self.addCleanup(stop_daemon)
        home = root / "runner"
        client = runner_client.Client(home=home, timeout=5)
        runner = subprocess.Popen(
            [os.environ["RUNNER_TEST_BIN"], "--home", str(home), "serve", "--sdk-config", str(config)],
            cwd=root, env=env,
        )
        try:
            def ready():
                if runner.poll() is not None:
                    self.fail(f"SDK Runner exited during startup ({runner.returncode})")
                try:
                    return client.health()
                except (OSError, ConnectionError, ValueError):
                    return None

            self.wait(ready, bool)
            workflow = {
                "ir_version": "0.1", "name": "Reviewed embedded agent launch",
                "inputs": {"directory": {"type": {"kind": "string", "nullable": True}}},
                "body": {"kind": "sequence", "steps": [{
                    "kind": "operation", "id": "launch",
                    "operation": {"id": "aixand.agents.spawn", "version": "1.0.0"},
                    "inputs": {"cwd": {"kind": "ref", "source": "input", "name": "directory"},
                               "provider": {"kind": "literal", "value": "test"},
                               "profile": {"kind": "literal", "value": "work"}},
                }]},
                "outputs": {"run_id": {"type": {"kind": "string"}, "value": {
                    "kind": "ref", "source": "step", "step": "launch", "output": "run_id",
                }}},
            }
            log = root / "launches.jsonl"

            def submit(key, directory):
                return client.submit(
                    workflow, inputs={"directory": directory}, key=key,
                    metadata={"provider_workspace": {"environment": "qualified"}},
                )["job"]["id"]

            def pending_review(job, revision=0, *, operation="runner.sdk.agent.place",
                               invocation="launch", generation=None):
                def pending():
                    reviews = [event["data"] for event in client.events(job)["events"]
                               if event["kind"] == "policy_approval_required"
                               and event["data"]["operation"] == operation
                               and event["data"]["plan_revision"] == revision
                               and (generation is None or event["data"].get("dispatch_generation", 0) == generation)]
                    if not reviews:
                        result = client.result(job)
                        self.assertIn(result["state"], ("queued", "running"), result)
                    return reviews

                review, = self.wait(pending, bool)
                self.assertEqual(review["invocation_id"], invocation)
                return review

            def approve(review):
                policy.review_approval(review["approval_id"], reviewer_id="operator", resolution="approved")

            def superseded(review):
                self.wait(
                    lambda: policy.get_approval(review["approval_id"]),
                    lambda approval: approval["status"] == "superseded",
                )
                with self.assertRaises(ConflictError):
                    approve(review)

            def launches():
                return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]

            allowed = submit("default-workspace", None)
            review = pending_review(allowed)
            self.assertFalse(log.exists())
            approve(review)
            result = self.wait(lambda: client.result(allowed), lambda row: row["state"] == "completed")
            expected = [{"cwd": str(root.resolve()), "environment": environment, "run_id": result["result"]["run_id"]}]
            self.assertEqual(launches(), expected)
            if daemon is not None:
                self.assertTrue((root / "provider-started").is_file())

            directory_job = submit("changed-directory", str(workspace))
            review = pending_review(directory_job)
            original = root / "original"
            workspace.rename(original)
            workspace.mkdir()
            try:
                approve(review)
                result = self.wait(lambda: client.result(directory_job), lambda row: row["state"] == "failed")
                self.assertEqual(result["error"]["code"], "ProviderPlacementChanged")
            finally:
                workspace.rmdir()
                original.rename(workspace)

            profile_job = submit("changed-profile", str(workspace))
            review = pending_review(profile_job)
            manager.rename("work", "former")
            manager.new_profile("work")
            approve(review)
            result = self.wait(lambda: client.result(profile_job), lambda row: row["state"] == "failed")
            self.assertEqual(result["error"]["code"], "ProviderPlacementChanged")
            manager.rename("work", "replacement")
            manager.rename("former", "work")
            self.assertEqual(manager.resolve_profile("work").environment_id, environment)

            handoff = submit("changed-after-manager-prepare", str(workspace))
            review = pending_review(handoff)
            (root / "swap-at-handoff").touch()
            approve(review)
            result = self.wait(lambda: client.result(handoff), lambda row: row["state"] == "failed")
            self.assertEqual(result["error"]["code"], "ProviderPlacementChanged")
            receipt = json.loads((root / "handoff-receipt.json").read_text(encoding="utf-8"))
            self.assertEqual(receipt["status"], "failed")
            self.assertEqual(receipt["error_code"], "workspace_placement_changed")
            self.assertIsNone(receipt["session_id"])
            self.assertFalse(manager.state()["runs"])
            self.assertEqual(launches(), expected)

            if daemon is not None:
                late = submit("changed-during-runtime-handoff", str(workspace))
                review = pending_review(late)
                (root / "swap-before-daemon").touch()
                approve(review)
                self.wait(lambda: client.result(late), lambda row: row["state"] == "failed")
                refusal = json.loads((root / "daemon-refusal.json").read_text(encoding="utf-8"))
                self.assertEqual(refusal["category"], "invalid_configuration")
                self.assertEqual(refusal["effect_certainty"], "known_absent")
                self.assertEqual(refusal["sessions"], 0)
                self.assertFalse(manager.state()["runs"])
                self.assertEqual(launches(), expected)

            denied = submit("unlisted-directory", str(forbidden))
            result = self.wait(lambda: client.result(denied), lambda row: row["state"] == "blocked")
            self.assertEqual(result["error"]["code"], "policy_denied")
            self.assertEqual(launches(), expected)

            graph = {
                "format": "aixand.workflow-graph", "version": 2,
                "groups": {"launch": ["launch"]}, "dependencies": {"launch": []}, "workflow": workflow,
            }
            held = client.submit(graph, inputs={"directory": str(workspace)}, key="held-revision")["job"]["id"]
            first = pending_review(held, 1)
            attempted = Event()

            def unavailable(*args, **kwargs):
                attempted.set()
                raise sqlite3.OperationalError("Fixture temporarily rejects dispatch updates")

            with patch.object(policy, "advance_runner_dispatch_reviews", side_effect=unavailable):
                self.assertTrue(client.hold(held)["held"])
                self.assertTrue(attempted.wait(8))
                approve(first)
                self.assertEqual(policy.get_approval(first["approval_id"])["status"], "approved")
                self.assertEqual(launches(), expected)
            superseded(first)
            amended = deepcopy(graph)
            amended["workflow"]["outputs"]["revision"] = {"type": {"kind": "string"},
                                                            "value": {"kind": "literal", "value": "edited"}}
            self.assertEqual(client.amend(held, amended, key="edit", expected_revision=1)["revision"], 2)
            self.assertEqual(client.result(held)["state"], "running")
            self.assertEqual(launches(), expected)
            client.release(held)
            current = pending_review(held, 2)
            self.assertNotEqual(current["approval_id"], first["approval_id"])
            self.assertGreater(current["dispatch_generation"], 0)
            self.assertEqual(launches(), expected)
            approve(current)
            result = self.wait(lambda: client.result(held), lambda row: row["state"] == "completed")
            self.assertEqual(result["result"]["revision"], "edited")
            expected.append({"cwd": str(workspace.resolve()), "environment": environment,
                             "run_id": result["result"]["run_id"]})
            self.assertEqual(launches(), expected)

            reviewed = deepcopy(graph)
            reviewed["groups"] = {"launch": ["reviewed-launch"]}
            reviewed["dependencies"] = {"reviewed-launch": []}
            reviewed["workflow"]["body"]["steps"][0]["id"] = "reviewed-launch"
            reviewed["workflow"]["outputs"]["run_id"]["value"]["step"] = "reviewed-launch"

            def binding_review(job, revision, generation):
                return pending_review(job, revision, operation="runner.binding.invoke",
                                      invocation="reviewed-launch", generation=generation)

            def starts(job):
                return [event["data"] for event in client.events(job)["events"]
                        if event["kind"] == "ir" and event["data"]["event"] == "started"]

            for hold in (False, True):
                with self.subTest(hold=hold):
                    key = "binding-held" if hold else "binding-edited"
                    job = client.submit(reviewed, inputs={"directory": str(workspace)}, key=key)["job"]["id"]
                    first = binding_review(job, 1, 0)
                    self.assertEqual(starts(job), [])
                    if hold:
                        self.assertTrue(client.hold(job)["held"])
                        superseded(first)
                        time.sleep(1.2)
                        self.assertEqual(starts(job), [])
                        self.assertEqual(launches(), expected)
                        client.release(job)
                        events = client.events(job)["events"]
                        revision = 1
                        generation = max(event["sequence"] for event in events if event["kind"] == "dispatch_held")
                    else:
                        updated = deepcopy(reviewed)
                        updated["workflow"]["outputs"]["revision"] = {
                            "type": {"kind": "string"}, "value": {"kind": "literal", "value": "edited"},
                        }
                        self.assertEqual(client.amend(job, updated, key="edit", expected_revision=1)["revision"], 2)
                        superseded(first)
                        revision, generation = 2, 0
                    current = binding_review(job, revision, generation)
                    self.assertNotEqual(current["approval_id"], first["approval_id"])
                    self.assertEqual(starts(job), [])
                    approve(current)
                    approve(pending_review(job, revision, invocation="reviewed-launch", generation=generation))
                    result = self.wait(lambda: client.result(job), lambda row: row["state"] == "completed")
                    if not hold:
                        self.assertEqual(result["result"]["revision"], "edited")
                    claimed = [event["data"] for event in client.events(job)["events"]
                               if event["kind"] == "binding_dispatch_claimed"]
                    self.assertEqual(claimed, [{"invocation_id": "reviewed-launch", "plan_revision": revision,
                                                "dispatch_generation": generation}])
                    expected.append({"cwd": str(workspace.resolve()), "environment": environment,
                                     "run_id": result["result"]["run_id"]})
                    self.assertEqual(launches(), expected)

            before = submit("cancel-before-placement", None)
            pending_review(before)
            client.cancel(before)
            cancelled = self.wait(lambda: client.result(before), lambda row: row["state"] == "cancelled")
            self.assertFalse(cancelled["error"].get("cleanup_errors"))
            self.assertEqual(launches(), expected)

            project = env["RUNNER_SENTINEL_PROJECT"]
            actor = env["RUNNER_SENTINEL_ACTOR"]
            policy.set_daily_token_budget(project, 100)
            policy.set_usage_admission(project, "tokens", "enforce")
            meter = policy.issue_credential(project, "placement-meter", "meter")
            for boundary, plan in (("placement", workflow), ("binding", reviewed),
                                   ("deadline", workflow), ("interrupted", graph), ("uncertain", workflow)):
                with self.subTest(boundary=boundary):
                    key = f"limit-during-{boundary}"
                    if boundary == "deadline":
                        policy.set_run_deadline(project, 8)
                    elif boundary in ("interrupted", "uncertain"):
                        policy.set_run_deadline(project, 60)
                    submission = {"key": key, "workflow": plan, "inputs": {"directory": None}, "metadata": {}}
                    prepared = client.request("prepare_workflow_budget_metering", submission=submission)
                    decision = policy.evaluate({
                        "schema_version": 1, "project_id": project, "actor_id": actor,
                        "operation": "job.run", "resource_id": key, "usage_estimate": {"tokens": 10},
                    }, evaluation_key=key, start_timeout_seconds=60)
                    self.assertTrue(decision["started"], decision)
                    decision_id = decision["decision_id"]
                    budget = {
                        "owner": "conductor",
                        "metering": {"home": prepared["home"], "submission_digest": prepared["submission_digest"],
                                     "decision_id": decision_id},
                        "dispatch_budget_authority": digest([env["RUNNER_SENTINEL_URL"], project, actor]).removeprefix("sha256:"),
                    }
                    if boundary in ("deadline", "interrupted", "uncertain"):
                        budget["wall_deadline_at"] = policy.get_run(decision_id)["wall_deadline_at"]
                    job = client.request("submit_with_budget", submission=submission, budget=budget)["job"]["id"]
                    if boundary == "interrupted":
                        review = pending_review(job, 1)
                        (root / "delay-launch-reply").touch()
                        approve(review)
                        accepted = root / "accepted-run"
                        self.wait(accepted.exists, bool)
                        client.cancel(job)
                        result = self.wait(lambda: client.result(job), lambda row: row["state"] == "uncertain")
                        self.assertEqual(result["error"]["code"], "cancelled")
                        interrupted, = result["error"]["cleanup_errors"]
                        self.assertEqual(interrupted["code"], "effect_uncertain")
                        self.assertEqual(interrupted["invocation_id"], "launch")
                        self.assertEqual(client.plan(job)["operations"]["launch"], "uncertain")
                        self.assertEqual(policy.get_run(decision_id)["status"], "running")
                        replay = client.request("submit_with_budget", submission=submission, budget=budget)
                        self.assertEqual(replay["job"]["id"], job)
                        self.assertEqual(replay["job"]["state"], "uncertain")
                        expected.append({"cwd": str(root.resolve()), "environment": environment,
                                         "run_id": accepted.read_text(encoding="utf-8")})
                        self.assertEqual(launches(), expected)
                        continue
                    review = binding_review(job, 1, 0) if boundary == "binding" else pending_review(job)
                    if boundary == "uncertain":
                        (root / "lose-launch-reply").touch()
                        approve(review)
                        result = self.wait(lambda: client.result(job), lambda row: row["state"] == "uncertain")
                        error = result["error"]
                        self.assertEqual(error["code"], "LaunchError", error)
                        self.assertEqual(error["details"]["effect_certainty"], "unknown")
                        run = error["details"]["run_id"]
                        self.assertEqual(manager.state()["runs"][run]["status"], "uncertain")
                        self.assertEqual(policy.get_run(decision_id)["status"], "running")
                        replay = client.request("submit_with_budget", submission=submission, budget=budget)
                        self.assertEqual(replay["job"]["id"], job)
                        self.assertEqual(replay["job"]["state"], "uncertain")
                        self.assertEqual(launches(), [*expected, {
                            "cwd": str(root.resolve()), "environment": environment, "run_id": run,
                        }])
                        continue
                    if boundary != "deadline":
                        policy.record_token_usage({
                            "schema_version": 1, "receipt_id": key, "decision_id": decision_id,
                            "input_tokens": 11, "output_tokens": 0,
                        }, credential_id=meter["id"])
                        approve(review)
                    result = self.wait(lambda: client.result(job), lambda row: row["state"] == "failed")
                    if boundary == "deadline":
                        self.assertEqual(result["error"]["code"], "run_deadline_exceeded")
                        self.assertEqual(policy.get_approval(review["approval_id"])["status"], "expired")
                        self.assertNotIn("policy_sdk_placement_authorized",
                                         [event["kind"] for event in client.events(job)["events"]])
                    else:
                        self.assertEqual(result["error"]["code"], "budget_dispatch_blocked")
                        self.assertEqual(result["error"]["details"], {
                            "decision_id": decision_id, "reason": "workflow_token_budget_changed",
                        })
                    if boundary == "binding":
                        self.assertEqual(starts(job), [])
                        self.assertNotIn("binding_dispatch_claimed",
                                         [event["kind"] for event in client.events(job)["events"]])
                    self.assertEqual(launches(), expected)
                    self.assertFalse(manager.state()["runs"])
        finally:
            try:
                if runner.poll() is None:
                    runner.terminate()
                    runner.wait(timeout=12)
            finally:
                if daemon is not None:
                    stop_daemon()

    def wait(self, read, ready):
        deadline = time.monotonic() + 15
        while True:
            value = read()
            if ready(value):
                return value
            if time.monotonic() >= deadline:
                self.fail(f"Timed out awaiting SDK placement state. Last response {value!r}")
            time.sleep(.05)
