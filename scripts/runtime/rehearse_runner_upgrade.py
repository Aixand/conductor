"""Exercise a predecessor and candidate on isolated copies of real Runner state."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import json
from pathlib import Path
import shutil
import socket
import socketserver
import sqlite3
import subprocess
import tempfile
from threading import Event, Thread
import time
from uuid import uuid4


EXAMPLES = Path(__file__).resolve().parents[2] / "workflow/runner/examples"


def request(endpoint, op, **args):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(30)
        client.connect(str(endpoint))
        client.sendall(json.dumps({"op": op, **args}).encode() + b"\n")
        with client.makefile("rb") as incoming:
            return json.loads(incoming.readline())


def call(endpoint, op, **args):
    response = request(endpoint, op, **args)
    assert response["ok"], response
    return response["data"]


def wait_for(probe):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(0.01)
    raise AssertionError("Timed out waiting for the expected Runner observation")


@contextmanager
def runner(binary, home, host):
    endpoint = home / "runner.sock"
    with tempfile.TemporaryFile() as log, subprocess.Popen(
        [binary, "--home", home, "serve", "--workers", "1", "--effect-host", host],
        stdout=log, stderr=log,
    ) as process:
        def ready():
            if process.poll() is not None:
                log.seek(0)
                raise RuntimeError(log.read().decode())
            try:
                return call(endpoint, "health")
            except (OSError, ValueError):
                return None

        try:
            wait_for(ready)
            yield process, endpoint
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise


class Host(socketserver.StreamRequestHandler):
    def handle(self):
        op = json.loads(self.rfile.readline())
        args = op["args"]
        match op["op"]:
            case "validate":
                data = {}
            case "start":
                identifier = (args["job_id"], args["step"]["id"])
                self.server.starts.append(identifier)
                data = {"state": "running", "chat_id": "chat-1", "turn_id": "turn-1"}
            case "inspect":
                identifier = (args["job_id"], args["step_id"])
                self.server.inspected.append(identifier)
                data = {"state": "running", "chat_id": "chat-1", "turn_id": "turn-1"}
                if self.server.complete.is_set():
                    data.update(state="completed", result={"report": "retained report"})
            case "ack_result":
                self.server.acknowledged.add((args["job_id"], args["step_id"]))
                data = {"acknowledged": True}
            case "publish":
                self.server.published.add(args["job_id"])
                data = {"message_id": 1, "inbox": "main"}
            case other:
                raise AssertionError(other)
        self.wfile.write(json.dumps({"ok": True, "data": data}).encode() + b"\n")


@contextmanager
def effect_host(path):
    with socketserver.UnixStreamServer(str(path), Host) as host:
        host.complete = Event()
        host.starts = []
        host.inspected = []
        host.acknowledged = set()
        host.published = set()
        loop = Thread(target=host.serve_forever)
        loop.start()
        try:
            yield host
        finally:
            host.shutdown()
            loop.join()


def submit(endpoint, key, workflow, inputs=None):
    return call(endpoint, "submit", submission={
        "key": key, "workflow": workflow, "inputs": inputs or {}, "metadata": {},
    })["job"]


def state(endpoint, job, expected):
    def probe():
        value = call(endpoint, "inspect", id=job["id"])
        return value if value["state"] == expected else None

    return wait_for(probe)


def assert_job_pin(endpoint, before, expected):
    after = state(endpoint, before, expected)
    for field in ("id", "sequence", "submission", "request_digest", "engine_digest", "created_at"):
        assert after[field] == before[field], (before["submission"]["key"], field)
    return after


def plan_pin(plan):
    return {field: plan[field] for field in ("id", "revision", "workflow", "authoring", "engine_digest")}


def backup(source, destination):
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as original:
        with closing(sqlite3.connect(destination)) as saved:
            original.backup(saved)
            assert saved.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert not saved.execute("PRAGMA foreign_key_check").fetchall()
            return {
                "schema": saved.execute("PRAGMA user_version").fetchone()[0],
                "jobs": dict(saved.execute("SELECT submission_key,state FROM jobs")),
                "checkpoints": dict(saved.execute("SELECT job_id,data FROM checkpoints")),
            }


def native(name, version=1):
    return {
        "format": "aixand.chat-workflow", "version": version, "name": name,
        "project_id": str(uuid4()), "origin_chat_id": str(uuid4()), "profile": "work",
        "steps": [{"id": "review", "title": "Review", "instruction": "Review saved work"}],
        "delivery_step": "review",
    }


def report(predecessor, candidate, root, host):
    host_path = root / "effects.sock"
    previous_home = root / "old"
    workflow = json.loads((EXAMPLES / "verify.json").read_text())
    inputs = json.loads((EXAMPLES / "inputs.json").read_text())
    opaque_recovery = json.loads(json.dumps(workflow))
    step = opaque_recovery["body"]["steps"][0]
    opaque_recovery["body"]["steps"] += [
        {**step, "id": f"work_{index}"} for index in range(500)
    ]

    with runner(predecessor, previous_home, host_path) as (process, endpoint):
        settled = state(endpoint, submit(endpoint, "settled", workflow, inputs), "completed")
        # Socket inspection can race a fully completed fast IR job. SQLite observes the claim.
        def attempt():
            with closing(sqlite3.connect(previous_home / "jobs.sqlite3")) as db:
                row = db.execute("SELECT payload FROM jobs WHERE submission_key='uncertain'").fetchone()
            if row is None:
                return None
            value = json.loads(row[0])
            assert value["state"] in ("queued", "running"), value["state"]
            return value if value["state"] == "running" else None
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(submit, endpoint, "uncertain", opaque_recovery, inputs)
            def probe():
                if pending.done():
                    pending.result()
                return attempt()
            interrupted = wait_for(probe)
            process.kill()
            process.wait()

    with runner(predecessor, previous_home, host_path) as (process, endpoint):
        uncertain = state(endpoint, interrupted, "uncertain")
        assert uncertain["attempt_id"] == interrupted["attempt_id"]
        old_health = call(endpoint, "health")
        active = submit(endpoint, "active", native("Active"))
        effect_id = (active["id"], "review")
        wait_for(lambda: effect_id in host.inspected)
        active = state(endpoint, active, "running")
        queued = submit(endpoint, "queued", workflow, inputs)
        held = submit(endpoint, "held", native("Held", 2))
        plan = call(endpoint, "hold", id=held["id"])
        assert plan["held"] and plan["revision"] == 1
        assert call(endpoint, "cancel_key", key="cancelled-before-admission") is None
        tracked = [settled, uncertain, active, queued, held]
        baseline = {job["id"]: call(endpoint, "events", id=job["id"])["events"] for job in tracked}
        plans = {job["id"]: plan_pin(call(endpoint, "plan", id=job["id"])) for job in tracked}
        # Crash a known active fixture, wait for process exit, then back up a quiesced database.
        process.kill()
        process.wait()

    saved = root / "backup.sqlite3"
    saved_state = backup(previous_home / "jobs.sqlite3", saved)
    assert saved_state["jobs"] == {
        "settled": "completed", "uncertain": "uncertain", "active": "running",
        "queued": "queued", "held": "queued",
    }
    checkpoint = json.loads(saved_state["checkpoints"][active["id"]])
    assert checkpoint["steps"]["review"]["chat_id"] == "chat-1"

    incompatible = root / "incompatible"
    incompatible.mkdir(mode=0o700)
    shutil.copyfile(saved, incompatible / "jobs.sqlite3")
    with runner(candidate, incompatible, root / "changed.sock") as (_, endpoint):
        assert call(endpoint, "health")["engine_digest"] != old_health["engine_digest"]
        assert assert_job_pin(endpoint, active, "blocked")["error"]["code"] == "engine_changed"
        assert call(endpoint, "plan", id=held["id"]) == plan
        call(endpoint, "release", id=held["id"])
        assert assert_job_pin(endpoint, held, "blocked")["error"]["code"] == "engine_changed"

    target = root / "candidate"
    target.mkdir(mode=0o700)
    shutil.copyfile(saved, target / "jobs.sqlite3")
    host.complete.set()
    with runner(candidate, target, host_path) as (_, endpoint):
        with closing(sqlite3.connect((target / "jobs.sqlite3").as_uri() + "?mode=ro", uri=True)) as database:
            candidate_schema = database.execute("PRAGMA user_version").fetchone()[0]
        assert candidate_schema >= saved_state["schema"]
        assert call(endpoint, "health")["engine_digest"] == old_health["engine_digest"]
        assert state(endpoint, settled, "completed") == settled
        assert state(endpoint, uncertain, "uncertain") == uncertain
        resumed = assert_job_pin(endpoint, active, "completed")
        assert resumed["attempt_id"] != active["attempt_id"]
        assert_job_pin(endpoint, queued, "completed")
        assert call(endpoint, "plan", id=held["id"]) == plan
        assert_job_pin(endpoint, held, "queued")
        assert host.starts == [effect_id]
        assert host.acknowledged == {effect_id}
        assert host.published == {active["id"]}
        for identifier, prefix in baseline.items():
            assert call(endpoint, "events", id=identifier)["events"][:len(prefix)] == prefix
            assert plan_pin(call(endpoint, "plan", id=identifier)) == plans[identifier]
        tombstone = request(endpoint, "submit", submission={"key": "cancelled-before-admission",
                                                            "workflow": workflow, "inputs": inputs})
        assert tombstone["error"]["code"] == "cancelled"

    rollback = root / "rollback"
    rollback.mkdir(mode=0o700)
    shutil.copyfile(saved, rollback / "jobs.sqlite3")
    with runner(predecessor, rollback, host_path) as (_, endpoint):
        assert state(endpoint, settled, "completed") == settled
        assert state(endpoint, uncertain, "uncertain") == uncertain
        assert call(endpoint, "plan", id=held["id"]) == plan
        assert_job_pin(endpoint, active, "completed")
        assert_job_pin(endpoint, queued, "completed")
        assert_job_pin(endpoint, held, "queued")
        assert host.starts == [effect_id]

    return {"verified": True, "schema": saved_state["schema"], "candidate_schema": candidate_schema, "states": saved_state["jobs"],
            "retained_effect": list(effect_id), "different_host_blocked": True,
            "event_prefixes_unchanged": True, "job_and_plan_pins_unchanged": True, "predecessor_restart": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--predecessor", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="wc-upgrade-") as directory:
        root = Path(directory)
        with effect_host(root / "effects.sock") as host:
            print(json.dumps(report(args.predecessor.resolve(), args.candidate.resolve(), root, host)))


if __name__ == "__main__":
    main()
