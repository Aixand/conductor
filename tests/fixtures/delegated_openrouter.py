"""Local OpenRouter-shaped endpoint for isolated delegation workers."""

from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
import time
from threading import Thread


def serve(root, env):
    credential = root / "fixture-openrouter-key"
    credential.write_text("disposable-funded-key")
    shared_wait = (root / "funded-scenario").read_text(encoding="ascii") == "funded OpenRouter shared workflow wait"
    requests = []

    def depleted(bucket):
        # Change the reading only after delivery has passed the owner's final
        # preflight and the listener has recorded a pending model request.
        trigger = root / "deplete-before-request"
        journal = root / "orchestration" / "delegation-openrouter" / "usage.sqlite3"
        if not trigger.exists() or trigger.read_text(encoding="ascii") != bucket or not journal.exists():
            return False
        with closing(sqlite3.connect(journal)) as db:
            return bool(db.execute("SELECT 1 FROM openrouter_token_requests WHERE state='pending'").fetchone())

    class Model(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def authorized(self):
            bearer = self.headers.get("Authorization")
            return bearer == "Bearer disposable-funded-key" or shared_wait and bearer == "Bearer disposable-workflow-key"

        def do_GET(self):
            if not self.authorized():
                self.send_error(403)
                return
            if self.path == "/api/v1/credits":
                if depleted("unavailable-credits"):
                    self.send_error(503)
                    return
                balance = root / "remaining-router-credits"
                remaining = float(balance.read_text(encoding="ascii")) if balance.exists() else 3
                if depleted("credits"):
                    remaining = 0
                with (root / "funded-credit-reads").open("a", encoding="ascii") as stream:
                    print(remaining, file=stream)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(dict(data=dict(total_credits=5, total_usage=5 - remaining))).encode())
                return
            if self.path != "/api/v1/key":
                self.send_error(403)
                return
            if depleted("unavailable-key"):
                self.send_error(503)
                return
            with (root / "funded-quota-reads").open("a", encoding="ascii") as stream:
                print("read", file=stream)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            balance = root / "remaining-router-balance"
            remaining = int(balance.read_text(encoding="ascii")) if balance.exists() else 2
            if depleted("key"):
                remaining = 0
            self.wfile.write(json.dumps(dict(data=dict(limit=5, limit_remaining=remaining))).encode())

        def do_POST(self):
            if self.path != "/api/v1/chat/completions" or not self.authorized():
                self.send_error(403)
                return
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            tools = [item["function"]["name"] for item in body.get("tools", [])]
            report = next((name for name in tools if name.endswith("submit_task_result")), None)
            submit = report and not any(message["role"] == "tool" for message in body["messages"])
            scenario = (root / "funded-scenario").read_text(encoding="ascii")
            queued = scenario.startswith("funded OpenRouter queued ") or scenario == "funded OpenRouter direct queue"
            steering = scenario.startswith("funded OpenRouter steering")
            if ((queued or steering or scenario.startswith("funded OpenRouter command ") or scenario in ("funded OpenRouter follow-up", "funded OpenRouter credit follow-up",
                             "funded OpenRouter follow-up refusal", "funded OpenRouter follow-up depleted credits",
                             "funded OpenRouter follow-up unavailable credits", "funded OpenRouter follow-up workflow wait",
                             "funded OpenRouter provider follow-up"))
                    and "Submit the final funded report now" not in json.dumps(body["messages"])):
                submit = False
            trigger = "Submit the funded report" if scenario.endswith("initial prompt") else "Wait for my next instruction"
            waiting = steering and trigger in json.dumps(body["messages"])
            if waiting:
                (root / "steering-ready").touch()
                count = json.dumps(body["messages"]).count("Submit the final funded report now")
                if count:
                    (root / "steering-observed").write_text(str(count), encoding="ascii")
            if queued or waiting:
                deadline = time.monotonic() + 45
                while not (root / "release-delegated-turns").exists() and time.monotonic() < deadline:
                    time.sleep(.05)
            workflow = body.get("session_id") == "retry-stage"
            if shared_wait and workflow != (self.headers["Authorization"] == "Bearer disposable-workflow-key"):
                self.send_error(403)
                return
            if (workflow or scenario in ("funded OpenRouter provider refusal", "funded OpenRouter provider rate limit")
                    or scenario == "funded OpenRouter second refusal" and requests
                    or scenario in ("funded OpenRouter provider follow-up", "funded OpenRouter queued refusal")
                    and "Submit the final funded report now" in json.dumps(body["messages"])):
                status = 429 if workflow or scenario.endswith(("rate limit", "queued refusal")) else 402
                with (root / "funded-refusals").open("a", encoding="ascii") as stream:
                    print(status, file=stream)
                raw = json.dumps(dict(error=dict(code=status, message="private fixture refusal"))).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                retry = "12" if scenario.endswith("provider refusal") else "120"
                sibling = root / "sibling-retry-seconds"
                if scenario.endswith("provider refusal") and sibling.exists():
                    retry = str(int(sibling.read_text(encoding="ascii")))
                self.send_header("Retry-After", retry)
                self.end_headers()
                self.wfile.write(raw)
                return
            generation = "gen-funded-" + str(len(requests))
            requests.append(generation)
            if scenario == "funded OpenRouter pool floor":
                # Above the worker's $1 floor but below the pool's $2 floor.
                (root / "remaining-router-credits").write_text("1.5", encoding="ascii")
            if scenario in ("funded OpenRouter depleted credits", "funded OpenRouter completion floor"):
                remaining = "0.5" if scenario.endswith("floor") else "0"
                (root / "remaining-router-credits").write_text(remaining, encoding="ascii")
            with (root / "openrouter-generations").open("a", encoding="ascii") as stream:
                print(json.dumps(dict(generation=generation, tools=tools, session=body["session_id"])), file=stream)
            delta = dict(role="assistant", content="Offline task delivered")
            if scenario == "funded OpenRouter restricted question" and len(requests) == 1:
                submit = True
                args = dict(questions=[dict(header="Fixture", question="Proceed?",
                    options=[dict(label=value, description=value) for value in ("Yes", "No")])])
                delta = dict(role="assistant", tool_calls=[dict(index=0, id="call_question", type="function",
                             function=dict(name="question", arguments=json.dumps(args)))])
            elif submit:
                args = dict(operation_id="funded-result", report="Offline task delivered", outcome="completed")
                delta = dict(role="assistant", tool_calls=[dict(index=0, id="call_report", type="function",
                             function=dict(name=report, arguments=json.dumps(args)))])
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("X-Generation-Id", generation)
            self.end_headers()
            for chunk, finish in ((delta, None), ({}, "tool_calls" if submit else "stop")):
                row = dict(id=generation, object="chat.completion.chunk", created=1, model=body["model"],
                           choices=[dict(index=0, delta=chunk, finish_reason=finish)])
                self.wfile.write(b"data: " + json.dumps(row).encode() + b"\n\n")
            row["choices"] = []
            if scenario != "funded OpenRouter missing usage":
                inputs = 38 if scenario == "funded OpenRouter exhausted" else 7
                row["usage"] = dict(prompt_tokens=inputs, completion_tokens=3, total_tokens=inputs + 3)
            self.wfile.write(b"data: " + json.dumps(row).encode() + b"\n\ndata: [DONE]\n\n")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    Thread(target=server.serve_forever, daemon=True).start()
    env.update(SUITE_DELEGATION_OPENROUTER_ORIGIN=f"http://127.0.0.1:{server.server_port}",
               SUITE_DELEGATION_OPENROUTER_ACCOUNT_ID="fixture-billing",
               SUITE_DELEGATION_OPENROUTER_TOKEN_FILE=str(credential))
    (root / "workflow-origin").write_text(env["SUITE_DELEGATION_OPENROUTER_ORIGIN"], encoding="ascii")


def enroll_pool(root, *, floor):
    from sentinel import Sentinel
    from sentinel.openrouter_capture import capture_route_key

    origin = (root / "workflow-origin").read_text(encoding="ascii")
    worker = (root / "fixture-openrouter-key").read_text(encoding="ascii")
    workflow = "disposable-workflow-key"
    (root / "fixture-workflow-key").write_text(workflow, encoding="ascii")
    routes = [capture_route_key(key, origin, "fixture-billing") for key in (worker, workflow)]
    Sentinel(root / "sentinel.sqlite3").set_provider_pool_starts(
        "fixture-project", pool="fixture-billing", routes=routes, window_seconds=60, max_starts=5,
        capture=dict(share_retries=True, minimum_account_microusd=2_000_000 if floor else None),
        reason="The workflow and worker use different keys on one billing account.",
    )


def reject_workflow(root, sentinel_url, meter_token, *, worker_wait):
    """Exercise a workflow refusal or a prior worker's wait through a separate journal."""
    from http.client import HTTPConnection
    from importlib.resources import files

    from sentinel import Sentinel
    from sentinel.openrouter_capture import Capture, CaptureServer, capture_route_key

    db = Sentinel(root / "sentinel.sqlite3")
    project, account = "fixture-project", "fixture-billing"
    origin = (root / "workflow-origin").read_text(encoding="ascii")
    credential = root / "fixture-workflow-key"
    if not credential.exists():
        credential = root / "fixture-openrouter-key"
    key = credential.read_text(encoding="ascii")
    route = capture_route_key(key, origin, account)
    policy = json.loads(files("sentinel").joinpath("examples/openrouter-completion-quota.json").read_text())
    policy["scope"]["id"] = project
    draft = db.save_draft(policy)
    db.publish(policy["id"], expected_generation=draft["draft_generation"])
    db.configure_provider_cost_meter(project, "fixture-meter", "openrouter", account,
                                    enabled=True, reason="Meter the sibling workflow.")
    job = dict(schema_version=1, operation="job.run", project_id=project, actor_id="fixture-actor",
               resource_id="retry-job", usage_estimate=dict(tokens=1),
               context=dict(conductor_operation="workflow.submit", conductor_scope="workspace:retry",
                            runner_budget_home="fixture-runner"))
    run = db.evaluate(job, evaluation_key="retry-job", start_timeout_seconds=30)
    if run["effect"] != "ALLOW":
        raise RuntimeError(run["reason"])
    source = dict(schema_version=1, decision_id=run["decision_id"], source_id="retry-stage",
                  home="fixture-runner", job_id="retry-job", provider="openrouter", account_id=account)
    capture = Capture(source, root / "workflow.sqlite3", billing_period=None, provider_url=origin,
                      provider_token=key, sentinel_url=sentinel_url, meter_token=meter_token)
    with CaptureServer(0, capture, "fixture-client") as server:
        server.tokens = None
        server.quota_target = (route, "openrouter/openai/gpt-4o-mini#fast", 60, credential)
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
        thread.start()
        try:
            with closing(HTTPConnection("127.0.0.1", server.server_port, timeout=10)) as connection:
                connection.request("POST", "/api/v1/chat/completions",
                                   json.dumps(dict(model="openai/gpt-4o-mini", messages=[])),
                                   {"Authorization": "Bearer fixture-client", "Content-Type": "application/json"})
                with connection.getresponse() as response:
                    body = json.load(response)
                    expected = "openrouter_completion_pending" if worker_wait else 429
                    if response.status != 429 or body["error"]["code"] != expected:
                        raise RuntimeError(body)
        finally:
            server.shutdown()
            thread.join(5)


if __name__ == "__main__":
    from pathlib import Path
    import sys

    directory, mode = Path(sys.argv[1]), sys.argv[3]
    if mode in ("pool-floor", "pool-workflow"):
        enroll_pool(directory, floor=mode == "pool-floor")
    if mode != "pool-floor":
        reject_workflow(directory, sys.argv[2], sys.stdin.read(), worker_wait=mode == "worker")
