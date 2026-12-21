import { execFile } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test, vi } from "vitest";
import {
  reviseWorkflowBudgetReview,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const irCli = process.env.CONDUCTOR_IR_CLI;
const sdkCli = process.env.CONDUCTOR_IR_SDK_CLI;
const run = promisify(execFile);
const examples = fileURLToPath(
  new URL("../workflow/ir/examples", import.meta.url),
);

test.skipIf(!irCli || !sentinelPython)(
  "admits, resumes and settles a standalone IR workflow against a real Sentinel budget",
  async () => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure the IR executable and Sentinel interpreter.");
    const root = await mkdtemp(join(tmpdir(), "ir-budget-"));
    const sentinel = await startSentinel(root, 10, {
      jobLimit: 1,
      tokenEstimateRequired: true,
    });
    let loseStart = true;
    let loseSettlement = true;
    let started: string | undefined;
    let originalEvaluation: Record<string, unknown> | undefined;
    const events: { kind: string; decision_id: string }[] = [];
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        const upstream = await fetch(
          new URL(incoming.url ?? "/", sentinel.url),
          {
            method: incoming.method,
            headers: {
              authorization: String(incoming.headers.authorization),
              "content-type": "application/json",
            },
            ...(body ? { body } : {}),
          },
        );
        const payload = await upstream.text();
        if (incoming.url === "/v1/evaluate") {
          originalEvaluation ??= JSON.parse(body);
          const decision = JSON.parse(payload);
          if (decision.started && loseStart) {
            started = decision.decision_id;
            loseStart = false;
            outgoing.destroy();
            return;
          }
        }
        if (incoming.url === "/v1/events" && upstream.ok) {
          const event = JSON.parse(body) as (typeof events)[number];
          events.push(event);
          if (event.kind === "succeeded" && loseSettlement) {
            loseSettlement = false;
            outgoing.destroy();
            return;
          }
        }
        outgoing
          .writeHead(upstream.status, { "content-type": "application/json" })
          .end(payload);
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    try {
      const origin = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
      const env = {
        ...process.env,
        AIXAND_IR_SENTINEL_ROOT_BUDGETS: "1",
        AIXAND_IR_SENTINEL_URL: origin,
        AIXAND_IR_SENTINEL_TOKEN: sentinel.client,
        AIXAND_IR_SENTINEL_PROJECT: "fixture-project",
        AIXAND_IR_SENTINEL_ACTOR: "fixture-actor",
        AIXAND_IR_SENTINEL_SCOPE: "workspace:review-standalone-budget",
        AIXAND_IR_SENTINEL_USAGE_ESTIMATE: '{"tokens":4}',
      };
      const state = join(root, "reviewed.jsonl");
      const workflow = join(examples, "verifier.json");
      const inputs = join(examples, "verifier-inputs.json");
      const command = (journal: string, input = inputs) => [
        "run",
        workflow,
        "--inputs",
        input,
        "--state",
        journal,
      ];
      const journal = async (path: string) =>
        (await readFile(path, "utf8"))
          .trim()
          .split("\n")
          .map(
            (row) => JSON.parse(row) as { kind: string; decision_id?: string },
          );
      const operator = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const inspect = async (id: string) => {
        const response = await fetch(`${sentinel.url}/v1/runs/${id}`, {
          headers: { authorization: `Bearer ${sentinel.client}` },
        });
        expect(response.status).toBe(200);
        return response.json();
      };
      const failure = async (
        args: string[],
        overrides: Record<string, string> = {},
      ) => {
        try {
          await run(irCli, args, {
            env: { ...env, ...overrides },
            timeout: 6_000,
          });
        } catch (error) {
          expect(error).toMatchObject({ code: 1, stdout: "" });
          return JSON.parse((error as { stderr: string }).stderr);
        }
        throw new Error("Expected the standalone workflow to fail.");
      };
      const pending = await failure(command(state));
      expect(pending).toMatchObject({
        code: "policy_approval_required",
        details: { operation: "job.run", approval_id: expect.any(String) },
      });
      expect((await journal(state)).map(({ kind }) => kind)).toEqual([
        "header",
        "budget_approval",
      ]);
      const changed = join(root, "different-inputs.json");
      await writeFile(
        changed,
        JSON.stringify({ title: "Different", body: "A workflow." }),
      );
      await expect(
        failure([...command(state, changed), "--resume"]),
      ).resolves.toMatchObject({ code: "journal_changed" });
      await expect(
        failure([...command(state), "--resume"], {
          AIXAND_IR_SENTINEL_ROOT_BUDGETS: "0",
        }),
      ).resolves.toMatchObject({ code: "journal_changed" });
      const resume = [...command(state), "--resume"];
      expect(await failure(resume)).toMatchObject({ details: pending.details });
      await reviseWorkflowBudgetReview(root, "review-standalone-root");
      expect(originalEvaluation).toMatchObject({ request: expect.any(Object) });
      const refresh = await fetch(`${sentinel.url}/v1/evaluate`, {
        method: "POST",
        headers: { ...operator, authorization: `Bearer ${sentinel.client}` },
        body: JSON.stringify({
          ...originalEvaluation,
          evaluation_key: "refresh-standalone-review-outside-the-journal",
          approval_id: pending.details.approval_id,
        }),
      });
      expect(refresh.status).toBe(200);
      const refreshed = await refresh.json();
      const replacement = await failure(resume);
      expect(replacement).toMatchObject({
        code: "policy_approval_required",
        details: { operation: "job.run", approval_id: refreshed.approval_id },
      });
      expect(replacement.details.approval_id).not.toBe(
        pending.details.approval_id,
      );
      expect(await failure(resume)).toMatchObject({
        details: replacement.details,
      });
      const approval = await fetch(
        `${sentinel.url}/v1/approvals/${replacement.details.approval_id}/review`,
        {
          method: "POST",
          headers: operator,
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(approval.status).toBe(200);

      await expect(
        failure([...command(state), "--resume"]),
      ).resolves.toMatchObject({ code: "policy_unavailable" });
      expect(started).toEqual(expect.any(String));
      const decisionId = String(started);
      expect(await inspect(decisionId)).toMatchObject({
        status: "running",
        last_sequence: 1,
      });
      expect((await journal(state)).map(({ kind }) => kind)).toEqual([
        "header",
        "budget_approval",
        "budget_approval",
      ]);
      const normal = {
        AIXAND_IR_SENTINEL_SCOPE: "workspace:standalone-budget",
      };
      await expect(
        failure(command(join(root, "competing.jsonl")), normal),
      ).resolves.toMatchObject({
        code: "policy_denied",
        details: { reason: "budget_concurrency_exhausted" },
      });

      await expect(
        failure([...command(state), "--resume"]),
      ).resolves.toMatchObject({ code: "policy_unavailable" });
      const records = await journal(state);
      expect(
        records.filter(({ kind }) => kind === "budget_started"),
      ).toMatchObject([{ decision_id: decisionId }]);
      expect(records.filter(({ kind }) => kind === "started")).toHaveLength(1);
      expect(records.at(-1)).toMatchObject({ kind: "completed" });
      expect(await inspect(decisionId)).toMatchObject({
        status: "succeeded",
        last_sequence: 3,
      });
      const recovered = await run(irCli, [...command(state), "--resume"], {
        env,
        timeout: 6_000,
      });
      expect(JSON.parse(recovered.stdout)).toMatchObject({
        result: { passed: true },
      });
      expect(
        (await journal(state)).filter(({ kind }) => kind === "started"),
      ).toHaveLength(1);
      expect(
        events
          .filter((event) => event.decision_id === decisionId)
          .map(({ kind }) => kind),
      ).toEqual(["heartbeat", "succeeded"]);

      const rateCommand = (action: "set" | "remove") =>
        run(sentinelPython, [
          "-m",
          "sentinel.cli",
          "--db",
          join(root, "sentinel.sqlite3"),
          "budget",
          "starts",
          action,
          "fixture-project",
          "route",
          "--target",
          "standalone-ir",
          "--window-seconds",
          "60",
          ...(action === "set" ? ["--max-starts", "1"] : []),
        ]);
      await rateCommand("set");
      const throttled = join(root, "throttled.jsonl");
      await expect(failure(command(throttled), normal)).resolves.toMatchObject({
        code: "policy_denied",
        details: { reason: "budget_start_rate_exhausted" },
      });
      expect((await journal(throttled)).map(({ kind }) => kind)).toEqual([
        "header",
      ]);
      await rateCommand("remove");

      const missing = join(root, "missing-inputs.json");
      const failed = join(root, "failed.jsonl");
      await writeFile(missing, "{}");
      const invalid = await failure(command(failed, missing), normal);
      expect(invalid).toMatchObject({ code: "missing_input" });
      expect(await inspect(invalid.details.run_decision_id)).toMatchObject({
        status: "failed",
      });
      await expect(
        failure([...command(failed, missing), "--resume"], normal),
      ).resolves.toEqual(invalid);
      expect((await journal(failed)).map(({ kind }) => kind)).toEqual([
        "header",
        "budget_started",
        "budget_failed",
        "budget_settled",
      ]);

      const reconciled = join(root, "reconciled.jsonl");
      loseStart = true;
      started = undefined;
      await expect(failure(command(reconciled), normal)).resolves.toMatchObject(
        { code: "policy_unavailable" },
      );
      expect(started).toEqual(expect.any(String));
      await run(sentinelPython, [
        "-c",
        "from sentinel import Sentinel; import sys; Sentinel(sys.argv[1]).reconcile_job(sys.argv[2], operator_id='fixture-operator', reason='Confirmed that dispatch did not start')",
        join(root, "sentinel.sqlite3"),
        String(started),
      ]);
      await expect(
        failure([...command(reconciled), "--resume"], normal),
      ).resolves.toMatchObject({
        code: "budget_closed",
        details: { run_decision_id: started },
      });
      expect((await journal(reconciled)).map(({ kind }) => kind)).toEqual([
        "header",
        "budget_started",
      ]);
    } finally {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  25_000,
);

test.skipIf(!irCli || !sentinelPython).each([false, true])(
  "resumes the same standalone execution after a pending budget queue grants capacity (credential rotation=%s)",
  async (rotate) => {
    if (!irCli) throw new Error("Configure the IR executable.");
    const root = await mkdtemp(join(tmpdir(), "ir-pending-budget-"));
    const marker = join(root, "rotate");
    const sentinel = await startSentinel(root, undefined, {
      clock: rotate
        ? {
            before: "2031-01-01T12:00:00Z",
            after: "2031-01-01T12:00:01Z",
            marker,
            rotateClient: true,
          }
        : undefined,
      jobQueue: { limit: 1, timeout: 30 },
    });
    try {
      const headers = {
        authorization: `Bearer ${sentinel.client}`,
        "content-type": "application/json",
      };
      const held = await fetch(`${sentinel.url}/v1/evaluate`, {
        method: "POST",
        headers,
        body: JSON.stringify({
          evaluation_key: "hold-budget",
          start_timeout_seconds: 30,
          request: {
            schema_version: 1,
            operation: "job.run",
            resource_id: "hold-budget",
            context: { conductor_operation: "workflow.submit" },
          },
        }),
      });
      const reservation = (await held.json()) as {
        started: boolean;
        decision_id: string;
      };
      expect(reservation.started).toBe(true);
      const path = join(root, "queued.jsonl");
      const args = [
        "run",
        join(examples, "verifier.json"),
        "--inputs",
        join(examples, "verifier-inputs.json"),
        "--state",
        path,
      ];
      const env = {
        ...process.env,
        AIXAND_IR_SENTINEL_ROOT_BUDGETS: "1",
        AIXAND_IR_SENTINEL_URL: sentinel.url,
        AIXAND_IR_SENTINEL_TOKEN: sentinel.client,
        AIXAND_IR_SENTINEL_PROJECT: "fixture-project",
        AIXAND_IR_SENTINEL_ACTOR: "fixture-actor",
        AIXAND_IR_SENTINEL_SCOPE: "workspace:pending-budget-queue",
        ...(sentinel.nextClient && {
          AIXAND_IR_SENTINEL_NEXT_TOKEN: sentinel.nextClient,
        }),
      };
      await expect(run(irCli, args, { env })).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("budget_queue_waiting"),
      });
      expect(
        (await readFile(path, "utf8"))
          .trim()
          .split("\n")
          .map((record) => JSON.parse(record).kind),
      ).toEqual(["header", "budget_queued"]);
      if (rotate) {
        if (!sentinel.nextClient) throw new Error("Missing replacement");
        await writeFile(marker, "");
        headers.authorization = `Bearer ${sentinel.nextClient}`;
      }
      const settled = await fetch(`${sentinel.url}/v1/events`, {
        method: "POST",
        headers,
        body: JSON.stringify({
          schema_version: 1,
          decision_id: reservation.decision_id,
          event_id: "finish-budget-holder",
          kind: "succeeded",
          sequence: 2,
        }),
      });
      expect(settled.status).toBe(200);
      const resume = [...args, "--resume"];
      const outcome = await run(irCli, resume, { env });
      expect((await run(irCli, resume, { env })).stdout).toBe(outcome.stdout);
      const events = (await readFile(path, "utf8"))
        .trim()
        .split("\n")
        .map((record) => JSON.parse(record).kind);
      expect(events.filter((kind) => kind === "budget_started")).toHaveLength(
        1,
      );
      expect(events.filter((kind) => kind === "budget_settled")).toHaveLength(
        1,
      );
    } finally {
      await sentinel.close();
      await rm(root, { force: true, recursive: true });
    }
  },
  15_000,
);

test.skipIf(!irCli || !sentinelPython)(
  "resumes standalone IR after its estimate is attested",
  async () => {
    if (!irCli) throw new Error("Configure the IR executable.");
    const root = await mkdtemp(join(tmpdir(), "ir-estimate-evidence-"));
    const sentinel = await startSentinel(root, undefined, {
      estimateAgeSeconds: 30,
    });
    try {
      const state = join(root, "workflow.jsonl");
      const scope = "workspace:estimate-evidence";
      const args = [
        "run",
        join(examples, "verifier.json"),
        "--inputs",
        join(examples, "verifier-inputs.json"),
        "--state",
        state,
      ];
      const env = {
        ...process.env,
        AIXAND_IR_SENTINEL_ROOT_BUDGETS: "1",
        AIXAND_IR_SENTINEL_URL: sentinel.url,
        AIXAND_IR_SENTINEL_TOKEN: sentinel.client,
        AIXAND_IR_SENTINEL_PROJECT: "fixture-project",
        AIXAND_IR_SENTINEL_ACTOR: "fixture-actor",
        AIXAND_IR_SENTINEL_SCOPE: scope,
        AIXAND_IR_SENTINEL_USAGE_ESTIMATE: '{"tokens":7,"source":"plan"}',
      };
      const blocked = await run(irCli, args, { env }).then(
        () => {
          throw new Error("The workflow started without an attestation.");
        },
        (error: { stdout: string; stderr: string }) => error,
      );
      expect(blocked.stdout).toBe("");
      const { details } = JSON.parse(blocked.stderr);
      expect(details).toMatchObject({
        reason: "budget_estimate_unverified",
        estimate_subject: {
          source: "plan",
          consumer_actor_id: "fixture-actor",
          operation: "job.run",
          scope,
          owner_route: "standalone-ir",
          intent_digest: expect.any(String),
        },
      });
      const response = await fetch(
        `${sentinel.url}/v1/usage-estimates/attestations`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.meter}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            schema_version: 1,
            attestation_id: "ir-plan-1",
            ...details.estimate_subject,
            source_ref: "planner-1",
            observed_at: new Date(Date.now() - 40).toISOString(),
            estimate: { tokens: 7 },
          }),
        },
      );
      expect(response.status, await response.text()).toBe(200);
      const resume = [...args, "--resume"];
      const outcome = await run(irCli, resume, { env });
      expect((await run(irCli, resume, { env })).stdout).toBe(outcome.stdout);
      const events = (await readFile(state, "utf8"))
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line).kind);
      expect(events.filter((kind) => kind === "budget_started")).toHaveLength(
        1,
      );
      expect(events.filter((kind) => kind === "budget_settled")).toHaveLength(
        1,
      );
    } finally {
      await sentinel.close();
      await rm(root, { force: true, recursive: true });
    }
  },
  15_000,
);

test.skipIf(!sdkCli || !sentinelPython)(
  "heartbeats an occupied SDK host and recovers the same standalone budget after process loss",
  async () => {
    if (!sdkCli) throw new Error("Configure the SDK-enabled IR executable.");
    const root = await mkdtemp(join(tmpdir(), "ir-budget-sdk-"));
    const sentinel = await startSentinel(root, undefined, { jobLimit: 1 });
    try {
      await writeFile(
        join(root, "aixand.py"),
        `
from pathlib import Path
import time
root = Path(__file__).parent

class Connection:
    async def close(self, *, stop_agents):
        (root / "closed").write_text(str(stop_agents))

def connect(**kwargs):
    (root / "entered").touch()
    deadline = time.monotonic() + 20
    while not (root / "release").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("The SDK fixture was not released")
        time.sleep(0.05)
    return Connection()
`,
      );
      const config = join(root, "sdk.json");
      const state = join(root, "ir.jsonl");
      await writeFile(config, JSON.stringify({ python_paths: [root] }));
      const env = {
        ...process.env,
        PYTHONPATH: root,
        AIXAND_IR_SENTINEL_ROOT_BUDGETS: "1",
        AIXAND_IR_SENTINEL_URL: sentinel.url,
        AIXAND_IR_SENTINEL_TOKEN: sentinel.client,
        AIXAND_IR_SENTINEL_PROJECT: "fixture-project",
        AIXAND_IR_SENTINEL_ACTOR: "fixture-actor",
      };
      const args = [
        "run",
        join(examples, "verifier.json"),
        "--inputs",
        join(examples, "verifier-inputs.json"),
        "--sdk-config",
        config,
        "--state",
        state,
        "--stop-owned",
      ];
      const running = run(sdkCli, args, { env, timeout: 24_000 });
      void running.catch(() => undefined);
      const inspect = async (id: string) => {
        const response = await fetch(`${sentinel.url}/v1/runs/${id}`, {
          headers: { authorization: `Bearer ${sentinel.client}` },
        });
        expect(response.status).toBe(200);
        return response.json();
      };
      try {
        const decisionId = await vi.waitFor(
          async () => {
            await readFile(join(root, "entered"));
            const response = await fetch(`${sentinel.url}/v1/audit`, {
              headers: { authorization: `Bearer ${sentinel.operator}` },
            });
            expect(response.status).toBe(200);
            const records = (await response.json()) as {
              kind: string;
              payload: {
                request?: { operation: string };
                decision?: { started?: boolean; decision_id?: string };
              };
            }[];
            const receipt = records.find(
              ({ kind, payload }) =>
                kind === "decision" &&
                payload.request?.operation === "job.run" &&
                payload.decision?.started,
            );
            const id = receipt?.payload.decision?.decision_id;
            expect(id).toEqual(expect.any(String));
            return String(id);
          },
          { timeout: 5_000 },
        );
        await vi.waitFor(
          async () => {
            const live = await inspect(decisionId);
            expect(live.status).toBe("running");
            expect(live.last_sequence).toBeGreaterThanOrEqual(3);
          },
          { timeout: 13_000, interval: 200 },
        );
        await expect(
          run(sdkCli, [...args, "--resume"], { env, timeout: 4_000 }),
        ).rejects.toMatchObject({
          stderr: expect.stringContaining('"journal_busy"'),
        });
        expect(running.child.kill("SIGKILL")).toBe(true);
        await expect(running).rejects.toMatchObject({ signal: "SIGKILL" });
        expect(await inspect(decisionId)).toMatchObject({ status: "running" });
        await writeFile(join(root, "release"), "");
        const resumed = await run(sdkCli, [...args, "--resume"], {
          env,
          timeout: 6_000,
        });
        expect(JSON.parse(resumed.stdout)).toMatchObject({
          result: { passed: true },
        });
        expect(await readFile(join(root, "closed"), "utf8")).toBe("True");
        expect(await inspect(decisionId)).toMatchObject({
          status: "succeeded",
        });
        const retained = (await readFile(state, "utf8"))
          .trim()
          .split("\n")
          .map(
            (row) => JSON.parse(row) as { kind: string; decision_id?: string },
          );
        expect(
          retained.filter(({ kind }) => kind === "budget_started"),
        ).toMatchObject([{ decision_id: decisionId }]);
      } finally {
        await writeFile(join(root, "release"), "");
        await running.catch(() => undefined);
      }
    } finally {
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  28_000,
);
