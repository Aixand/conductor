import { execFileSync } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import {
  requireDecisionId,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const operationsEntry = fileURLToPath(
  new URL(
    "../packages/orchestration/operation-management/dist/cli.js",
    import.meta.url,
  ),
);
const mcpEntry = fileURLToPath(
  new URL("../packages/mcps/dist/orchestration.js", import.meta.url),
);

it.skipIf(!sentinelPython).each([
  { label: "project", target: { kind: "concurrency" } },
  {
    label: "rolling actor window",
    target: {
      kind: "start_rate",
      scope: "actor",
      target: "fixture-actor",
      window_seconds: "60",
    },
  },
  {
    label: "principal job starts",
    target: {
      kind: "start_rate",
      scope: "principal",
      target: "staff-481",
      window_seconds: "60",
    },
  },
  {
    label: "principal job concurrency",
    target: {
      kind: "scoped_concurrency",
      scope: "principal",
      target: "staff-481",
    },
  },
  {
    label: "rolling provider actor window",
    target: {
      kind: "start_rate",
      scope: "provider_actor",
      target: "fixture-actor",
      window_seconds: "60",
    },
  },
  {
    label: "rolling provider principal window",
    target: {
      kind: "start_rate",
      scope: "provider_principal",
      target: "staff-481",
      window_seconds: "60",
    },
  },
  {
    label: "rolling provider pool window",
    target: {
      kind: "start_rate",
      scope: "provider_pool",
      target: "shared-openrouter",
      window_seconds: "60",
    },
  },
  { label: "revoked requester", target: { kind: "concurrency" } },
  { label: "rotated requester", target: { kind: "concurrency" } },
  { label: "rotated reviewer", target: { kind: "concurrency" } },
  { label: "expired service reviewer", target: { kind: "concurrency" } },
  {
    label: "actor",
    target: {
      kind: "scoped_concurrency",
      scope: "actor",
      target: "fixture-actor",
    },
  },
  {
    label: "workload",
    target: {
      kind: "scoped_concurrency",
      scope: "workload",
      target: "definition/workspace:fixture/report",
    },
  },
] as const)(
  "schedules an independently reviewed $label change without interrupting active work",
  async ({ target, label }) => {
    const python = sentinelPython;
    if (!python) throw new Error("Configure the Sentinel fixture interpreter.");
    const directory = await mkdtemp(join(tmpdir(), "reviewed-budget-"));
    const now = Date.now();
    const marker = join(directory, "advance-clock");
    const rotating =
      label === "rotated requester" || label === "rotated reviewer";
    const temporary = label === "expired service reviewer";
    const effectiveAt = new Date(
      now + (rotating || temporary ? 60_000 : 5_000),
    ).toISOString();
    const sentinel = await startSentinel(directory, undefined, {
      jobLimit: 2,
      clock: {
        before: new Date(now).toISOString(),
        after: effectiveAt,
        marker,
      },
    });
    const mcp = new Client({
      name: "reviewed-budget-fixture",
      version: "1.0.0",
    });
    const env = {
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      CONDUCTOR_SENTINEL_MODE: "enforce",
    };
    const operations = (command: string, body: object) =>
      JSON.parse(
        execFileSync(process.execPath, [operationsEntry, command], {
          env: { ...process.env, ...env },
          input: JSON.stringify(body),
          encoding: "utf8",
        }),
      );
    let jobToken: string | undefined;
    const request = async (
      path: string,
      body?: object,
      token = jobToken ?? env.CONDUCTOR_SENTINEL_TOKEN,
    ) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: body ? "POST" : "GET",
        headers: {
          authorization: `Bearer ${token}`,
          ...(body ? { "content-type": "application/json" } : {}),
        },
        body: body ? JSON.stringify(body) : undefined,
      });
      const result = await response.json();
      expect(response.ok, JSON.stringify(result)).toBe(true);
      return result;
    };
    const admit = (key: string) =>
      request("evaluate", {
        evaluation_key: key,
        start_timeout_seconds: 30,
        request: {
          schema_version: 1,
          operation: "job.run",
          resource_id: key,
          context: {
            conductor_operation: "workflow.submit",
            ...(jobToken
              ? { conductor_scope: "workspace", owner_route: "runner" }
              : {}),
            ...(target.kind === "scoped_concurrency" &&
            target.scope === "workload"
              ? {
                  definition: {
                    schema: "aixand.workflow-definition-ref/v1",
                    scope: "workspace:fixture",
                    definitionId: "report",
                    digest: "a".repeat(64),
                  },
                }
              : {}),
          },
        },
      });

    try {
      const registeredJob = execFileSync(python, [
        "-c",
        `
import json
import sys
from sentinel import Sentinel

sentinel = Sentinel(sys.argv[1])
target = json.loads(sys.argv[2])
kind = target["kind"]
if target.get("scope") == "principal":
    sentinel.register_service({
        "schema_version": 1, "project_id": "fixture-project", "actor_id": "job-owner",
        "service_id": "job-owner", "role": "client", "principal": {"id": target["target"], "kind": "human"},
        "api_operations": ["evaluate", "ingestEvent", "showRun"],
        "owners": [dict(scope="workspace", route="runner", operations=["job.run"])],
    }, operator_id="admin")
    print(sentinel.issue_credential("fixture-project", "job-owner", "client", service_id="job-owner")["token"])
conditions = [{"field": "context.target_kind", "op": "eq", "value": kind}]
if kind == "start_rate":
    for operation in ("mcp.invoke", "mcp.disclose"):
        tool_policy = sentinel.save_draft(dict(
            schema_version=1, id=operation, operation=operation, scope=dict(type="project", id="fixture-project"),
            rules=[dict(id="actor-only", effect="ALLOW", reason="Allow actor window reads and proposals.",
                        guard=dict(field="context.mcp_budget.kind", op="exists"),
                        when={"all": [dict(field="context.mcp_budget.kind", op="eq", value="start_rate"),
                                      dict(field="context.mcp_budget.scope", op="eq", value=target["scope"])]}),
                   dict(id="follow-up", effect="ALLOW", reason="Allow scheduling and inspection.",
                        when=dict(field="resource_id", op="in",
                                  value=["schedule_budget_adjustment", "inspect_budget_adjustment"]))],
        ))
        sentinel.publish(operation, expected_generation=tool_policy["draft_generation"])
    if target["scope"] == "provider_actor":
        for identity, limit in ((None, 8), ("fixture-actor", 2)):
            sentinel.set_provider_actor_starts("fixture-project", actor=identity, window_seconds=60,
                                               max_starts=limit, reason="Initial provider starts.")
    elif target["scope"] == "provider_principal":
        for identity, limit in ((None, 8), (target["target"], 2)):
            sentinel.set_provider_principal_starts("fixture-project", principal=identity, window_seconds=60,
                                                   max_starts=limit, reason="Share starts across client aliases.")
    elif target["scope"] == "provider_pool":
        sentinel.set_provider_pool_starts("fixture-project", pool=target["target"], window_seconds=60,
            max_starts=2, routes=["capture-openrouter:" + "a"*64, "capture-openrouter:" + "b"*64],
            reason="Apply the account owner's shared start allowance.")
    else:
        sentinel.set_start_rate("fixture-project", target["scope"], 60, 8)
        sentinel.set_start_rate("fixture-project", target["scope"], 60, 2, target=target["target"])
    conditions.extend([
        {"field": "context.rate_scope", "op": "eq", "value": target["scope"]},
        {"field": "context.rate_target", "op": "eq", "value": target["target"]},
        {"field": "context.unit", "op": "eq", "value": "starts"},
        {"field": "context.window_seconds", "op": "eq", "value": 60},
        ({"field": "context.replacement_route_count", "op": "eq", "value": 2}
         if target["scope"] == "provider_pool" else {"field": "context.default_limit", "op": "eq", "value": 8}),
    ])
if kind == "scoped_concurrency":
    scope, identity = target["scope"], target["target"]
    sentinel.set_scoped_concurrency("fixture-project", scope, 2, target=identity, reason="Initial scoped capacity")
    conditions.extend([
        {"field": "context.concurrency_scope", "op": "eq", "value": scope},
        {"field": "context.concurrency_target", "op": "eq", "value": identity},
    ])
sentinel.require_reviewed_budget_changes("fixture-project", required=True, reason="Require operator review of limits")
policy = sentinel.save_draft({
    "schema_version": 1,
    "id": "review-concurrency-budget",
    "scope": {"type": "project", "id": "fixture-project"},
    "operation": "budget.adjust",
    "rules": [{
        "id": "review-concurrency",
        "effect": "REQUIRE_APPROVAL",
        "independent_reviewer": True,
        "reason": "An operator must review this exact allocation",
        "when": {"all": conditions},
    }],
})
sentinel.publish("review-concurrency-budget", expected_generation=policy["draft_generation"])
`,
        join(directory, "sentinel.sqlite3"),
        JSON.stringify(target),
      ]);
      if ("scope" in target && target.scope === "principal") {
        jobToken = registeredJob.toString().trim();
        expect(jobToken).toBeTruthy();
      }

      const reviewToken = temporary
        ? execFileSync(
            python,
            [
              "-c",
              `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
s.register_service({
    "schema_version": 1, "project_id": "fixture-project", "role": "operator",
    "actor_id": "temporary-reviewer", "service_id": "budget-review",
    "api_operations": ["reviewApproval"], "expires_at": sys.argv[2],
}, operator_id="admin")
print(s.issue_credential("fixture-project", "temporary-reviewer", "operator", service_id="budget-review")["token"])`,
              join(directory, "sentinel.sqlite3"),
              effectiveAt,
            ],
            { encoding: "utf8" },
          ).trim()
        : sentinel.operator;
      const replaceToken = (original: string) =>
        execFileSync(
          python,
          [
            "-c",
            `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
source = sentinel.authenticate_credential(sys.stdin.read())
if sys.argv[2]:
    replacement = sentinel.rotate_credential(source["id"], at=sys.argv[2])
else:
    replacement = sentinel.issue_credential(source["project_id"], source["actor_id"], source["role"])
    sentinel.revoke_credential(source["id"])
print(replacement["token"])
`,
            join(directory, "sentinel.sqlite3"),
            rotating ? effectiveAt : "",
          ],
          { input: original, encoding: "utf8" },
        ).trim();
      const scheduled = rotating
        ? replaceToken(
            label === "rotated reviewer" ? sentinel.operator : sentinel.client,
          )
        : undefined;
      await mcp.connect(
        new StdioClientTransport({
          command: process.execPath,
          args: [mcpEntry],
          env: {
            ...env,
            CONDUCTOR_MCP_GROUPS: "budget-changes",
            ...(target.kind === "start_rate" && {
              CONDUCTOR_SENTINEL_MCP_TOOLS: [
                "get_current_budget_settings",
                "propose_budget_adjustment",
                "schedule_budget_adjustment",
                "inspect_budget_adjustment",
              ].join(","),
            }),
            ...(scheduled && label === "rotated requester"
              ? { CONDUCTOR_SENTINEL_NEXT_TOKEN: scheduled }
              : {}),
          },
        }),
      );
      const active = await admit("running-before-budget-change");
      expect(active).toMatchObject({ effect: "ALLOW", started: true });
      const activeDecisionId = requireDecisionId(active);

      const current = operations("budget-current", { target });
      expect(current).toMatchObject({
        revision: expect.any(Number),
        settings: { limit: "2" },
      });
      const denial =
        target.kind === "start_rate"
          ? "budget_start_rate_exhausted"
          : "budget_concurrency_exhausted";
      if (target.kind === "start_rate") {
        if (target.scope === "provider_pool") {
          expect(current.settings.routes).toHaveLength(2);
          expect(current.default_limit).toBeUndefined();
        } else expect(current.default_limit).toBe("8");
        expect(
          await mcp.callTool({
            name: "get_current_budget_settings",
            arguments: {
              target: { ...target, scope: "project", target: null },
            },
          }),
        ).toMatchObject({
          isError: true,
          structuredContent: { code: "policy_denied" },
        });
        expect(
          await mcp.callTool({
            name: "get_current_budget_settings",
            arguments: { target },
          }),
        ).toMatchObject({
          isError: false,
          structuredContent: current,
        });
      }
      const proposal = {
        change_key: "pause-new-workflow-admissions",
        target,
        expected_revision: current.revision,
        replacement: {
          limit: "0",
          ...(target.kind === "start_rate" && target.scope === "provider_pool"
            ? {
                routes: current.settings.routes,
                capture: {
                  share_retries: true,
                  minimum_account_microusd: 1500000,
                },
              }
            : {}),
        },
        effective_at: effectiveAt,
        reason: "Pause new starts while the original workflow settles",
      };
      const pending = operations("budget-propose", proposal);
      expect(pending).toMatchObject({
        state: "pending",
        approval_id: expect.any(String),
        prior: {
          revision: current.revision,
          settings: current.settings,
          currency: current.currency,
        },
        replacement: proposal.replacement,
      });
      expect(operations("budget-propose", proposal)).toEqual(pending);
      if (target.kind === "start_rate") {
        expect(
          await mcp.callTool({
            name: "propose_budget_adjustment",
            arguments: proposal,
          }),
        ).toMatchObject({
          isError: false,
          structuredContent: pending,
        });
      }

      const schedule = {
        name: "schedule_budget_adjustment",
        arguments: { id: pending.id, approval_id: pending.approval_id },
      };
      expect(await mcp.callTool(schedule)).toMatchObject({
        isError: false,
        structuredContent: { state: "pending" },
      });
      expect(operations("budget-current", { target })).toEqual(current);
      expect(
        await request(
          `approvals/${pending.approval_id}/review`,
          {
            resolution: "approved",
          },
          reviewToken,
        ),
      ).toMatchObject({ status: "approved" });
      expect(await mcp.callTool(schedule)).toMatchObject({
        isError: false,
        structuredContent: { state: "scheduled" },
      });
      expect(operations("budget-current", { target })).toEqual(current);
      if (label === "revoked requester" || rotating || temporary) {
        const reviewer = label === "rotated reviewer" || temporary;
        const original = reviewer ? reviewToken : sentinel.client;
        const nextToken = temporary
          ? sentinel.operator
          : (scheduled ?? replaceToken(original));
        const status = async (token: string) => {
          const response = await fetch(
            `${sentinel.url}/v1/${reviewer ? "audit" : `runs/${activeDecisionId}`}`,
            { headers: { authorization: `Bearer ${token}` } },
          );
          await response.text();
          return response.status;
        };
        if (rotating) {
          expect(await status(nextToken)).toBe(401);
          expect(await status(original)).toBe(200);
        }
        if (temporary) expect(await status(original)).toBe(403);
        if (!reviewer) env.CONDUCTOR_SENTINEL_TOKEN = nextToken;
        await writeFile(marker, "");
        expect(await status(original)).toBe(401);
        expect(await status(nextToken)).toBe(200);
        if (label === "rotated requester") {
          // The original stdio process stays connected across the cutover.
          await vi.waitFor(
            async () =>
              expect(
                await mcp.callTool({
                  name: "inspect_budget_adjustment",
                  arguments: { id: pending.id },
                }),
              ).toMatchObject({
                isError: false,
                structuredContent: {
                  state: "stale",
                  failure: "budget_authority_revoked",
                },
              }),
            { timeout: 8_000, interval: 200 },
          );
        }
        await vi.waitFor(
          () =>
            expect(
              operations("budget-inspect", { id: pending.id }),
            ).toMatchObject({
              state: "stale",
              // Only rotation leaves an active reviewer identity whose exact
              // approval key has lapsed. Expiry removes the entire role.
              failure:
                label === "rotated reviewer"
                  ? "approval_authority_revoked"
                  : "budget_authority_revoked",
            }),
          { timeout: 8_000, interval: 200 },
        );
        expect(operations("budget-current", { target })).toEqual(current);
        expect(await request(`runs/${activeDecisionId}`)).toMatchObject({
          status: "running",
        });
        expect(
          await admit("still-admitted-with-replacement-credential"),
        ).toMatchObject({ effect: "ALLOW", started: true });
        const fresh = operations("budget-propose", {
          ...proposal,
          change_key: "pause-admission-with-new-source",
        });
        expect(fresh.state).toBe("pending");
        expect(
          await request(
            `approvals/${fresh.approval_id}/review`,
            { resolution: "approved" },
            reviewer ? nextToken : sentinel.operator,
          ),
        ).toMatchObject({ status: "approved" });
        const approved = { id: fresh.id, approval_id: fresh.approval_id };
        if (label === "rotated requester") {
          expect(
            await mcp.callTool({ ...schedule, arguments: approved }),
          ).toMatchObject({
            isError: false,
            structuredContent: { state: "applied" },
          });
        }
        expect(operations("budget-schedule", approved)).toMatchObject({
          state: "applied",
        });
        expect(operations("budget-current", { target })).toMatchObject({
          settings: { limit: "0" },
        });
        expect(await request(`runs/${activeDecisionId}`)).toMatchObject({
          status: "running",
        });
        return;
      }
      await writeFile(marker, "");

      await vi.waitFor(
        async () => {
          expect(
            await mcp.callTool({
              name: "inspect_budget_adjustment",
              arguments: { id: pending.id },
            }),
          ).toMatchObject({
            isError: false,
            structuredContent: { state: "applied" },
          });
        },
        { timeout: 8_000, interval: 200 },
      );
      expect(operations("budget-current", { target })).toMatchObject({
        settings: { limit: "0" },
      });
      expect(await request(`runs/${activeDecisionId}`)).toMatchObject({
        status: "running",
      });
      if (target.kind === "start_rate" && target.scope === "provider_pool") {
        expect(
          await request(
            "provider-pool-start-rates",
            undefined,
            sentinel.operator,
          ),
        ).toEqual([
          {
            pool_id: target.target,
            routes: current.settings.routes,
            capture: { share_retries: true, minimum_account_microusd: 1500000 },
            window_seconds: 60,
            max_starts: 0,
          },
        ]);
        expect(await admit("unrelated-job")).toMatchObject({
          effect: "ALLOW",
          started: true,
        });
        return;
      }
      if (
        target.kind === "start_rate" &&
        target.scope === "provider_principal"
      ) {
        expect(
          await request(
            "provider-principal-start-rates",
            undefined,
            sentinel.operator,
          ),
        ).toEqual([
          { principal_id: null, window_seconds: 60, max_starts: 8 },
          { principal_id: target.target, window_seconds: 60, max_starts: 0 },
        ]);
        expect(await admit("unrelated-job")).toMatchObject({
          effect: "ALLOW",
          started: true,
        });
        return;
      }
      if (target.kind === "start_rate" && target.scope === "provider_actor") {
        expect(
          await request(
            "provider-actor-start-rates",
            undefined,
            sentinel.operator,
          ),
        ).toEqual([
          { actor_id: null, window_seconds: 60, max_starts: 8 },
          { actor_id: "fixture-actor", window_seconds: 60, max_starts: 0 },
        ]);
        expect(await admit("unrelated-job")).toMatchObject({
          effect: "ALLOW",
          started: true,
        });
        return;
      }
      expect(await admit("blocked-while-original-workflow-runs")).toMatchObject(
        {
          effect: "DENY",
          reason: denial,
        },
      );
      await request("events", {
        schema_version: 1,
        decision_id: activeDecisionId,
        event_id: "original-workflow-completed",
        kind: "succeeded",
        sequence: 2,
      });
      expect(await request(`runs/${activeDecisionId}`)).toMatchObject({
        status: "succeeded",
      });
      expect(
        await admit("blocked-after-original-workflow-settles"),
      ).toMatchObject({
        effect: "DENY",
        reason: denial,
      });
    } finally {
      await mcp.close();
      await sentinel.close();
      await rm(directory, { force: true, recursive: true });
    }
  },
  // Rotation starts several separate CLI processes. Sentinel uses the fixture clock.
  process.platform === "win32" ? 90_000 : 30_000,
);

for (const { strict, label } of [
  {
    strict: false,
    label:
      "requires a separate registered principal for scheduled budget changes",
  },
  {
    strict: true,
    label:
      "preserves a scheduled budget review after requiring human principals",
  },
]) {
  it.skipIf(!sentinelPython)(
    label,
    async () => {
      if (!sentinelPython)
        throw new Error("Configure the Sentinel fixture interpreter.");
      const root = await mkdtemp(join(tmpdir(), "principal-budget-"));
      const now = Date.now();
      const marker = join(root, "clock");
      const effective = new Date(now + 60_000).toISOString();
      const sentinel = await startSentinel(root, undefined, {
        jobLimit: 2,
        clock: {
          before: new Date(now).toISOString(),
          after: effective,
          marker,
        },
      });
      try {
        const tokens: Record<"requester" | "alias" | "reviewer", string> =
          JSON.parse(
            execFileSync(
              sentinelPython,
              [
                "-c",
                `
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
project = "fixture-project"
def register(actor, person, role):
    client = role == "client"
    s.register_service(dict(
        schema_version=1, project_id=project, service_id=actor, actor_id=actor, role=role,
        principal={"kind":"human", "id": person},
        owners=[dict(scope="fixture", route="budget", operations=["budget.adjust"])] if client else [],
        api_operations=["currentBudgetSettings", "proposeBudgetChange", "getBudgetChange", "scheduleBudgetChange"]
            if client else ["reviewApproval"],
    ), operator_id="admin")
    return s.issue_credential(project, actor, role, service_id=actor)["token"]
s.require_reviewed_budget_changes(project, required=True, reason="Independent control")
draft = s.save_draft(dict(
    schema_version=1, id="enrolled", scope=dict(type="project",id=project), operation="budget.adjust",
    rules=[dict(id="human", effect="REQUIRE_APPROVAL", independent_reviewer=True,
                reason="Review this staff member's requested change.",
                when={"all":[dict(field="principal.id",op="eq",value="person-a"),
                             dict(field="principal.kind",op="eq",value="human"),
                             dict(field="principal.service_id",op="eq",value="requester")]})]))
s.publish("enrolled", expected_generation=draft["draft_generation"])
print(json.dumps(dict(requester=register("requester","person-a","client"),
                      alias=register("alias","person-a","operator"),
                      reviewer=register("independent","person-b","operator"))))
`,
                join(root, "sentinel.sqlite3"),
              ],
              { encoding: "utf8" },
            ),
          );
        const policy = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "requester",
          token: tokens.requester,
        });
        const target = { kind: "concurrency" } as const;
        const current = await policy.currentBudgetChange({ target });
        if (!current) throw new Error("Missing budget snapshot");
        const change = await policy.proposeBudgetChange({
          change_key: "capacity",
          target,
          expected_revision: current.revision,
          replacement: { limit: "1" },
          effective_at: effective,
          reason: "Lower project capacity.",
        });
        if (!change?.approval_id) throw new Error("Missing review");
        const review = async (token: string) => {
          const response = await fetch(
            `${sentinel.url}/v1/approvals/${change.approval_id}/review`,
            {
              method: "POST",
              headers: {
                authorization: `Bearer ${token}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({ resolution: "approved" }),
            },
          );
          await response.json();
          return response.status;
        };
        if (strict) {
          execFileSync(sentinelPython, [
            "-m",
            "sentinel.cli",
            "--db",
            join(root, "sentinel.sqlite3"),
            "service",
            "require",
            "--project",
            "fixture-project",
            "--operator",
            "admin",
            "--client-kind",
            "human",
            "--operator-kind",
            "human",
          ]);
        }
        expect(await review(tokens.alias)).toBe(403);
        expect(await review(sentinel.operator)).toBe(strict ? 401 : 403);
        expect(await review(tokens.reviewer)).toBe(200);
        expect(
          await policy.scheduleBudgetChange(change.id, change.approval_id),
        ).toMatchObject({ state: "scheduled" });
        await writeFile(marker, "advance");
        const observer = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "fixture-actor",
          token: sentinel.client,
        });
        if (strict) {
          await expect(
            observer.currentBudgetChange({ target }),
          ).rejects.toMatchObject({ code: "policy_unavailable" });
        }
        expect(
          await (strict ? policy : observer).currentBudgetChange({ target }),
        ).toMatchObject({
          settings: { limit: "1" },
        });
        expect(await policy.getBudgetChange(change.id)).toMatchObject({
          state: "applied",
        });
      } finally {
        await sentinel.close();
        await rm(root, { force: true, recursive: true });
      }
    },
    30_000,
  );
}

it.skipIf(!sentinelPython)(
  "keeps one registered principal's workflow and provider allowances across client aliases",
  async () => {
    if (!sentinelPython)
      throw new Error("Configure the Sentinel fixture interpreter.");
    const root = await mkdtemp(join(tmpdir(), "alias-budget-"));
    const sentinel = await startSentinel(root, undefined, { jobLimit: 5 });
    try {
      const database = join(root, "sentinel.sqlite3");
      const tokens: Record<"first" | "alias" | "peer", string> = JSON.parse(
        execFileSync(
          sentinelPython,
          [
            "-c",
            `
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
project = "fixture-project"
def client(actor, principal):
    s.register_service(dict(
        schema_version=1, project_id=project, role="client", service_id=actor, actor_id=actor,
        principal=dict(id=principal, kind="human"),
        api_operations=["evaluate", "evaluateWorkflowAdmission", "reserveConversationProviderStart",
                        "releaseUnsubmittedConversationProviderStart", "confirmConversationProviderStart"],
        owners=[dict(scope="workspace", route="owner", operations=["job.run", "conversation.start"])]
    ), operator_id="admin")
    return s.issue_credential(project, actor, "client", service_id=actor)["token"]
s.set_scoped_concurrency(project, "principal", 1, reason="One workflow per person.")
s.set_provider_principal_starts(project, window_seconds=600, max_starts=1, reason="One start per person.")
print(json.dumps(dict(first=client("first","staff-481"), alias=client("alias","staff-481"),
                      peer=client("peer","staff-482"))))
`,
            database,
          ],
          { encoding: "utf8" },
        ),
      );
      const policy = (actor: keyof typeof tokens) =>
        new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor,
          token: tokens[actor],
        });
      const first = policy("first"),
        alias = policy("alias"),
        peer = policy("peer");
      const owner = { scope: "workspace", route: "owner" };
      const job = (client: SentinelPolicy, key: string) =>
        client.reserveJob(
          {
            ...owner,
            target: "report",
            operationKey: key,
            intentDigest: "a".repeat(64),
            context: { conductor_operation: "workflow.submit" },
          },
          key,
        );
      const accepted = await job(first, "first-job");
      expect(await job(first, "first-job")).toBe(accepted);
      await expect(job(alias, "alias-job")).rejects.toMatchObject({
        code: "policy_denied",
        decision: {
          reason: "budget_concurrency_exhausted",
          scoped_concurrency_budgets: [
            { scope: "principal", reserved: 1, available: 0 },
          ],
        },
      });
      expect(await job(peer, "peer-job")).toBeTruthy();
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
s.set_start_rate("fixture-project", "principal", 600, 1)
s.remove_scoped_concurrency("fixture-project", "principal", reason="Switch to rolling admission.")
`,
        database,
      ]);
      await expect(job(alias, "rate-before-reservation")).resolves.toBeTruthy();
      await expect(job(first, "rate-after-reservation")).rejects.toMatchObject({
        code: "policy_denied",
        decision: {
          reason: "budget_start_rate_exhausted",
          start_rate_budgets: [{ scope: "principal", reserved: 1, started: 0 }],
        },
      });
      const launch = async (
        client: SentinelPolicy,
        key: string,
        digit: string,
      ) => {
        const provider_start = {
          route_key: `native-codex:${digit.repeat(64)}`,
          proof_digest: digit.repeat(64),
        };
        const decision_id = await client.authorize({
          ...owner,
          operation: "conversation.start",
          operationKey: key,
          target: "environment",
          intentDigest: digit.repeat(64),
          context: {
            provider: "codex",
            model: "standard",
            quota_state: "available",
            conversation_provider_operation_id: key,
            conversation_provider_start: provider_start,
          },
        });
        if (!decision_id) throw new Error("Missing start decision");
        return { ...owner, key, decision_id, provider_start };
      };
      const primary = await launch(first, "primary", "a");
      const backup = await launch(alias, "backup", "b");
      const other = await launch(peer, "other", "c");
      expect(await first.reserveConversationProviderStart(primary)).toEqual({
        state: "reserved",
      });
      expect(await alias.reserveConversationProviderStart(backup)).toEqual({
        state: "waiting",
        start_rate_budgets: [
          {
            scope: "provider_principal",
            window_seconds: 600,
            max_starts: 1,
            started: 0,
            reserved: 1,
          },
        ],
      });
      expect(await peer.reserveConversationProviderStart(other)).toEqual({
        state: "reserved",
      });
      await first.recordConversationProviderStart({
        ...owner,
        key: primary.key,
      });
      expect(await alias.reserveConversationProviderStart(backup)).toEqual({
        state: "reserved",
      });
      await alias.recordConversationProviderStart(
        { ...owner, key: backup.key },
        "native-backup",
      );
      expect(await alias.reserveConversationProviderStart(backup)).toEqual({
        state: "started",
      });
      expect(
        await first.reserveConversationProviderStart(
          await launch(first, "again", "d"),
        ),
      ).toMatchObject({
        state: "waiting",
        start_rate_budgets: [
          { scope: "provider_principal", started: 1, reserved: 0 },
        ],
      });
    } finally {
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  30_000,
);
