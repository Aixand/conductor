import { execFile, spawn } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import { ToolServer } from "../packages/mcps/dist/tool-server.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const entry = fileURLToPath(
  new URL("../packages/mcps/dist/orchestration.js", import.meta.url),
);
const tool = "get_current_budget_settings";
it("rejects ambiguous names, missing enforcement and unavailable tools before serving", () => {
  const create = () =>
    new ToolServer({ name: "conductor-orchestration", version: "1" });
  try {
    for (const name of Object.keys(process.env)) {
      if (name.startsWith("CONDUCTOR_SENTINEL_")) vi.stubEnv(name, undefined);
    }
    for (const selection of ["", `${tool},`, `${tool}, ${tool}`, "*"]) {
      vi.stubEnv("CONDUCTOR_SENTINEL_MCP_TOOLS", selection);
      expect(create).toThrow(/distinct/);
    }
    vi.stubEnv("CONDUCTOR_SENTINEL_MCP_TOOLS", undefined);
    vi.stubEnv("CONDUCTOR_SENTINEL_MCP_DATA_ROUTE_FILE", "relative.json");
    expect(create).toThrow(/requires named/);
    vi.stubEnv("CONDUCTOR_SENTINEL_MCP_TOOLS", tool);
    expect(create).toThrow(/enforcement/);
    vi.stubEnv("CONDUCTOR_SENTINEL_URL", "http://127.0.0.1:1");
    vi.stubEnv("CONDUCTOR_SENTINEL_ACTOR", "fixture-actor");
    vi.stubEnv("CONDUCTOR_SENTINEL_PROJECT", "fixture-project");
    vi.stubEnv("CONDUCTOR_SENTINEL_TOKEN", "fixture-token");
    vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "observe");
    expect(create).toThrow(/enforcement/);
    vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "enforce");
    expect(create).toThrow(/route is unavailable/);
    vi.stubEnv("CONDUCTOR_SENTINEL_MCP_DATA_ROUTE_FILE", undefined);
    expect(() => create().ready()).toThrow(/unavailable/);
  } finally {
    vi.unstubAllEnvs();
  }
});

const read = {
  name: tool,
  arguments: { target: { kind: "daily", metric: "tokens" } },
};

it.skipIf(!sentinelPython)(
  "enforces destination and route changes while reviewing a call and its exact saved result",
  async () => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await mkdtemp(join(tmpdir(), "gate-"));
    const sentinel = await startSentinel(root, 18473);
    const client = new Client({ name: "tool-policy-test", version: "1" });
    const routeFile = join(root, "route.json");
    const select = (destination = "review") =>
      writeFile(
        routeFile,
        JSON.stringify({
          project: "fixture-project",
          actor: "fixture-actor",
          server: "conductor-orchestration",
          provider: "local",
          runtime: "desktop",
          destination,
          tools: { [tool]: "internal" },
        }),
      );
    const configure = async (mode: string) =>
      promisify(execFile)(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
if sys.argv[2]=='review':
    s.require_reviewed_budget_changes("fixture-project", required=True, reason="Test budget review.")
if sys.argv[2]=='revise':
    s.require_reviewed_budget_changes("fixture-project", required=False, reason="Reset the isolated test allocation.")
    s.set_daily_token_budget("fixture-project", 21567)
    s.require_reviewed_budget_changes("fixture-project", required=True, reason="Test another allocation.")
    sys.exit(0)
for operation in ('mcp.invoke','mcp.disclose'):
    action=operation.split('.')[1]
    before=operation=='mcp.invoke'
    field="context.request_bytes" if before else "context.response_bytes"
    limit=1 if sys.argv[2]==action else 100000
    rules=[dict(id="bound",effect="DENY",reason="Bound the exact payload.",when=dict(field=field,op="gt",value=limit)),
           dict(id="read",effect="REQUIRE_APPROVAL" if sys.argv[2]=='review' else "ALLOW",
                independent_reviewer=True,reason="Only the selected budget tool.",
                when={"all":[dict(field="context.tool",op="eq",value="get_current_budget_settings"),
                             dict(field="context.mcp_data_route.destination",op="eq",value="review"),
                             dict(field="context.mcp_data_route.classification",op="eq",value="internal")]})]
    if sys.argv[2]!='review': del rules[1]["independent_reviewer"]
    policy=dict(schema_version=1,id="test-"+action,operation=operation,scope=dict(type="project",id="fixture-project"),rules=rules)
    generation=0 if sys.argv[2]=='review' else s.get_policy(policy["id"])["draft_generation"]
    d=s.save_draft(policy,expected_generation=generation)
    s.publish(policy["id"],expected_generation=d["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        mode,
      ]);
    try {
      await configure("review");
      await select();
      const transport = () =>
        new StdioClientTransport({
          command: process.execPath,
          args: [entry],
          env: {
            CONDUCTOR_MCP_GROUPS: "budget-changes",
            CONDUCTOR_SENTINEL_MCP_TOOLS: tool,
            CONDUCTOR_SENTINEL_MCP_DATA_ROUTE_FILE: routeFile,
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          },
        });
      await client.connect(transport());
      expect((await client.listTools()).tools.map((t) => t.name)).toEqual([
        tool,
      ]);
      const hidden = await client
        .callTool({
          name: "inspect_budget_adjustment",
          arguments: { id: "hidden" },
        })
        .catch(() => null);
      expect(!hidden || hidden.isError).toBeTruthy();
      const call = async (request = read) =>
        (await client.callTool(request)).structuredContent as Record<
          string,
          unknown
        >;
      const approve = async (
        held: Record<string, unknown>,
        executed: boolean,
      ) => {
        expect(held).toMatchObject({
          executed,
          code: "policy_approval_required",
          approvalId: expect.any(String),
        });
        const url = `${sentinel.url}/v1/approvals/${held.approvalId}`;
        const headers = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        const view = await (await fetch(url, { headers })).json();
        expect(view.request.context).toMatchObject({
          server: "conductor-orchestration",
          tool,
          request_bytes: expect.any(Number),
          mcp_data_route: {
            classification: "internal",
            provider: "local",
            runtime: "desktop",
            destination: "review",
            digest: expect.stringMatching(/^[a-f0-9]{64}$/),
          },
          ...(executed && {
            response_bytes: expect.any(Number),
            is_error: false,
          }),
        });
        expect(JSON.stringify(view)).not.toContain("18473");
        expect(view.request.context.mcp_budget).toEqual({
          kind: "daily",
          metric: "tokens",
        });
        expect(JSON.stringify(view)).not.toContain('"target"');
        const review = await fetch(`${url}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
        expect(review.status).toBe(200);
        await review.body?.cancel();
      };
      const first = await call();
      expect(await call()).toEqual(first);
      await approve(first, false);
      await select("external");
      expect(await call()).toEqual({
        code: "data_route_changed",
        executed: false,
      });
      const other = new Client({ name: "external", version: "1" });
      try {
        await other.connect(transport());
        expect((await other.callTool(read)).structuredContent).toEqual({
          code: "policy_denied",
          executed: false,
        });
      } finally {
        await other.close();
      }
      await select();
      const changed = await call({
        name: tool,
        arguments: { target: { kind: "daily", metric: "cost" } },
      });
      expect(changed).toMatchObject({
        code: "policy_approval_required",
        executed: false,
      });
      expect(changed.approvalId).not.toBe(first.approvalId);
      const held = await call();
      expect(await call()).toEqual(held);
      await configure("revise");
      await approve(held, true);
      await select("unapproved");
      expect(await call()).toEqual({
        code: "data_route_changed",
        executed: true,
      });
      await rm(routeFile);
      expect(await call()).toEqual({
        code: "data_route_changed",
        executed: true,
      });
      await select();
      const result = JSON.stringify(await call());
      expect(result).toContain("18473");
      expect(result).not.toContain("21567");
      const fresh = await call();
      expect(fresh).toMatchObject({
        code: "policy_approval_required",
        executed: false,
      });
      expect(fresh.approvalId).not.toBe(first.approvalId);
      await configure("invoke");
      expect(
        await call({
          name: tool,
          arguments: { target: { kind: "daily", metric: "runtime" } },
        }),
      ).toMatchObject({ code: "policy_denied", executed: false });
      await configure("disclose");
      const withheld = await call({
        name: tool,
        arguments: { target: { kind: "daily", metric: "runtime" } },
      });
      expect(withheld).toMatchObject({ code: "policy_denied", executed: true });
      expect(withheld).not.toHaveProperty("settings");
    } finally {
      await client.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  60000,
);

it.for(["workflows", "index"])(
  "filters and checks the %s MCP server",
  async (module, ctx) => {
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    const binary = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
    const workflow = module === "workflows";
    if (!sentinelPython || !python || !suite || !binary) return ctx.skip();
    const root = await mkdtemp(join(tmpdir(), "gate-"));
    const sentinel = await startSentinel(root);
    const name = workflow
      ? "list_workflow_operations"
      : "list_execution_operations";
    const server = workflow ? "conductor-workflows" : "conductor-conversation";
    const client = new Client({ name: "tool-host-test", version: "1" });
    const owner = workflow
      ? null
      : spawn(
          python,
          [
            fileURLToPath(
              new URL("./fixtures/turn-spend-owner.py", import.meta.url),
            ),
            root,
            suite,
            binary,
            "--native-codex-binary",
          ],
          { stdio: ["pipe", "pipe", "inherit"] },
        );
    const stopped =
      owner && new Promise((resolve) => owner.once("close", resolve));
    const lines = owner && createInterface({ input: owner.stdout });
    try {
      const ready = await lines?.[Symbol.asyncIterator]().next();
      if (ready?.done) throw new Error("Manager owner did not start");
      const settings: Record<string, string> = {};
      if (ready) {
        const { descriptor, workspace } = JSON.parse(ready.value);
        settings.CONDUCTOR_MANAGER_DESCRIPTOR = descriptor;
        settings.CONDUCTOR_WORKSPACE = workspace;
      }
      await promisify(execFile)(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
for operation in ('mcp.invoke','mcp.disclose'):
    policy=dict(schema_version=1,id=operation,operation=operation,scope=dict(type="project",id="fixture-project"),
                rules=[dict(id="list",effect="ALLOW",reason="Inspect only the expected server and tool.",
                  when=dict(all=[dict(field="context.server",op="eq",value=sys.argv[2]),
                                 dict(field="context.tool",op="eq",value=sys.argv[3])]))])
    d=s.save_draft(policy)
    s.publish(policy["id"],expected_generation=d["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        server,
        name,
      ]);
      await client.connect(
        new StdioClientTransport({
          command: process.execPath,
          args: [join(entry, "..", `${module}.js`)],
          env: {
            ...settings,
            CONDUCTOR_STATE_DIR: join(root, "state"),
            CONDUCTOR_WORKFLOW_SCOPE: "test",
            WORKFLOW_RUNNER_HOME: root,
            CONDUCTOR_SENTINEL_MCP_TOOLS: name,
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
          },
        }),
      );
      expect((await client.listTools()).tools.map((item) => item.name)).toEqual(
        [name],
      );
      const result = await client.callTool({ name, arguments: {} });
      expect(result, JSON.stringify(result)).toMatchObject({
        isError: false,
        structuredContent: { operations: [] },
      });
    } finally {
      await client.close();
      lines?.close();
      owner?.stdin.end();
      await stopped;
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  90000,
);

it.skipIf(!sentinelPython)(
  "separates tool authorization from independent budget approval and applies one scheduled revision",
  async () => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await mkdtemp(join(tmpdir(), "allocation-"));
    const sentinel = await startSentinel(root, 7500);
    const client = new Client({ name: "budget-change-test", version: "1" });
    const inspect = async (action: string) => {
      const { stdout } = await promisify(execFile)(sentinelPython, [
        "-c",
        `import json, sys
from datetime import datetime, timezone, timedelta
from unittest.mock import patch
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
project = 'fixture-project'
if sys.argv[2] == 'setup':
    s.require_reviewed_budget_changes(project, required=True, reason='Use a controlled project.')
    for operation in ('mcp.invoke','mcp.disclose','budget.adjust'):
        rules=[dict(id='permit',effect='ALLOW',reason='Authorize the test actor.',
                    when=dict(field='actor_id',op='eq',value='fixture-actor'))]
        if operation!='mcp.disclose':
            rules.append(dict(id='review',effect='REQUIRE_APPROVAL',independent_reviewer=True,
                reason='Review this request.',when=(dict(field='context.mcp_budget.change',op='exists')
                    if operation=='mcp.invoke' else dict(field='context.target_kind',op='exists'))))
        draft=s.save_draft(dict(schema_version=1,id=operation,operation=operation,scope=dict(type='project',id=project),rules=rules))
        s.publish(operation,expected_generation=draft['draft_generation'])
if sys.argv[2] == 'apply':
    with patch('sentinel.service._now',return_value=datetime.now(timezone.utc)+timedelta(hours=2)):
        s.apply_due_budget_changes()
rows=s.list_budget_changes(project)
print(json.dumps(dict(count=len(rows),states=[r['state'] for r in rows],
                      limit=s.get_daily_token_usage(project)['limit_tokens'])))`,
        join(root, "sentinel.sqlite3"),
        action,
      ]);
      return JSON.parse(stdout);
    };
    const approve = async (id: string) => {
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${id}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(response.status).toBe(200);
      await response.body?.cancel();
    };
    const proposal = "propose_budget_adjustment",
      schedule = "schedule_budget_adjustment";
    try {
      expect(await inspect("setup")).toMatchObject({ count: 0, limit: 7500 });
      await client.connect(
        new StdioClientTransport({
          command: process.execPath,
          args: [entry],
          env: {
            CONDUCTOR_MCP_GROUPS: "budget-changes",
            CONDUCTOR_SENTINEL_MCP_TOOLS: [tool, proposal, schedule].join(","),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          },
        }),
      );
      const current = (await client.callTool(read)).structuredContent;
      expect(current, JSON.stringify(current)).toMatchObject({
        revision: expect.any(Number),
      });
      const args = {
        ...read.arguments,
        expected_revision: current?.revision,
        change_key: "review-denied-until-authorized",
        replacement: { limit: "4000", mode: "enforce" },
        effective_at: new Date(Date.now() + 3600000).toISOString(),
        reason: "Bound spend for this test.",
      };
      const propose = async () => {
        const result = await client.callTool({
          name: proposal,
          arguments: args,
        });
        expect(
          result.structuredContent,
          JSON.stringify(result.content),
        ).toBeDefined();
        return result.structuredContent;
      };
      const held = await propose();
      expect(held).toMatchObject({
        code: "policy_approval_required",
        executed: false,
      });
      expect(await inspect("before")).toMatchObject({ count: 0, limit: 7500 });
      const details = await (
        await fetch(`${sentinel.url}/v1/approvals/${held?.approvalId}`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        })
      ).json();
      expect(details.request.context.mcp_budget).toEqual({
        kind: "daily",
        metric: "tokens",
        change: "replace",
        mode: "enforce",
      });
      expect(JSON.stringify(details)).not.toContain(args.reason);
      expect(JSON.stringify(details)).not.toContain(args.change_key);
      await approve(held?.approvalId as string);
      const pending = await propose();
      expect(pending, JSON.stringify(pending)).toMatchObject({
        state: "pending",
        approval_id: expect.any(String),
      });
      expect(pending?.approval_id).not.toEqual(held?.approvalId);
      expect(await inspect("pending")).toEqual({
        count: 1,
        states: ["pending"],
        limit: 7500,
      });
      await approve(pending?.approval_id as string);
      const commit = async () =>
        (
          await client.callTool({
            name: schedule,
            arguments: { id: pending?.id, approval_id: pending?.approval_id },
          })
        ).structuredContent;
      expect(await commit()).toMatchObject({ state: "scheduled" });
      expect(await inspect("scheduled")).toEqual({
        count: 1,
        states: ["scheduled"],
        limit: 7500,
      });
      expect(await inspect("apply")).toEqual({
        count: 1,
        states: ["applied"],
        limit: 4000,
      });
      expect(await commit()).toMatchObject({ state: "applied" });
      expect(await inspect("after")).toEqual({
        count: 1,
        states: ["applied"],
        limit: 4000,
      });
    } finally {
      await client.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  90000,
);
