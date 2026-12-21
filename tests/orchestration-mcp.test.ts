import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import {
  runSuiteWorkflowLibrary,
  suiteLibraryCommand,
} from "../packages/orchestration/supervision/dist/suite-library.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";
import { publicationEffects } from "../packages/workflow/definitions/dist/publication.js";
import {
  installScheduleReview,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const entry = fileURLToPath(
  new URL("../packages/mcps/dist/orchestration.js", import.meta.url),
);
const irCli = process.env.CONDUCTOR_IR_CLI;
// Each cross-route check starts separate CLI and MCP processes.
const processTimeout = (ms: number) =>
  process.platform === "win32" ? ms * 3 : ms;

function replyField(reply: { structuredContent?: unknown }, name: string) {
  const data = reply.structuredContent;
  if (!data || typeof data !== "object" || !Object.hasOwn(data, name))
    throw new Error(`Missing MCP response field ${name}`);
  return (data as Record<string, unknown>)[name];
}

function replyId(
  reply: { structuredContent?: unknown },
  name: "approvalId" | "id",
) {
  const id = replyField(reply, name);
  if (typeof id !== "string" || !id)
    throw new Error(`Missing MCP identifier ${name}`);
  return id;
}

function installPublicationPolicy(
  directory: string,
  operation: string,
  scope: string,
) {
  if (!sentinelPython) throw new Error("Configure Sentinel.");
  const document = execFileSync(sentinelPython, [
    "-m",
    "sentinel.cli",
    "policy",
    "review-workflow-effects",
    "--project",
    "fixture-project",
    "--actor",
    "fixture-actor",
    "--operation",
    operation,
    "--scope",
    scope,
  ]);
  execFileSync(
    sentinelPython,
    [
      "-c",
      `import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
doc = json.load(sys.stdin)
if doc["operation"] == "workflow.definition.publish":
    # Replace the fixture's blanket review rule with the underlying publisher grant.
    current = s.get_policy("workflow-definition-publication")
    base = current["draft"]
    base["rules"][0].update(effect="ALLOW", reason="Allow the fixture publisher.")
    draft = s.save_draft(base, expected_generation=current["draft_generation"])
    s.publish(base["id"], expected_generation=draft["draft_generation"])
draft = s.save_draft(doc)
s.publish(doc["id"], expected_generation=draft["draft_generation"])`,
      join(directory, "sentinel.sqlite3"),
    ],
    { input: document },
  );
}

async function connect(env: Record<string, string>) {
  const client = new Client({
    name: "offline-orchestration-fixture",
    version: "1.0.0",
  });
  try {
    await client.connect(
      new StdioClientTransport({
        command: process.execPath,
        args: [entry],
        env,
      }),
    );
    return client;
  } catch (error) {
    await client.close();
    throw error;
  }
}

it.skipIf(!irCli || !sentinelPython)(
  "binds publication and retirement approvals to exact revisions and governs registry reads",
  async () => {
    if (!irCli) throw new Error("Configure the Workflow IR CLI.");
    const directory = await mkdtemp(join(tmpdir(), "definition-policy-"));
    const sentinel = await startSentinel(directory);
    const clients: Client[] = [];
    const attach = async (extra: Record<string, string> = {}) => {
      const client = await connect({
        CONDUCTOR_MCP_GROUPS: "authoring",
        CONDUCTOR_IR_CLI: irCli,
        CONDUCTOR_WORKFLOW_DEFINITIONS_HOME: directory,
        CONDUCTOR_WORKFLOW_SCOPE: "authoring:fixture",
        CONDUCTOR_MCP_PUBLISH_DEFINITIONS: "1",
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        ...extra,
      });
      clients.push(client);
      return client;
    };
    try {
      installPublicationPolicy(
        directory,
        "workflow.definition.publish",
        "authoring:fixture",
      );
      const client = await attach();
      const source = JSON.stringify(
        (
          await client.callTool({
            name: "get_workflow_example",
            arguments: { variant: "hand" },
          })
        ).structuredContent,
      );
      const publish = {
        name: "publish_workflow_definition",
        arguments: { definitionId: "reviewed", source, key: "publish-exact" },
      };
      const pending = await client.callTool(publish);
      expect(pending).toMatchObject({
        isError: true,
        structuredContent: {
          code: "policy_approval_required",
          approvalId: expect.any(String),
        },
      });
      const approval = replyId(pending, "approvalId");
      const review = await (
        await fetch(`${sentinel.url}/v1/approvals/${approval}`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        })
      ).json();
      expect(review.request.context).toMatchObject({
        definition_digest: expect.stringMatching(/^[a-f0-9]{64}$/u),
        ir_version: "0.1",
        publication_effects: {
          source: "bundled",
          protected: true,
          agent_launches: 1,
          agent_actions: 5,
        },
      });
      expect(JSON.stringify(review)).not.toContain("backup");
      expect(
        (
          await fetch(`${sentinel.url}/v1/approvals/${approval}/review`, {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.operator}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      const operator = await attach({
        CONDUCTOR_SENTINEL_APPROVAL_OPERATION: "publish-exact",
        CONDUCTOR_SENTINEL_APPROVAL_ID: String(approval),
      });
      const changed = JSON.stringify(
        (
          await client.callTool({
            name: "get_workflow_example",
            arguments: { variant: "branch" },
          })
        ).structuredContent,
      );
      expect(
        await operator.callTool({
          ...publish,
          arguments: { ...publish.arguments, source: changed },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      expect(
        await operator.callTool({
          ...publish,
          arguments: {
            ...publish.arguments,
            source: source.replace("backup", "changed-profile"),
          },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      const list = {
        name: "list_workflow_definitions",
        arguments: { definitionId: "reviewed" },
      };
      expect(await client.callTool(list)).toMatchObject({
        structuredContent: { revisions: [] },
      });
      const published = await operator.callTool(publish);
      expect(published).toMatchObject({
        structuredContent: {
          policyDecisionId: expect.any(String),
          reference: { definitionId: "reviewed", digest: expect.any(String) },
        },
      });
      expect(await operator.callTool(publish)).toEqual(published);
      expect(await client.callTool(list)).toMatchObject({
        structuredContent: { revisions: [published.structuredContent] },
      });
      expect(await client.callTool({ ...list, arguments: {} })).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      const reference = replyField(published, "reference");
      if (!reference || typeof reference !== "object")
        throw new Error("Missing definition reference.");
      const resolve = {
        name: "resolve_workflow_definition",
        arguments: { reference },
      };
      expect(await client.callTool(resolve)).toMatchObject({
        structuredContent: { reference, workflow: expect.any(Object) },
      });
      expect(
        await client.callTool({
          ...resolve,
          arguments: { reference: { ...reference, definitionId: "ungranted" } },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      expect(
        (await client.listTools()).tools.map(({ name }) => name),
      ).not.toContain("retire_workflow_definition");
      const retiring = await attach({ CONDUCTOR_MCP_RETIRE_DEFINITIONS: "1" });
      const retire = {
        name: "retire_workflow_definition",
        arguments: {
          reference,
          reason: "Replaced by the qualified revision.",
          key: "retire-exact",
        },
      };
      const retirementReview = await retiring.callTool(retire);
      expect(retirementReview).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_approval_required" },
      });
      const retirementApproval = replyId(retirementReview, "approvalId");
      expect(
        (
          await fetch(
            `${sentinel.url}/v1/approvals/${retirementApproval}/review`,
            {
              method: "POST",
              headers: {
                authorization: `Bearer ${sentinel.operator}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({ resolution: "approved" }),
            },
          )
        ).status,
      ).toBe(200);
      const approvedRetirement = await attach({
        CONDUCTOR_MCP_RETIRE_DEFINITIONS: "1",
        CONDUCTOR_SENTINEL_APPROVAL_OPERATION: "retire-exact",
        CONDUCTOR_SENTINEL_APPROVAL_ID: String(retirementApproval),
      });
      expect(
        await approvedRetirement.callTool({
          ...retire,
          arguments: { ...retire.arguments, reason: "Changed after approval." },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      const retired = await approvedRetirement.callTool(retire);
      expect(retired).toMatchObject({
        structuredContent: {
          reference,
          retirement: {
            reason: retire.arguments.reason,
            policyDecisionId: expect.any(String),
          },
        },
      });
      expect(await approvedRetirement.callTool(retire)).toEqual(retired);
      expect(await client.callTool(resolve)).toMatchObject({
        structuredContent: {
          retirement: replyField(retired, "retirement"),
          workflow: expect.any(Object),
        },
      });
      expect(
        await client.callTool({
          ...publish,
          arguments: {
            ...publish.arguments,
            source: changed,
            key: "publish-checks",
          },
        }),
      ).toMatchObject({
        structuredContent: { policyDecisionId: expect.any(String) },
      });
    } finally {
      await Promise.all(clients.map((client) => client.close()));
      await sentinel.close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  processTimeout(20_000),
);

it("advertises only groups with configured owners and refuses guessed tools", async () => {
  const directory = await mkdtemp(join(tmpdir(), "orchestration-mcp-"));
  const client = await connect({
    CONDUCTOR_MCP_GROUPS: "authoring,supervision,work,automation",
    CONDUCTOR_STATE_DIR: directory,
    CONDUCTOR_AUTOMATION_SCOPE: "mcp:fixture",
  });
  try {
    const { tools } = await client.listTools();
    expect(tools.map(({ name }) => name).sort()).toEqual([
      "cancel_automation_schedule",
      "create_automation_schedule",
      "inspect_automation_schedule",
      "list_automation_schedules",
      "revise_automation_schedule",
      "set_automation_enabled",
    ]);
    expect(
      await client.callTool({
        name: "list_automation_schedules",
        arguments: {},
      }),
    ).toMatchObject({
      content: [{ type: "text", text: '{"result":[]}' }],
      structuredContent: { result: [] },
    });
    await expect(
      client.callTool({
        name: "checkpoint_supervision_evaluation",
        arguments: {},
      }),
    ).rejects.toMatchObject({ code: -32602 });
    expect(
      await client.callTool({
        name: "create_automation_schedule",
        arguments: {
          key: "denied",
          timing: { at: 0 },
          target: { kind: "workflow", reference: "unconfigured" },
        },
      }),
    ).toMatchObject({
      isError: true,
      structuredContent: { code: "target_unavailable" },
    });
    expect(
      await client.callTool({
        name: "list_automation_schedules",
        arguments: {},
      }),
    ).toMatchObject({
      structuredContent: { result: [] },
    });
  } finally {
    await client.close();
    await rm(directory, { recursive: true, force: true });
  }
});

it.skipIf(!sentinelPython)(
  "binds automation history review across MCP and CLI to the retained page",
  async () => {
    const root = await mkdtemp(join(tmpdir(), "automation-access-"));
    const sentinel = await startSentinel(root);
    const state = join(root, "state");
    const scope = "automation:access";
    const service = new AutomationService({
      directory: state,
      scope,
      now: () => 10,
      targets: {
        fixture: {
          validate: (target) => ({
            ...target,
            route: "fixture:automation-access",
          }),
          inspect: async () => ({ state: "absent" }),
          admit: async () => ({
            state: "settled",
            receipt: "retained receipt",
          }),
        },
      },
    });
    const cli = fileURLToPath(
      new URL(
        "../packages/orchestration/automation-host/dist/cli.js",
        import.meta.url,
      ),
    );
    const env = {
      CONDUCTOR_MCP_GROUPS: "automation",
      CONDUCTOR_STATE_DIR: state,
      CONDUCTOR_AUTOMATION_SCOPE: scope,
      CONDUCTOR_SENTINEL_AUTOMATION_ACCESS: "1",
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
    };
    const clients: Client[] = [];
    try {
      const schedule = service.create({
        key: "review-automation-history",
        timing: { at: 10 },
        target: { kind: "fixture", reference: "approved" },
      });
      await service.tick();
      const client = await connect(env);
      clients.push(client);
      expect(
        await client.callTool({
          name: "list_automation_schedules",
          arguments: { limit: 1 },
        }),
      ).toMatchObject({ structuredContent: { result: [{ id: schedule.id }] } });
      expect(
        await client.callTool({
          name: "list_automation_schedules",
          arguments: { limit: 6 },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      const retry = { id: schedule.id, expectedRevision: 1 };
      const repeated = await client.callTool({
        name: "set_automation_enabled",
        arguments: { ...retry, enabled: true },
      });
      expect(repeated).toMatchObject({
        isError: true,
        structuredContent: {
          code: "policy_approval_required",
          approvalId: expect.any(String),
        },
      });
      expect(JSON.stringify(repeated)).not.toContain(
        "review-automation-history",
      );
      const replay = spawnSync(process.execPath, [cli, "enable"], {
        env: { ...process.env, ...env },
        encoding: "utf8",
        input: JSON.stringify(retry),
        timeout: processTimeout(10_000),
      });
      expect(replay.status).toBe(1);
      expect(replay.stdout).toBe("");
      expect(JSON.parse(replay.stderr)).toMatchObject({
        code: "policy_approval_required",
        approvalId: replyId(repeated, "approvalId"),
      });
      expect(service.inspect(schedule.id)?.schedule.revision).toBe(1);
      const input = { id: schedule.id, limit: 1 };
      const pending = await client.callTool({
        name: "inspect_automation_schedule",
        arguments: input,
      });
      expect(pending).toMatchObject({
        isError: true,
        structuredContent: {
          code: "policy_approval_required",
          approvalId: expect.any(String),
        },
      });
      expect(JSON.stringify(pending)).not.toContain("retained receipt");
      const id = replyId(pending, "approvalId");
      const url = `${sentinel.url}/v1/approvals/${id}`;
      const headers = { authorization: `Bearer ${sentinel.operator}` };
      const approval = await (await fetch(url, { headers })).json();
      expect(approval.request.parameters.query).toMatchObject({
        schedule_id: schedule.id,
        revision: 1,
        after: 0,
        limit: 1,
        page_digest: expect.any(String),
      });
      expect(JSON.stringify(approval)).not.toContain("retained receipt");
      expect(
        (
          await fetch(`${url}/review`, {
            method: "POST",
            headers: { ...headers, "content-type": "application/json" },
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      const approved = {
        ...env,
        CONDUCTOR_SENTINEL_APPROVAL_OPERATION:
          approval.request.parameters.operation_key,
        CONDUCTOR_SENTINEL_APPROVAL_ID: String(id),
      };
      const inspect = (query: typeof input) =>
        spawnSync(process.execPath, [cli, "inspect"], {
          env: { ...process.env, ...approved },
          encoding: "utf8",
          input: JSON.stringify(query),
          timeout: processTimeout(10_000),
        });
      const differentPage = inspect({ ...input, limit: 2 });
      expect(differentPage.status).toBe(1);
      expect(JSON.parse(differentPage.stderr)).toMatchObject({
        code: "policy_denied",
      });
      expect(differentPage.stdout).toBe("");
      const exact = inspect(input);
      expect(exact.status).toBe(0);
      expect(JSON.parse(exact.stdout)).toMatchObject({
        schedule: { id: schedule.id, revision: 1 },
        occurrences: [{ receipt: "retained receipt" }],
      });
      const outside = await connect({
        ...approved,
        CONDUCTOR_AUTOMATION_SCOPE: "automation:other",
      });
      clients.push(outside);
      expect(
        await outside.callTool({
          name: "inspect_automation_schedule",
          arguments: input,
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      service.setEnabled(schedule.id, 1, false);
      const changed = inspect(input);
      expect(changed.status).toBe(1);
      expect(JSON.parse(changed.stderr)).toMatchObject({
        code: "policy_denied",
      });
      expect(changed.stdout).toBe("");
    } finally {
      await Promise.all(clients.map((client) => client.close()));
      service.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  processTimeout(30_000),
);

it.skipIf(!irCli || !sentinelPython)(
  "retains the exact rolling spend threshold across MCP and CLI",
  async () => {
    if (!irCli) throw new Error("Set the IR fixture binary.");
    const root = await mkdtemp(join(tmpdir(), "automation-rolling-spend-"));
    const sentinel = await startSentinel(root);
    const scope = "automation:rolling-mcp";
    const directory = join(root, "definitions");
    const definitions = openLocalWorkflowDefinitions({
      directory,
      scope,
      irCliPath: irCli,
    });
    const env = {
      CONDUCTOR_MCP_GROUPS: "automation",
      CONDUCTOR_STATE_DIR: join(root, "state"),
      CONDUCTOR_AUTOMATION_SCOPE: scope,
      CONDUCTOR_WORKFLOW_SCOPE: scope,
      CONDUCTOR_WORKFLOW_DEFINITIONS_HOME: directory,
      CONDUCTOR_IR_CLI: irCli,
      WORKFLOW_RUNNER_HOME: join(root, "runner"),
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
    };
    let client: Client | undefined;
    try {
      await installScheduleReview(root);
      const publish = (name: string) =>
        definitions.publish({
          definitionId: "rolling-spend",
          source: JSON.stringify({
            ir_version: "0.1",
            name,
            inputs: {},
            body: { kind: "sequence", steps: [] },
            outputs: {},
          }),
        });
      const { reference } = await publish("rolling-spend-fixture");
      const threshold = {
        metric: "cost",
        period: "rolling",
        window_seconds: 900,
        percent: 20,
      };
      client = await connect(env);
      const created = await client.callTool({
        name: "create_automation_schedule",
        arguments: {
          key: "rolling-spend",
          timing: { at: 10, intervalSeconds: 30 },
          target: {
            kind: "workflow",
            reference: reference.definitionId,
            input: { definition: reference },
          },
          suspendOnBudget: threshold,
        },
      });
      expect(created).toMatchObject({
        structuredContent: {
          id: expect.any(String),
          suspendOnBudget: { projectId: "fixture-project", threshold },
        },
      });
      const cli = fileURLToPath(
        new URL(
          "../packages/orchestration/automation-host/dist/cli.js",
          import.meta.url,
        ),
      );
      const inspected = spawnSync(process.execPath, [cli, "inspect"], {
        env: { ...process.env, ...env },
        encoding: "utf8",
        input: JSON.stringify({
          id: replyId(created, "id"),
        }),
        timeout: processTimeout(10_000),
      });
      expect(inspected.status, inspected.stderr).toBe(0);
      expect(JSON.parse(inspected.stdout)).toMatchObject({
        schedule: created.structuredContent,
      });

      const next = (await publish("replacement")).reference;
      const edit = {
        id: replyId(created, "id"),
        expectedRevision: 1,
        target: {
          kind: "workflow",
          reference: reference.definitionId,
          input: { definition: next },
        },
      };
      const pending = await client.callTool({
        name: "revise_automation_schedule",
        arguments: edit,
      });
      expect(pending).toMatchObject({
        isError: true,
        structuredContent: {
          code: "policy_approval_required",
          approvalId: expect.any(String),
        },
      });
      const url = `${sentinel.url}/v1/approvals/${replyId(pending, "approvalId")}`;
      const headers = { authorization: `Bearer ${sentinel.operator}` };
      const approval = await (await fetch(url, { headers })).json();
      expect(approval.request.parameters).toMatchObject({
        previous_workflow_digest: reference.digest,
        workflow_digest: next.digest,
        target_changed: true,
        trigger_may_expand: false,
        project_budget_threshold: {
          project_id: "fixture-project",
          ...threshold,
        },
      });
      expect(
        (
          await fetch(`${url}/review`, {
            method: "POST",
            headers: { ...headers, "content-type": "application/json" },
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      const revise = (definition: typeof next) =>
        spawnSync(process.execPath, [cli, "revise"], {
          env: {
            ...process.env,
            ...env,
            CONDUCTOR_SENTINEL_APPROVAL_OPERATION:
              approval.request.parameters.operation_key,
            CONDUCTOR_SENTINEL_APPROVAL_ID: approval.approval_id,
          },
          encoding: "utf8",
          timeout: processTimeout(15_000),
          input: JSON.stringify({
            ...edit,
            target: { ...edit.target, input: { definition } },
          }),
        });
      const unrelated = revise((await publish("unreviewed")).reference);
      expect(unrelated.status).toBe(1);
      expect(JSON.parse(unrelated.stderr)).toMatchObject({
        code: "policy_denied",
      });
      const accepted = revise(next);
      expect(accepted.status, accepted.stderr).toBe(0);
      expect(JSON.parse(accepted.stdout)).toMatchObject({
        revision: 2,
        target: edit.target,
        suspendOnBudget: { threshold },
      });
    } finally {
      await client?.close();
      definitions.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  processTimeout(35_000),
);

it.skipIf(!irCli)(
  "uses scoped IR authoring and retains one automation across SDK reconnects",
  async () => {
    if (!irCli) throw new Error("Set the IR fixture binary.");
    const root = await mkdtemp(join(tmpdir(), "orchestration-mcp-"));
    const scope = "mcp:fixture";
    const directory = join(root, "definitions");
    const env = {
      CONDUCTOR_MCP_GROUPS: "authoring,automation",
      CONDUCTOR_STATE_DIR: join(root, "state"),
      CONDUCTOR_AUTOMATION_SCOPE: scope,
      CONDUCTOR_WORKFLOW_SCOPE: scope,
      CONDUCTOR_WORKFLOW_DEFINITIONS_HOME: directory,
      CONDUCTOR_IR_CLI: irCli,
      WORKFLOW_RUNNER_HOME: join(root, "runner"),
    };
    const clients: Client[] = [];
    const attach = async (overrides: Record<string, string> = {}) => {
      const client = await connect({ ...env, ...overrides });
      clients.push(client);
      return client;
    };
    try {
      const client = await attach();
      expect(
        (await client.listTools()).tools.map(({ name }) => name),
      ).not.toContain("publish_workflow_definition");
      const source = JSON.stringify({
        ir_version: "0.1",
        name: "fixture",
        inputs: {},
        body: { kind: "sequence", steps: [] },
        outputs: {},
      });
      expect(
        await client.callTool({
          name: "list_workflow_catalogs",
          arguments: {},
        }),
      ).toMatchObject({ structuredContent: { result: expect.any(Array) } });
      expect(
        await client.callTool({
          name: "validate_workflow_draft",
          arguments: { source },
        }),
      ).toMatchObject({ structuredContent: { valid: true } });
      expect(
        await client.callTool({
          name: "validate_workflow_draft",
          arguments: { source: "{" },
        }),
      ).toMatchObject({
        structuredContent: { valid: false, diagnostics: expect.any(Array) },
      });
      expect(
        await client.callTool({
          name: "validate_workflow_draft",
          arguments: { source: " ".repeat(1_048_577) },
        }),
      ).toMatchObject({ isError: true });
      const example = await client.callTool({
        name: "get_workflow_example",
        arguments: { variant: "branch-python" },
      });
      const compiled = await client.callTool({
        name: "compile_workflow_draft",
        arguments: {
          source: await readFile(
            new URL(
              "../workflow/ir/examples/branching/workflow.py",
              import.meta.url,
            ),
            "utf8",
          ),
          filename: "branch.py",
        },
      });
      expect(compiled.structuredContent).toMatchObject({
        document: example.structuredContent,
        source_map: { "/body/steps/1/then/steps/0": { file: "branch.py" } },
      });
      const publisher = await attach({
        CONDUCTOR_MCP_PUBLISH_DEFINITIONS: "1",
      });
      const published = await publisher.callTool({
        name: "publish_workflow_definition",
        arguments: { definitionId: "fixture", source },
      });
      const reference = replyField(published, "reference");
      if (!reference || typeof reference !== "object")
        throw new Error("Missing definition reference.");
      expect(reference).toMatchObject({
        scope,
        definitionId: "fixture",
        digest: expect.any(String),
      });
      const store = openLocalWorkflowDefinitions({
        directory,
        scope,
        irCliPath: irCli,
      });
      try {
        expect(await store.list()).toMatchObject({
          revisions: [published.structuredContent],
        });
      } finally {
        store.close();
      }
      const request = {
        name: "create_automation_schedule",
        arguments: {
          key: "retain",
          timing: {
            at: 0,
            intervalSeconds: 30,
            missed: { mode: "replay", limit: 2 },
          },
          target: {
            kind: "workflow",
            reference: "fixture",
            input: { definition: reference },
          },
        },
      };
      const first = await client.callTool(request);
      expect(first).toMatchObject({
        structuredContent: {
          revision: 1,
          requestKey: "retain",
          missed: { mode: "replay", limit: 2 },
        },
      });
      const id = replyId(first, "id");
      expect(id).toEqual(expect.any(String));
      await client.close();
      const reopened = await attach();
      expect(await reopened.callTool(request)).toEqual(first);
      expect(
        await reopened.callTool({
          ...request,
          arguments: {
            ...request.arguments,
            timing: {
              ...request.arguments.timing,
              missed: { mode: "replay", limit: 3 },
            },
          },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "conflict" },
      });
      expect(
        await reopened.callTool({
          name: "set_automation_enabled",
          arguments: { id, expectedRevision: 1, enabled: false },
        }),
      ).toMatchObject({
        structuredContent: { id, revision: 2, enabled: false },
      });
      expect(
        await reopened.callTool({
          name: "set_automation_enabled",
          arguments: { id, expectedRevision: 1, enabled: true },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "revision_conflict" },
      });
      const outside = await attach({
        CONDUCTOR_AUTOMATION_SCOPE: "mcp:outside",
        CONDUCTOR_WORKFLOW_SCOPE: "mcp:outside",
      });
      expect(
        await outside.callTool({
          name: "inspect_automation_schedule",
          arguments: { id },
        }),
      ).toMatchObject({ structuredContent: { result: null } });
      expect(
        await outside.callTool({
          name: "cancel_automation_schedule",
          arguments: { id, expectedRevision: 2 },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "not_found" },
      });
      expect(
        await outside.callTool({
          name: "resolve_workflow_definition",
          arguments: { reference },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "definition_scope" },
      });
    } finally {
      for (const client of clients.reverse()) await client.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  processTimeout(30_000),
);

it("classifies protected effects in both branch arms and distrusts custom verifier catalogs", async () => {
  const branch = JSON.parse(
    await readFile(
      new URL(
        "../workflow/ir/examples/branching/workflow.json",
        import.meta.url,
      ),
      "utf8",
    ),
  );
  expect(publicationEffects(branch, "bundled")).toMatchObject({
    branches: 1,
    local_checks: 4,
    protected: false,
  });
  expect(publicationEffects(branch, "custom")).toMatchObject({
    branches: 1,
    local_checks: 0,
    other: 4,
    protected: true,
  });
  const choice = branch.body.steps[1];
  choice.else.steps[0].operation.id = "aixand.project.chat";
  choice.then.steps[0].operation.id = "carrier.human.deliver";
  expect(publicationEffects(branch, "bundled")).toMatchObject({
    branches: 1,
    local_checks: 2,
    other: 1,
    chats: 1,
    protected: true,
  });
  choice.else.steps[0].kind = "unrecognized";
  expect(() => publicationEffects(branch, "bundled")).toThrow(/classify/u);
});

it.skipIf(!irCli || !sentinelPython)(
  "reviews protected Suite template changes before saving the exact revision",
  async () => {
    if (!irCli) throw new Error("Configure the Workflow IR CLI.");
    const directory = await mkdtemp(join(tmpdir(), "template-policy-"));
    const sentinel = await startSentinel(directory);
    try {
      const database = join(directory, "auth.db");
      const scope = `suite-workspace:${createHash("sha256").update(database).digest("hex")}`;
      installPublicationPolicy(directory, "workflow.template.save", scope);
      for (const [name, value] of Object.entries({
        AIXAND_AUTH_DATABASE: database,
        SUITE_CONDUCTOR_DEFINITIONS_HOME: directory,
        SUITE_CONDUCTOR_IR_CLI: irCli,
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      }))
        vi.stubEnv(name, value);
      const request = {
        name: "workflow-save",
        key: "new-template",
        title: "Review",
        workflow: {
          format: "aixand.chat-workflow",
          version: 2,
          delivery_step: "review",
          steps: [
            {
              id: "review",
              title: "Read",
              instruction: "private instructions",
            },
          ],
        },
      };
      const save = (input: unknown) =>
        runSuiteWorkflowLibrary(suiteLibraryCommand.parse(input), directory);
      const pending = await save(request).catch((error) => error);
      expect(pending).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      const url = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const view = await (await fetch(url, { headers })).json();
      expect(view.request.context).toMatchObject({
        conductor_scope: scope,
        format: "aixand.chat-workflow",
        publication_effects: { source: "template", chats: 1, protected: true },
      });
      expect(JSON.stringify(view)).not.toContain("private instructions");
      expect(
        (
          await fetch(`${url}/review`, {
            method: "POST",
            headers,
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      const saved = await save(request);
      expect(saved).toMatchObject({
        revision: 1,
        reference: { digest: view.request.context.definition_digest },
        policyDecisionId: expect.any(String),
      });
      if (!saved || !("id" in saved))
        throw new Error("Missing saved workflow.");
      const change = {
        ...request,
        key: "change-access",
        workflowId: saved.id,
        expectedRevision: 1,
        workflow: { ...request.workflow, require_explicit_access: true },
      };
      const next = await save(change).catch((error) => error);
      expect(next).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      expect(next.decision.approval_id).not.toBe(pending.decision.approval_id);
      const graph = JSON.parse(
        await readFile(
          new URL(
            "../workflow/ir/examples/branching/workflow.json",
            import.meta.url,
          ),
          "utf8",
        ),
      );
      const graphPending = await save({
        ...request,
        key: "new-graph",
        workflow: {
          format: "aixand.workflow-graph",
          version: 2,
          workflow: graph,
          dependencies: {},
          groups: {},
          context: { provider: "private-provider" },
        },
      }).catch((error) => error);
      expect(graphPending).toMatchObject({ code: "policy_approval_required" });
      const graphView = await (
        await fetch(
          `${sentinel.url}/v1/approvals/${graphPending.decision.approval_id}`,
          { headers },
        )
      ).json();
      expect(graphView.request.context.publication_effects).toMatchObject({
        source: "template",
        branches: 1,
        other: 4,
        protected: true,
      });
      expect(JSON.stringify(graphView)).not.toContain("private-provider");
    } finally {
      vi.unstubAllEnvs();
      await sentinel.close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  20000,
);

it.skipIf(!irCli || !sentinelPython)(
  "separates draft preparation from publication for authenticated MCP clients",
  async () => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure Sentinel and Workflow IR.");
    const directory = await mkdtemp(join(tmpdir(), "draft-policy-"));
    const sentinel = await startSentinel(directory);
    const clients: Client[] = [];
    const scope = "authoring:fixture";
    try {
      installPublicationPolicy(directory, "workflow.definition.publish", scope);
      const grant = execFileSync(sentinelPython, [
        "-m",
        "sentinel.cli",
        "policy",
        "grant-workflow-author",
        "--project",
        "fixture-project",
        "--actor",
        "editor",
        "--scope",
        scope,
        "--language",
        "json",
        "--language",
        "python",
        "--max-bytes",
        "8192",
      ]);
      const editorToken = execFileSync(
        sentinelPython,
        [
          "-c",
          `import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
doc = json.load(sys.stdin)
draft = s.save_draft(doc)
s.publish(doc["id"], expected_generation=draft["draft_generation"])
print(s.issue_credential("fixture-project", "editor", "client")["token"])`,
          join(directory, "sentinel.sqlite3"),
        ],
        { input: grant, encoding: "utf8" },
      ).trim();
      const attach = async (
        actor: "editor" | "fixture-actor",
        options: Record<string, string> = {},
      ) => {
        const client = await connect({
          CONDUCTOR_MCP_GROUPS: "authoring",
          CONDUCTOR_IR_CLI: irCli,
          CONDUCTOR_WORKFLOW_DEFINITIONS_HOME: directory,
          CONDUCTOR_WORKFLOW_SCOPE: scope,
          CONDUCTOR_MCP_PUBLISH_DEFINITIONS: "1",
          CONDUCTOR_SENTINEL_URL: sentinel.url,
          CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          CONDUCTOR_SENTINEL_ACTOR: actor,
          CONDUCTOR_SENTINEL_TOKEN:
            actor === "editor" ? editorToken : sentinel.client,
          ...options,
        });
        clients.push(client);
        return client;
      };
      const editor = await attach("editor");
      const publisher = await attach("fixture-actor");
      const source = await readFile(
        new URL(
          "../workflow/ir/examples/branching/workflow.json",
          import.meta.url,
        ),
        "utf8",
      );
      const validate = {
        name: "validate_workflow_draft",
        arguments: { source },
      };
      const compile = {
        name: "compile_workflow_draft",
        arguments: {
          source: await readFile(
            new URL(
              "../workflow/ir/examples/branching/workflow.py",
              import.meta.url,
            ),
            "utf8",
          ),
          filename: "private-source.py",
        },
      };
      const denied = {
        isError: true,
        structuredContent: { code: "policy_denied" },
      };
      expect(await editor.callTool(validate)).toMatchObject({
        structuredContent: { valid: true },
      });
      expect(await editor.callTool(compile)).toMatchObject({
        structuredContent: { document: expect.any(Object) },
      });
      expect(
        await editor.callTool({
          ...validate,
          arguments: { source: "界".repeat(2731) },
        }),
      ).toMatchObject(denied);
      expect(await publisher.callTool(validate)).toMatchObject(denied);
      expect(await publisher.callTool(compile)).toMatchObject(denied);
      const publish = {
        name: "publish_workflow_definition",
        arguments: {
          definitionId: "reviewed",
          key: "publish-draft",
          source,
        },
      };
      expect(await editor.callTool(publish)).toMatchObject(denied);
      expect(await publisher.callTool(publish)).toMatchObject({
        structuredContent: { policyDecisionId: expect.any(String) },
      });
      const other = await attach("editor", {
        CONDUCTOR_WORKFLOW_DEFINITIONS_HOME: "",
        CONDUCTOR_WORKFLOW_SCOPE: "authoring:other",
        CONDUCTOR_IR_CLI: join(directory, "missing-compiler"),
      });
      expect(await other.callTool(validate)).toMatchObject(denied);
      const unscoped = await attach("editor", { CONDUCTOR_WORKFLOW_SCOPE: "" });
      expect(await unscoped.callTool(compile)).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_unavailable" },
      });
    } finally {
      await Promise.all(clients.map((client) => client.close()));
      await sentinel.close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  processTimeout(40_000),
);
