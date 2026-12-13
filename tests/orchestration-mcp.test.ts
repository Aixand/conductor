import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it } from "vitest";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";

const entry = fileURLToPath(
  new URL("../packages/mcps/dist/orchestration.js", import.meta.url),
);
const irCli = process.env.CONDUCTOR_IR_CLI;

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
      const reference = published.structuredContent?.reference;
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
          timing: { at: 0 },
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
        },
      });
      const id = first.structuredContent?.id;
      expect(id).toEqual(expect.any(String));
      await client.close();
      const reopened = await attach();
      expect(await reopened.callTool(request)).toEqual(first);
      expect(
        await reopened.callTool({
          ...request,
          arguments: { ...request.arguments, timing: { at: 20 } },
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
);
