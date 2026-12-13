import { execFileSync, spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it } from "vitest";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import { conversationOperations } from "../packages/orchestration/operation-management/dist/sources.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;

it.skipIf(!python || !suite || process.platform === "win32")(
  "recovers dropped launch and send replies across the real Suite host restart",
  async () => {
    if (!python || !suite)
      throw new Error("Configure the Suite conversation fixture.");
    const stateDirectory = await mkdtemp(join(tmpdir(), "conductor-real-"));
    const fixture = fileURLToPath(
      new URL("./fixtures/manager-host.py", import.meta.url),
    );
    const cli = fileURLToPath(
      new URL(
        "../packages/orchestration/conversation/dist/cli.js",
        import.meta.url,
      ),
    );
    const child = spawn(python, ["-B", fixture, suite], {
      stdio: ["pipe", "pipe", "inherit"],
      env: {
        ...process.env,
        SUITE_CONDUCTOR_CLI: cli,
        SUITE_CONDUCTOR_NODE: process.execPath,
      },
    });
    const exited = new Promise<number | null>((resolve, reject) => {
      child.once("close", resolve);
      child.once("error", reject);
    });
    const lines = createInterface({ input: child.stdout })[
      Symbol.asyncIterator
    ]();
    let service: ConversationService | undefined;
    async function next() {
      const line = await lines.next();
      if (line.done)
        throw new Error("The Suite conversation fixture exited unexpectedly.");
      return JSON.parse(line.value);
    }
    async function fixtureCommand(command: string) {
      child.stdin.write(`${command}\n`);
      const result = await next();
      expect(result.command).toBe(command);
      return result.launches;
    }

    try {
      const { descriptor, workspace, projectId } = await next();
      service = await ConversationService.open({
        owner: await ManagerHost.connect(descriptor, 5_000),
        stateDirectory,
        workspace,
      });
      const start = {
        provider: "codex",
        environmentId: "fixture-env",
        operationId: "start",
        cwd: ".",
      } as const;
      await fixtureCommand("drop-reply");
      const launch = await service.start(start);
      expect(launch.status).toBe("uncertain");
      const first = await service.inspectOperation(start.operationId);
      expect(first.status).toBe("completed");
      if (!first.conversationId)
        throw new Error("The owner returned no conversation binding.");

      const send = {
        operationId: "message",
        conversationId: first.conversationId,
        text: "Hello",
      };
      await fixtureCommand("drop-reply");
      const attempt = await service.send(send);
      expect(attempt.status).toBe("uncertain");
      service.close();
      service = undefined;

      expect(await fixtureCommand("restart")).toBe(1);
      service = await ConversationService.open({
        owner: await ManagerHost.connect(descriptor, 5_000),
        stateDirectory,
        workspace,
      });
      expect(await service.start(start)).toMatchObject({
        conversationId: first.conversationId,
        ownerOperationId: launch.ownerOperationId,
      });
      const sent = await service.inspectOperation(send.operationId);
      expect(sent).toMatchObject({
        status: "accepted",
        ownerOperationId: attempt.ownerOperationId,
      });
      const { turnId } = sent;
      if (!turnId) throw new Error("The owner returned no turn ID.");
      const reopened = service;
      await expect
        .poll(() => reopened.result(send.conversationId, turnId), {
          timeout: 4_000,
        })
        .toMatchObject({ final_text: "Hello" });
      expect(await reopened.send(send)).toMatchObject({ turnId });

      const output = execFileSync(process.execPath, [cli, "result"], {
        encoding: "utf8",
        input: JSON.stringify({ conversationId: send.conversationId, turnId }),
        timeout: 5_000,
        env: {
          ...process.env,
          CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
          CONDUCTOR_STATE_DIR: stateDirectory,
          CONDUCTOR_WORKSPACE: workspace,
        },
      });
      expect(JSON.parse(output)).toMatchObject({ final_text: "Hello" });
      const operations = new OperationManagement({
        directory: stateDirectory,
        scope: "activity:conversations",
        sources: [conversationOperations(reopened)],
      });
      try {
        const recorded = operations
          .list({ kind: "conversation" })
          .operations.find((entry) => entry.key === send.operationId);
        if (!recorded) throw new Error("Expected a retained send operation.");
        expect(recorded).toMatchObject({ admitted: true, settled: false });
        expect(await operations.result({ id: recorded.id })).toMatchObject({
          operation: { id: recorded.id, phase: "completed" },
          result: { turn_id: turnId, final_text: "Hello" },
        });
      } finally {
        operations.close();
      }

      const mcp = fileURLToPath(
        new URL("../packages/mcps/dist/index.js", import.meta.url),
      );
      const client = new Client({
        name: "conductor-fixture",
        version: "1.0.0",
      });
      try {
        await client.connect(
          new StdioClientTransport({
            command: process.execPath,
            args: [mcp],
            env: {
              CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
              CONDUCTOR_STATE_DIR: stateDirectory,
              CONDUCTOR_WORKSPACE: workspace,
            },
          }),
        );
        expect(
          (await client.listTools()).tools.map((tool) => tool.name),
        ).toContain("start_conversation");
        expect(
          await client.callTool({
            name: "start_conversation",
            arguments: start,
          }),
        ).toMatchObject({
          structuredContent: {
            operationId: start.operationId,
            conversationId: first.conversationId,
            ownerOperationId: first.ownerOperationId,
          },
        });
        expect(
          await client.callTool({
            name: "start_conversation",
            arguments: { ...start, title: "Different intent" },
          }),
        ).toMatchObject({
          isError: true,
          structuredContent: { code: "conflict" },
        });
        const page = await client.callTool({
          name: "list_execution_operations",
          arguments: { limit: 1 },
        });
        expect(page.structuredContent).toMatchObject({
          operations: [{ operationId: start.operationId }],
          nextAfter: expect.any(Number),
        });
        expect(
          await client.callTool({
            name: "list_execution_operations",
            arguments: { after: page.structuredContent?.nextAfter, limit: 1 },
          }),
        ).toMatchObject({
          structuredContent: {
            operations: [{ operationId: send.operationId }],
          },
        });
        expect(
          await client.callTool({
            name: "wait_for_execution_operation",
            arguments: { operationId: start.operationId, timeoutMs: 1000 },
          }),
        ).toMatchObject({
          structuredContent: {
            timedOut: false,
            observation: { conversationId: first.conversationId },
          },
        });
        expect(
          await client.callTool({
            name: "get_conversation_result",
            arguments: {
              conversationId: send.conversationId,
              turnId,
            },
          }),
        ).toMatchObject({ structuredContent: { final_text: "Hello" } });
        expect(
          await client.callTool({
            name: "start_conversation",
            arguments: {
              ...start,
              operationId: "denied",
              cwd: "..",
            },
          }),
        ).toMatchObject({
          isError: true,
          structuredContent: { code: "workspace_scope" },
        });
      } finally {
        await client.close();
      }

      async function suiteRequest(
        command: object,
        remote = false,
        project = projectId,
      ) {
        child.stdin.write(
          `${JSON.stringify({ projectId: project, command, remote })}\n`,
        );
        return next();
      }
      const localLaunch = {
        name: "start",
        provider: "codex",
        environmentId: "fixture-env",
        operationId: "suite-start",
      };
      const suiteLaunch = await suiteRequest(localLaunch);
      expect(suiteLaunch).toMatchObject({ result: { status: "completed" } });
      const localConversation = suiteLaunch.result.conversationId;
      const localMessage = await suiteRequest({
        name: "send",
        operationId: "suite-send",
        conversationId: localConversation,
        text: "Suite message",
      });
      expect(localMessage).toMatchObject({ result: { status: "accepted" } });
      const suiteTurn = localMessage.result.turnId;
      const resume = {
        name: "resume",
        conversationId: localConversation,
        operationId: "suite-resume",
      };
      await fixtureCommand("drop-reply");
      expect(await suiteRequest(resume)).toMatchObject({
        result: { status: "uncertain" },
      });
      expect(
        await suiteRequest({
          name: "operation",
          operationId: resume.operationId,
        }),
      ).toMatchObject({
        result: { status: "completed", conversationId: localConversation },
      });
      expect(
        await suiteRequest({
          name: "attach",
          conversationId: localConversation,
        }),
      ).toMatchObject({
        result: { session_ref: { session_id: expect.any(String) } },
      });
      expect(
        await suiteRequest({
          name: "fork",
          conversationId: localConversation,
          operationId: "suite-fork",
        }),
      ).toMatchObject({ result: { status: "unsupported" } });
      expect(
        await suiteRequest(localLaunch, false, "unknown-project"),
      ).toMatchObject({ error: { code: "not_found" } });
      expect(await fixtureCommand("restart")).toBe(2);
      expect(await suiteRequest(localLaunch)).toEqual(suiteLaunch);
      await expect
        .poll(() =>
          suiteRequest({
            name: "result",
            conversationId: localConversation,
            turnId: suiteTurn,
          }),
        )
        .toMatchObject({ result: { final_text: "Suite message" } });
      const held = await suiteRequest({
        name: "send",
        operationId: "suite-hold",
        conversationId: localConversation,
        text: "hold",
      });
      const activeTurn = held.result.turnId;
      const capabilities = await suiteRequest({
        name: "capabilities",
        conversationId: localConversation,
      });
      if (capabilities.result.operations.steer.supported) {
        expect(
          await suiteRequest({
            name: "steer",
            operationId: "stale-steer",
            conversationId: localConversation,
            turnId: "older-turn",
            text: "Try the other approach",
          }),
        ).toMatchObject({ result: { status: "failed" } });
        expect(
          await suiteRequest({
            name: "steer",
            operationId: "exact-steer",
            conversationId: localConversation,
            turnId: activeTurn,
            text: "Continue with the revised instructions",
          }),
        ).toMatchObject({ result: { status: "completed" } });
      }
      const queueRequest = {
        name: "queue",
        operationId: "suite-queue",
        conversationId: localConversation,
        turnId: activeTurn,
        mode: "after_turn",
        text: "Run after the current turn",
      };
      await fixtureCommand("drop-reply");
      expect(await suiteRequest(queueRequest)).toMatchObject({
        result: { status: "uncertain" },
      });
      const queued = await suiteRequest({
        name: "operation",
        operationId: queueRequest.operationId,
      });
      expect(queued).toMatchObject({
        result: { status: "accepted", queueId: expect.any(String) },
      });
      expect(await suiteRequest(queueRequest)).toEqual(queued);
      expect(
        await suiteRequest({
          name: "interrupt",
          operationId: "suite-interrupt",
          conversationId: localConversation,
          turnId: activeTurn,
        }),
      ).toMatchObject({
        result: { status: expect.stringMatching(/accepted|completed/) },
      });
      await expect
        .poll(() =>
          suiteRequest({
            name: "result",
            conversationId: localConversation,
            turnId: activeTurn,
          }),
        )
        .toMatchObject({ result: { status: "cancelled" } });
      expect(
        await suiteRequest({
          name: "delivery",
          conversationId: localConversation,
          queueId: queued.result.queueId,
        }),
      ).toMatchObject({
        result: {
          item: { queue_id: queued.result.queueId },
          outcome: "not_dispatched",
        },
      });

      const member = {
        mode: "conversation",
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
      } as const;
      const batchRequest = {
        operationId: "real-batch",
        launches: [member, { ...member, resources: {} }],
      };
      const batch = await reopened.startParallel(batchRequest);
      expect(batch.members).toMatchObject([
        { status: "completed" },
        { status: "completed" },
      ]);
      expect(batch.members[0]?.conversationId).not.toBe(
        batch.members[1]?.conversationId,
      );
      expect(batch.members[1]?.resourceSnapshotRef).toMatch(/^sha256:/);
      expect(await reopened.startParallel(batchRequest)).toEqual(batch);

      const withResources = {
        ...localLaunch,
        operationId: "suite-resource",
        resources: { mcp: [{ publisher: "example", server: "tools" }] },
      };
      const captured = await suiteRequest(withResources);
      expect(captured).toMatchObject({
        result: {
          status: "completed",
          resourceSnapshotRef: expect.stringMatching(/^sha256:/),
        },
      });
      await fixtureCommand("edit-mcp");
      expect(await suiteRequest(withResources)).toEqual(captured);
      const missingServer = { publisher: "example", server: "unregistered" };
      const launchesBeforeResourceFailure = await fixtureCommand("drop-reply");
      const required = {
        ...localLaunch,
        operationId: "suite-required-resource",
        resources: { mcp: [missingServer] },
      };
      const requiredLostReply = await suiteRequest(required);
      expect(requiredLostReply).toMatchObject({
        result: { status: "uncertain" },
      });
      expect(await suiteRequest(required)).toMatchObject({
        result: { status: "failed", error: { code: "not_found" } },
      });
      expect(await fixtureCommand("drop-reply")).toBe(
        launchesBeforeResourceFailure,
      );
      const optional = {
        ...localLaunch,
        operationId: "suite-optional-resource",
        resources: { mcp: [{ ...missingServer, required: false }] },
      };
      expect(await suiteRequest(optional)).toMatchObject({
        result: { status: "uncertain" },
      });
      const optionalReceipt = await suiteRequest({
        name: "operation",
        operationId: optional.operationId,
      });
      expect(optionalReceipt).toMatchObject({
        result: {
          status: "completed",
          resourceWarnings: [
            { ...missingServer, kind: "mcp", skipped: "not_found" },
          ],
        },
      });
      expect(await suiteRequest(optional)).toEqual(optionalReceipt);

      const wrong = await suiteRequest(
        { ...localLaunch, operationId: "wrong-environment" },
        true,
      );
      expect(wrong).toMatchObject({ result: { status: "unsupported" } });
      const remoteLaunch = {
        ...localLaunch,
        environmentId: "original-env",
        operationId: "paired-launch",
      };
      await fixtureCommand("drop-remote-reply");
      const lostLaunch = await suiteRequest(remoteLaunch, true);
      expect(lostLaunch).toMatchObject({ result: { status: "uncertain" } });
      const launchLookup = {
        name: "operation",
        operationId: remoteLaunch.operationId,
      };
      await fixtureCommand("remote-offline");
      expect(await suiteRequest(launchLookup, true)).toMatchObject({
        result: { status: "uncertain", error: { code: "host_unavailable" } },
      });
      await fixtureCommand("remote-new-instance");
      expect(await suiteRequest(launchLookup, true)).toMatchObject({
        error: { code: "owner_changed" },
      });
      await fixtureCommand("remote-online");
      const paired = await suiteRequest(launchLookup, true);
      expect(paired).toMatchObject({ result: { status: "completed" } });
      const remoteConversation = paired.result.conversationId;
      const remoteMessage = {
        name: "send",
        operationId: "paired-send",
        conversationId: remoteConversation,
        text: "paired message",
      };
      await fixtureCommand("drop-remote-reply");
      expect(await suiteRequest(remoteMessage, true)).toMatchObject({
        result: { status: "uncertain" },
      });
      const remoteSend = await suiteRequest(
        { name: "operation", operationId: remoteMessage.operationId },
        true,
      );
      expect(remoteSend).toMatchObject({ result: { status: "accepted" } });
      const remoteTurn = remoteSend.result.turnId;
      await expect
        .poll(
          () =>
            suiteRequest(
              {
                name: "result",
                conversationId: remoteConversation,
                turnId: remoteTurn,
              },
              true,
            ),
          { timeout: 4_000 },
        )
        .toMatchObject({ result: { final_text: "paired message" } });
      expect(await suiteRequest(remoteLaunch, true)).toEqual(paired);
      expect(await suiteRequest(remoteMessage, true)).toEqual(remoteSend);

      const automation = fileURLToPath(
        new URL(
          "../packages/orchestration/automation-host/dist/cli.js",
          import.meta.url,
        ),
      );
      const invoke = (command: string, input: object = {}) =>
        JSON.parse(
          execFileSync(process.execPath, [automation, command], {
            input: JSON.stringify(input),
            encoding: "utf8",
            timeout: 10_000,
            env: {
              ...process.env,
              CONDUCTOR_AUTOMATION_SCOPE: "automation:fixture",
              CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
              CONDUCTOR_STATE_DIR: stateDirectory,
              CONDUCTOR_WORKSPACE: workspace,
              WORKFLOW_RUNNER_HOME: "",
            },
          }),
        );
      const launches = await fixtureCommand("launch-count");
      const schedule = invoke("create", {
        key: "scheduled-conversation",
        timing: { at: Date.now() - 1000 },
        target: {
          kind: "conversation",
          reference: start.environmentId,
          input: {
            provider: start.provider,
            environmentId: start.environmentId,
            cwd: start.cwd,
          },
        },
      });
      await fixtureCommand("disconnect-before-start");
      expect(invoke("tick")).toEqual({ processed: 1 });
      expect(invoke("inspect", { id: schedule.id })).toMatchObject({
        occurrences: [{ state: "uncertain" }],
      });
      expect(await fixtureCommand("launch-count")).toBe(launches);
      await fixtureCommand("drop-start-reply");
      await expect
        .poll(
          async () => {
            invoke("tick");
            return fixtureCommand("launch-count");
          },
          { timeout: 5000 },
        )
        .toBe(launches + 1);
      const observedLaunch = () => invoke("inspect", { id: schedule.id });
      await expect
        .poll(
          () => {
            invoke("tick");
            return observedLaunch();
          },
          { timeout: 5000 },
        )
        .toMatchObject({
          occurrences: [
            {
              state: "admitted",
              ownerState: "settled",
              receipt: {
                conversationId: expect.any(String),
                operationId: expect.stringMatching(/^automation:/),
              },
            },
          ],
        });
      const launchReceipt = observedLaunch().occurrences[0].receipt;
      const byReceipt = invoke("create", {
        key: "on-scheduled-receipt",
        target: schedule.target,
        event: {
          source: {
            kind: "conversation-receipt",
            reference: launchReceipt.operationId,
          },
          where: [{ op: "equals", path: ["status"], value: "failed" }],
        },
      });
      invoke("tick");
      expect(invoke("inspect", { id: byReceipt.id })).toMatchObject({
        occurrences: [
          {
            state: "skipped",
            receipt: { reason: "condition_false" },
            event: {
              data: {
                operationId: launchReceipt.operationId,
                conversationId: launchReceipt.conversationId,
                status: "completed",
              },
            },
          },
        ],
      });
      expect(await fixtureCommand("launch-count")).toBe(launches + 1);
    } finally {
      service?.close();
      child.stdin.end();
      const kill = setTimeout(() => child.kill("SIGTERM"), 5_000);
      try {
        expect(await exited).toBe(0);
      } finally {
        clearTimeout(kill);
        await rm(stateDirectory, { recursive: true, force: true });
      }
    }
  },
  60_000,
);
