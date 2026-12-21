import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  mkdtemp,
  readFile,
  realpath,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, it, vi } from "vitest";
import {
  type SentinelApproval,
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import {
  renderDigest,
  runtimeInstructions,
} from "./fixtures/runtime-instructions.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const windows = process.platform === "win32";

async function publishCatalogReviews(
  python: string,
  root: string,
  suiteChat = false,
  server = "",
) {
  await execute(python, [
    "-c",
    `import sys
from sentinel import Sentinel
from sentinel.mcp_capabilities import catalog_policy
s = Sentinel(sys.argv[1])
for operation, key in [('conversation.send', 'conversation-send-model'), ('conversation.queue_dispatch', 'conversation-queue-dispatch-quota')]:
    saved = s.get_policy(key)
    draft = s.save_draft(dict(schema_version=1, id=key, operation=operation, scope=dict(type='project', id='fixture-project'),
        rules=[dict(id='review-catalog', effect='REQUIRE_APPROVAL', independent_reviewer=True,
                    reason='Review the exact observed MCP tools.', when=dict(field='context.runtime_capabilities.provider', op='eq', value='codex'))]),
        expected_generation=saved['draft_generation'])
    s.publish(key, expected_generation=draft['draft_generation'])
    if sys.argv[2] == 'standalone':
        selected = dict(servers={sys.argv[3]: ['summarize_workspace']})
        policy = catalog_policy(selected, 'fixture-project', operation)
        snapshot = s.save_draft(policy)
        s.publish(policy['id'], expected_generation=snapshot['draft_generation'])
if sys.argv[2] == 'standalone':
    fork = catalog_policy(selected, 'fixture-project', 'conversation.fork')
    snapshot = s.save_draft(fork)
    s.publish(fork['id'], expected_generation=snapshot['draft_generation'])
if sys.argv[2] == 'suite':
    key = 'captured-fork-catalog'
    live = dict(all=[dict(field='context.source', op='eq', value='suite_chat_tool'),
                     dict(field='context.runtime_capabilities.provider', op='eq', value='codex'),
                     dict(field='context.mcp_inventory_tools', op='eq', value=1)])
    draft = s.save_draft(dict(schema_version=1, id=key, operation='conversation.fork',
        scope=dict(type='project', id='fixture-project'), rules=[
           dict(id='deny-unverified', effect='DENY', reason='Require a verified captured parent.', when={'not':live}),
           dict(id='review-fork', effect='REQUIRE_APPROVAL', independent_reviewer=True,
                reason='Review the exact parent before forking.', when=live)]))
    s.publish(key, expected_generation=draft['draft_generation'])
    key = 'conversation-quota'
    saved = s.get_policy(key)
    draft = s.save_draft(dict(schema_version=1, id=key, operation='conversation.start',
        scope=dict(type='project', id='fixture-project'),
        rules=[dict(id='allow-local-fixture-chat', effect='ALLOW', reason='Start the isolated Suite Chat.',
            when=dict(field='context.source', op='in', value=['suite_chat', 'suite_chat_tool', 'suite_chat_paired', 'suite_connect_project'])),
            dict(id='review-child-selection', effect='REQUIRE_APPROVAL', independent_reviewer=True,
                 reason='Review the MCP selection inherited by the captured worker.',
                 when=dict(field='context.suite_worker_mcp.selection_digest', op='exists'))]),
        expected_generation=saved['draft_generation'])
    s.publish(key, expected_generation=draft['draft_generation'])
    for action in ('inspect_operation', 'read_result'):
        key = 'paired-' + action.replace('_', '-')
        draft = s.save_draft(dict(schema_version=1, id=key, operation='conversation.' + action,
            scope=dict(type='project', id='fixture-project'),
            rules=[dict(id='review-project-read', effect='REQUIRE_APPROVAL', independent_reviewer=True,
                reason='Review the original paired project read.', when=dict(field='resource_id', op='exists'))]),
            expected_generation=0)
        s.publish(key, expected_generation=draft['draft_generation'])`,
    join(root, "sentinel.sqlite3"),
    suiteChat ? "suite" : "standalone",
    server,
  ]);
}

it(
  "requires fresh review when a native Codex MCP tool changes before handoff",
  async (context) => {
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    const codex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
    if (!python || !suite || !codex || !sentinelPython) return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "cti-"));
    const sentinel = await startSentinel(root, undefined, {
      conversationQueue: { limit: 3, timeout: 120 },
    });
    const fixture = spawn(
      python,
      [
        fileURLToPath(
          new URL("./fixtures/turn-spend-owner.py", import.meta.url),
        ),
        root,
        suite,
        codex,
        "--native-codex-binary",
        "--mcp-tool-inventory",
      ],
      {
        stdio: ["pipe", "pipe", "inherit"],
        env: { ...process.env, CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1" },
      },
    );
    const exited = new Promise<number | null>((resolve) =>
      fixture.once("close", resolve),
    );
    const output = createInterface({ input: fixture.stdout });
    let service: ConversationService | undefined;
    try {
      const ready = await output[Symbol.asyncIterator]().next();
      if (ready.done)
        throw new Error("The native fixture exited before it was ready.");
      const {
        descriptor,
        workspace,
        environmentId,
        mcpStore,
        mcpServer,
        catalogGeneration,
      } = JSON.parse(ready.value);
      const owner = await ManagerHost.connect(descriptor);
      const stateDirectory = join(root, "state");
      const starter = await ConversationService.open({
        owner,
        workspace,
        stateDirectory,
        resourceRoots: [root],
      });
      const { conversationId } = await starter
        .start({
          provider: "codex",
          environmentId,
          cwd: workspace,
          model: "gpt-5.4",
          operationId: "start-catalog-fixture",
          resources: {
            instructions: await runtimeInstructions(python, root),
            mcp: [
              {
                store: mcpStore,
                publisher: "catalog-fixture",
                server: "default",
              },
            ],
          },
        })
        .finally(() => starter.close());
      if (!conversationId)
        throw new Error("The native fixture did not return a conversation.");
      const observe = () =>
        owner.inspectConversationMcpTurnInventory(conversationId) as Promise<{
          digest: string;
          runtime_capabilities: Record<string, unknown>;
          tools: number;
          capabilities: { exposure_digest: string; definition_digest: string };
        }>;
      await expect
        .poll(() => observe().catch(() => null))
        .toMatchObject({ tools: 1 });
      const first = await observe();
      await writeFile(join(root, "check-launch-inputs"), "1");
      expect(first.capabilities).toMatchObject({
        required: 1,
        connected: 1,
        missing: 0,
      });
      expect(mcpServer).toMatch(/^agent_manager_managed_/);
      await publishCatalogReviews(sentinelPython, root, false, mcpServer);
      const open = (approval?: SentinelApproval, quotaMaxAge?: number) =>
        ConversationService.open({
          owner,
          stateDirectory,
          workspace,
          policy: new SentinelPolicy({
            url: sentinel.url,
            project: "fixture-project",
            actor: "fixture-actor",
            token: sentinel.client,
            mode: "enforce",
            approval,
          }),
          mcpToolInventory: true,
          quotaMaxAge,
        });
      service = await open();
      const active = service;
      const withApproval = async <T>(
        operationKey: string,
        approvalId: string,
        action: (client: ConversationService) => Promise<T>,
      ) => {
        const client = await open({ operationKey, approvalId });
        return action(client).finally(() => client.close());
      };
      const authorize = async (attempt: () => Promise<unknown>) => {
        const error = await attempt().catch((value: unknown) => value);
        expect(error).toBeInstanceOf(SentinelPolicyError);
        expect(error).toMatchObject({ code: "policy_approval_required" });
        const approvalId = (error as SentinelPolicyError).decision?.approval_id;
        if (!approvalId)
          throw new Error(
            "The inventory review did not identify the pending approval.",
          );
        const view = await fetch(`${sentinel.url}/v1/approvals/${approvalId}`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        const saved = await view.json();
        expect(saved.request.context.runtime_capabilities).toMatchObject({
          provider: "codex",
          permission_digest: expect.stringMatching(/^sha256:/u),
          instruction_delivery: "thread_accepted",
          instruction_digest: renderDigest,
          skill_count: 0,
        });
        expect(JSON.stringify(saved)).not.toContain("private-instructions");
        expect(saved.request.context.mcp_capabilities).toMatchObject({
          missing: 0,
          connected: 1,
        });
        expect(JSON.stringify(saved)).not.toContain("summarize_workspace");
        expect(JSON.stringify(saved)).not.toContain("inputSchema");
        const review = await fetch(
          `${sentinel.url}/v1/approvals/${approvalId}/review`,
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.operator}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution: "approved" }),
          },
        );
        expect(review.status).toBe(200);
        await review.body?.cancel();
        return approvalId;
      };
      const request = {
        conversationId,
        operationId: "inventory-race",
        text: "Use the reviewed inventory.",
      };
      const send = owner.send.bind(owner);
      const changeCatalog = async (generation: string) => {
        const previous = await observe();
        const next = `${catalogGeneration}.new`;
        await writeFile(next, generation);
        await rename(next, catalogGeneration);
        await expect
          .poll(async () => (await observe()).digest, { timeout: 15_000 })
          .not.toBe(previous.digest);
      };
      for (const generation of ["missing", "substitution", "extra"]) {
        await changeCatalog(generation);
        const changed = await observe();
        if (generation === "substitution")
          expect(changed.tools).toBe(first.tools);
        expect(changed.capabilities.exposure_digest).not.toBe(
          first.capabilities.exposure_digest,
        );
        await expect(
          active.send({ ...request, operationId: generation }),
        ).rejects.toMatchObject({ code: "policy_denied" });
      }
      await changeCatalog("first");
      expect((await observe()).capabilities).toEqual(first.capabilities);
      const inspect = owner.inspectConversationMcpTurnInventory.bind(owner);
      const changedPermissions = vi
        .spyOn(owner, "inspectConversationMcpTurnInventory")
        .mockImplementationOnce(async (id) => ({
          ...((await inspect(id)) as object),
          runtime_capabilities: {
            ...first.runtime_capabilities,
            provider: "opencode",
          },
        }));
      try {
        await expect(
          active.send({ ...request, operationId: "invalid-native-evidence" }),
        ).rejects.toMatchObject({ code: "mcp_inventory_unavailable" });
      } finally {
        changedPermissions.mockRestore();
      }
      const approval = await authorize(() => active.send(request));
      const swap = vi
        .spyOn(owner, "send")
        .mockImplementationOnce(async (input) => {
          expect(input.expectedMcpInventory).toBe(first.digest);
          await changeCatalog("second");
          return send(input);
        });
      try {
        expect(
          await withApproval(request.operationId, approval, (client) =>
            client.send(request),
          ),
        ).toMatchObject({
          status: "failed",
          error: { code: "mcp_inventory_changed" },
        });
      } finally {
        swap.mockRestore();
      }
      const modelLog = join(root, "model-requests.jsonl");
      await expect(readFile(modelLog, "utf8")).rejects.toMatchObject({
        code: "ENOENT",
      });
      const next = { ...request, operationId: "review-fresh-catalog" };
      const nextReview = await authorize(() => active.send(next));
      const accepted = await withApproval(
        next.operationId,
        nextReview,
        (client) => client.send(next),
      );
      expect(accepted).toMatchObject({
        status: "accepted",
        turnId: expect.any(String),
      });
      await expect
        .poll(() => owner.result(conversationId, accepted.turnId ?? ""), {
          timeout: 20_000,
        })
        .toMatchObject({ status: "completed" });
      expect(await active.send(next)).toMatchObject({
        turnId: accepted.turnId,
      });
      expect(
        (await readFile(modelLog, "utf8")).trim().split("\n"),
      ).toHaveLength(1);
      expect(JSON.parse(await readFile(modelLog, "utf8"))).toMatchObject({
        instructions: true,
      });
      const fork = {
        action: "fork" as const,
        conversationId,
        operationId: "catalog-fork",
      };
      const forkReview = await authorize(() => active.control(fork));
      const control = owner.control.bind(owner);
      const forkRace = vi
        .spyOn(owner, "control")
        .mockImplementationOnce(async (...args) => {
          await changeCatalog("first");
          return control(...args);
        });
      try {
        expect(
          await withApproval(fork.operationId, forkReview, (client) =>
            client.control(fork),
          ),
        ).toMatchObject({
          status: "failed",
          error: { code: "mcp_inventory_changed" },
        });
      } finally {
        forkRace.mockRestore();
      }
      const retryFork = { ...fork, operationId: "catalog-fork-retry" };
      const reviewedFork = await authorize(() => active.control(retryFork));
      const child = await withApproval(
        retryFork.operationId,
        reviewedFork,
        (client) => client.control(retryFork),
      );
      expect(child).toMatchObject({
        status: "completed",
        conversationId: expect.any(String),
      });
      expect((await active.control(retryFork)).conversationId).toBe(
        child.conversationId,
      );
      await changeCatalog("second");
      const command = {
        action: "command" as const,
        conversationId,
        operationId: "review-catalog-command",
        commandName: "recap",
      };
      const commandReview = await authorize(() => active.control(command));
      const hold = join(root, "hold-catalog-turn");
      await writeFile(hold, "");
      const commandTurn = await withApproval(
        command.operationId,
        commandReview,
        (client) => client.control(command),
      );
      expect(commandTurn).toMatchObject({
        status: "accepted",
        turnId: expect.any(String),
      });
      const queueOperationId = "retain-catalog-queue";
      try {
        expect(
          await active.control({
            action: "queue",
            conversationId,
            operationId: queueOperationId,
            turnId: commandTurn.turnId ?? "",
            text: "Deliver with the approved catalog.",
            mode: "after_turn",
          }),
        ).toMatchObject({ status: "accepted" });
        const withQuota = await open(undefined, 60);
        try {
          expect(
            await withQuota.control({
              action: "queue",
              conversationId,
              operationId: "retain-both-checks",
              turnId: commandTurn.turnId ?? "",
              text: "Wait for quota and inventory.",
              mode: "after_turn",
            }),
          ).toMatchObject({ status: "accepted" });
        } finally {
          withQuota.close();
        }
      } finally {
        await rm(hold);
      }
      await expect
        .poll(() => owner.result(conversationId, commandTurn.turnId ?? ""), {
          timeout: 20_000,
        })
        .toMatchObject({ status: "completed" });
      const queued = {
        conversationId,
        queueOperationId,
        operationId: "review-catalog-queue",
      };
      const queueReview = await authorize(() => active.dispatchQueue(queued));
      const dispatch = owner.dispatchQueue.bind(owner);
      const queueSwap = vi
        .spyOn(owner, "dispatchQueue")
        .mockImplementationOnce(async (input) => {
          await changeCatalog("third");
          return dispatch(input);
        });
      try {
        expect(
          await withApproval(queued.operationId, queueReview, (client) =>
            client.dispatchQueue(queued),
          ),
        ).toMatchObject({
          status: "failed",
          error: { code: "mcp_inventory_changed" },
        });
      } finally {
        queueSwap.mockRestore();
      }
      expect(
        (await readFile(modelLog, "utf8")).trim().split("\n"),
      ).toHaveLength(2);
      const freshQueue = {
        ...queued,
        operationId: "review-refreshed-catalog-queue",
      };
      const freshQueueReview = await authorize(() =>
        active.dispatchQueue(freshQueue),
      );
      const queuedTurn = await withApproval(
        freshQueue.operationId,
        freshQueueReview,
        (client) => client.dispatchQueue(freshQueue),
      );
      expect(queuedTurn).toMatchObject({
        status: "accepted",
        turnId: expect.any(String),
      });
      await expect
        .poll(() => owner.result(conversationId, queuedTurn.turnId ?? ""), {
          timeout: 20_000,
        })
        .toMatchObject({ status: "completed" });
      await expect(
        active.dispatchQueue({
          conversationId,
          queueOperationId: "retain-both-checks",
          operationId: "release-without-quota-config",
        }),
      ).rejects.toMatchObject({ code: "quota_evidence_unavailable" });
      expect(
        (await readFile(modelLog, "utf8")).trim().split("\n"),
      ).toHaveLength(3);
    } finally {
      service?.close();
      output.close();
      fixture.stdin.end();
      const result = await exited;
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
      expect(result).toBe(0);
    }
  },
  windows ? 160_000 : 65_000,
);

it.for(["local and captured", "paired Connect", "Connect project"])(
  "guards %s turns with the reviewed native Codex catalog",
  async (route, context) => {
    const project = route === "Connect project";
    const paired = route === "paired Connect";
    const chatId = paired ? randomUUID() : "catalog-chat";
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    const codex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
    if (!python || !suite || !codex || !sentinelPython) return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "bti-"));
    const sentinel = await startSentinel(root);
    const fixture = spawn(
      python,
      [
        fileURLToPath(
          new URL("./fixtures/turn-spend-owner.py", import.meta.url),
        ),
        root,
        suite,
        codex,
        "--native-codex-binary",
        "--mcp-tool-inventory",
      ],
      {
        stdio: ["pipe", "pipe", "inherit"],
        env: { ...process.env, CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1" },
      },
    );
    const exited = new Promise<number | null>((resolve) =>
      fixture.once("close", resolve),
    );
    const output = createInterface({ input: fixture.stdout });
    const chat = async (
      action: string,
      input: Record<string, unknown> = {},
      inventoryEnabled = true,
    ) => {
      const { stdout } = await execute(
        python,
        [
          fileURLToPath(
            new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
          ),
          root,
          suite,
          action,
          JSON.stringify(
            action === "paired-create" ? input : { chatId, ...input },
          ),
        ],
        {
          env: {
            ...process.env,
            CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1",
            SUITE_CONDUCTOR_CHAT_ROUTE: "1",
            SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE: paired ? "1" : "0",
            SUITE_CONDUCTOR_CAPTURED_TOOLS: "1",
            CONDUCTOR_FIXTURE_QUEUE_SWEEPS: "manual",
            SUITE_CONDUCTOR_NODE: process.execPath,
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_STATE_DIR: join(root, "suite-conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: project ? "1" : "0",
            CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY: inventoryEnabled ? "1" : "0",
          },
        },
      );
      return JSON.parse(stdout) as {
        error?: { code: string; message?: string };
        response?: {
          conversationId?: string;
          turnId?: string;
          child_operation_id?: string;
          operation?: unknown;
          error?: { code: string };
          result?: { result?: { turn_id?: string } };
        };
        startup?: { executionId: string };
        recovery?: {
          sentinel?: { approvalId?: string; approval?: { id: string } };
        };
        queue?: { messages: { id: string; text: string }[] };
        reviews?: { queueId: string; approvalId: string }[];
        turn?: string;
      };
    };
    const approve = async (approvalId: string | undefined) => {
      expect(approvalId).toEqual(expect.any(String));
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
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
    const modelLog = join(root, "model-requests.jsonl");
    const inferenceCount = async () => {
      try {
        return (await readFile(modelLog, "utf8")).trim().split("\n").length;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        return 0;
      }
    };
    const hold = join(root, "hold-catalog-turn");
    try {
      const ready = await output[Symbol.asyncIterator]().next();
      if (ready.done) throw new Error("The native fixture did not start.");
      const { mcpStore, workspace, environmentId } = JSON.parse(ready.value);
      await publishCatalogReviews(sentinelPython, root, true);
      if (project) {
        const relay = (
          command: Record<string, unknown>,
          options: Record<string, unknown> = {},
        ) => chat("project-relay", { command, ...options });
        const launch = await relay({
          name: "start",
          provider: "codex",
          environmentId,
          operationId: "project-start",
        });
        expect(launch).toMatchObject({
          response: { status: "completed", conversationId: expect.any(String) },
        });
        const conversationId = launch.response?.conversationId;
        const send = {
          name: "send",
          conversationId,
          operationId: "project-send",
          text: "Use the reviewed tools.",
        };
        const pending = await relay(send);
        expect(pending).toMatchObject({
          error: { code: "policy_approval_required" },
        });
        const approval = pending.recovery?.sentinel?.approvalId;
        await approve(approval);
        const mismatch = await relay(
          { ...send, text: "Unreviewed text." },
          { approval },
        );
        expect(mismatch.error).toMatchObject({
          code: "policy_denied",
          message: expect.stringContaining("approval_request_mismatch"),
        });
        const stale = { ...send, operationId: "stale-project-send" };
        const staleApproval = (await relay(stale)).recovery?.sentinel
          ?.approvalId;
        await approve(staleApproval);
        expect(
          await relay(send, { approval, newInstance: true }),
        ).toMatchObject({ error: { code: "pairing_changed" } });
        expect(await inferenceCount()).toBe(0);
        expect(
          await relay(send, { approval, fixtureGeneration: "second" }),
        ).toMatchObject({
          response: {
            status: "failed",
            error: { code: "mcp_inventory_changed" },
          },
          catalogChangedAtHandoff: true,
        });
        expect(await inferenceCount()).toBe(0);
        expect(
          (await relay(stale, { approval: staleApproval })).error,
        ).toMatchObject({
          code: "policy_denied",
          message: expect.stringContaining("approval_request_mismatch"),
        });
        expect(await inferenceCount()).toBe(0);
        const fresh = { ...send, operationId: "fresh-project-send" };
        const review = (await relay(fresh)).recovery?.sentinel?.approvalId;
        expect(review).not.toBe(approval);
        await approve(review);
        expect(
          await relay(fresh, { approval: review, loseReply: true }),
        ).toMatchObject({ response: { status: "uncertain" } });
        const lookup = { name: "operation", operationId: fresh.operationId };
        const held = await relay(lookup);
        expect(held.error?.code).toBe("policy_approval_required");
        const lookupApproval = held.recovery?.sentinel?.approvalId;
        await approve(lookupApproval);
        const recovered = await relay(lookup, { approval: lookupApproval });
        expect(recovered).toMatchObject({
          response: { status: "accepted", turnId: expect.any(String) },
        });
        await expect.poll(inferenceCount, { timeout: 20_000 }).toBe(1);
        const result = {
          name: "result",
          conversationId,
          turnId: recovered.response?.turnId,
        };
        const withheld = await relay(result);
        expect(withheld.error?.code).toBe("policy_approval_required");
        expect(withheld.response).toBeUndefined();
        const readApproval = withheld.recovery?.sentinel?.approvalId;
        await approve(readApproval);
        const wrongTurn = await relay(
          { ...result, turnId: "other-turn" },
          { approval: readApproval },
        );
        expect(wrongTurn.error).toMatchObject({
          code: "policy_denied",
          message: expect.stringContaining("approval_request_mismatch"),
        });
        expect(wrongTurn.response).toBeUndefined();
        expect(await relay(result, { approval: readApproval })).toMatchObject({
          response: { final_text: "Offline shared lifecycle verification." },
        });
        expect((await relay(fresh)).response).toEqual(recovered.response);
        expect(await inferenceCount()).toBe(1);
        return;
      }
      const resources = {
        mcp: {
          add: [
            {
              target: {
                kind: "managed",
                store: mcpStore,
                publisher_id: "catalog-fixture",
                server_id: "default",
              },
              required: true,
            },
          ],
        },
      };
      expect(
        paired
          ? await chat("paired-create", {
              key: chatId,
              remoteProfile: "work",
              cwd: workspace,
              mode: "chat",
              model: "gpt-5.4",
            })
          : await chat("chat-create", {
              key: chatId,
              profile: "work",
              model: "gpt-5.4",
              resources,
            }),
      ).toMatchObject({ response: { sessionConfirmed: true } });
      await expect
        .poll(() => chat("catalog-observe"), {
          timeout: 20_000,
        })
        .toEqual({
          digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
          servers: 1,
          tools: 1,
          runtime_capabilities: expect.objectContaining({
            provider: "codex",
            permission_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
          }),
          capabilities: expect.objectContaining({
            connected: 1,
            missing: 0,
            exposure_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
            definition_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
          }),
        });
      const send = { key: randomUUID(), text: "Use the reviewed tools." };
      const pending = await chat("chat-send", send);
      expect(pending.error?.code).toBe("policy_approval_required");
      await approve(pending.recovery?.sentinel?.approval?.id);
      expect(
        await chat("chat-send", { ...send, fixtureGeneration: "second" }),
      ).toMatchObject({
        error: { code: "mcp_inventory_changed" },
        catalogChangedAtHandoff: true,
      });
      expect(await inferenceCount()).toBe(0);

      const retry = { ...send, key: randomUUID() };
      const fresh = await chat("chat-send", retry);
      await approve(fresh.recovery?.sentinel?.approval?.id);
      await writeFile(hold, "");
      try {
        expect(await chat("chat-send", retry)).toMatchObject({
          turn: expect.any(String),
        });
        await expect.poll(inferenceCount, { timeout: 20_000 }).toBe(1);
        expect(
          await chat("chat-queue", {
            key: randomUUID(),
            text: "Deliver this once after the turn.",
          }),
        ).toMatchObject({
          queue: { messages: [{ text: "Deliver this once after the turn." }] },
        });
      } finally {
        await rm(hold, { force: true });
      }
      const readQueueReview = async () =>
        (await chat("catalog-sweep")).reviews?.[0]?.approvalId;
      const waitForReview = () =>
        expect
          .poll(readQueueReview, {
            timeout: 30_000,
          })
          .toEqual(expect.any(String));
      await waitForReview();
      const oldQueueApproval = await readQueueReview();
      await approve(oldQueueApproval);
      expect(
        await chat("catalog-sweep", { fixtureGeneration: "third" }, false),
      ).toMatchObject({ catalogChangedAtHandoff: true });
      expect(await inferenceCount()).toBe(1);
      expect(await chat("chat-open")).toMatchObject({
        queue: { messages: [{ text: "Deliver this once after the turn." }] },
      });
      await waitForReview();
      const freshQueueApproval = await readQueueReview();
      expect(freshQueueApproval).not.toBe(oldQueueApproval);
      await approve(freshQueueApproval);
      await chat("catalog-sweep");
      await expect.poll(inferenceCount, { timeout: 20_000 }).toBe(2);
      await expect
        .poll(() => chat("chat-open"), { timeout: 20_000 })
        .toMatchObject({
          status: "completed",
          queue: { messages: [] },
        });

      const command = { key: randomUUID(), command: "/recap" };
      const commandReview = await chat("chat-command", command);
      expect(commandReview.error?.code).toBe("policy_approval_required");
      await approve(commandReview.recovery?.sentinel?.approval?.id);
      expect(await chat("chat-command", command)).toMatchObject({
        turn: expect.any(String),
      });
      await expect.poll(inferenceCount, { timeout: 20_000 }).toBe(3);
      await chat("catalog-sweep");
      expect(await inferenceCount()).toBe(3);
      if (paired) {
        expect(await chat("chat-send", retry)).toMatchObject({
          status: "completed",
        });
        expect(await inferenceCount()).toBe(3);
        return;
      }
      expect(
        await chat("chat-create", {
          key: "capture-parent",
          profile: "work",
          model: "gpt-5.4",
          suiteTools: true,
          permissionMode: "workspace-write",
          resources,
        }),
      ).toMatchObject({ response: { sessionConfirmed: true } });
      const capture = (
        name: string,
        arguments_: Record<string, unknown>,
        options: Record<string, unknown> = {},
        inventoryEnabled = true,
      ) =>
        chat(
          "captured-tool",
          {
            parent: "capture-parent",
            name,
            arguments: arguments_,
            ...options,
          },
          inventoryEnabled,
        );
      const startCaptured = () =>
        capture("start_conversation", {
          operation_id: "capture-start",
          provider: "codex",
          environment_id: environmentId,
          cwd: workspace,
          settings: { model: "gpt-5.4" },
        });
      const startReview = await startCaptured();
      expect(startReview.error?.code).toBe("policy_approval_required");
      await approve(
        /Approval ID ([0-9a-f-]+)\./u.exec(
          startReview.error?.message ?? "",
        )?.[1],
      );
      const capturedStart = await startCaptured();
      expect(capturedStart.error).toBeUndefined();
      expect(
        capturedStart.response,
        capturedStart.response?.error?.code,
      ).toMatchObject({
        status: "completed",
        child_operation_id: expect.any(String),
      });
      const child = capturedStart.response?.child_operation_id;
      await expect
        .poll(() => chat("catalog-observe", { chatId: child }), {
          timeout: 20_000,
        })
        .toEqual({
          digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
          servers: 1,
          tools: 1,
          runtime_capabilities: expect.objectContaining({
            provider: "codex",
            permission_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
          }),
          capabilities: expect.objectContaining({
            connected: 1,
            missing: 0,
            exposure_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
            definition_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
          }),
        });
      const sendCaptured = (
        operation_id: string,
        options: Record<string, unknown> = {},
        inventoryEnabled = true,
      ) =>
        capture(
          "send_conversation_message",
          {
            operation_id,
            conversation_id: child,
            text: "Use the captured tool catalog.",
          },
          options,
          inventoryEnabled,
        );
      const capturedReview = async (key: string) => {
        const pending = await sendCaptured(key);
        expect(pending.error?.code).toBe("policy_approval_required");
        const approvalId = /Approval ID ([0-9a-f-]+)\./u.exec(
          pending.error?.message ?? "",
        )?.[1];
        await approve(approvalId);
      };
      await capturedReview("captured-old");
      expect(
        await sendCaptured(
          "captured-old",
          { fixtureGeneration: "fourth" },
          false,
        ),
      ).toMatchObject({
        response: {
          status: "failed",
          error: { code: "mcp_inventory_changed" },
        },
        catalogChangedAtHandoff: true,
      });
      expect(await inferenceCount()).toBe(3);
      const queueCaptured = (
        key: string,
        turn: string,
        options: Record<string, unknown> = {},
      ) =>
        capture(
          "queue_conversation_message",
          {
            operation_id: key,
            conversation_id: child,
            expected_turn_id: turn,
            mode: "after_turn",
            text: "A captured child follow-up.",
          },
          options,
        );
      const sweepCaptured = (fixtureGeneration?: string) =>
        chat(
          "catalog-captured-sweep",
          { chatId: child, fixtureGeneration },
          false,
        );
      const reviewCapturedQueue = async () => {
        let pending: string | undefined;
        await expect
          .poll(
            async () => {
              pending = (await sweepCaptured()).reviews?.[0]?.approvalId;
              return pending;
            },
            { timeout: 35_000 },
          )
          .toEqual(expect.any(String));
        await approve(pending);
        return pending;
      };

      await capturedReview("captured-fresh");
      await writeFile(hold, "");
      const capturedTurn = (await sendCaptured("captured-fresh")).response;
      expect(capturedTurn).toMatchObject({
        status: "completed",
        result: { result: { turn_id: expect.any(String) } },
      });
      const activeTurn = capturedTurn?.result?.result?.turn_id;
      if (!activeTurn)
        throw new Error("The captured child did not accept the turn.");
      await expect.poll(inferenceCount, { timeout: 20_000 }).toBe(4);
      expect(
        await queueCaptured("captured-queued", activeTurn, {
          fixtureLoseQueueReply: true,
        }),
      ).toMatchObject({ error: { code: "uncertain" } });
      const queuedCapture = (await queueCaptured("captured-queued", activeTurn))
        .response;
      expect(queuedCapture).toMatchObject({
        status: "completed",
        operation_id: "captured-queued",
        result: expect.any(Object),
      });
      expect(
        (await queueCaptured("captured-queued", activeTurn)).response,
      ).toEqual(queuedCapture);
      expect((await sendCaptured("captured-fresh")).response).toEqual(
        capturedTurn,
      );
      await rm(hold);
      const staleApproval = await reviewCapturedQueue();
      expect(await sweepCaptured("fifth")).toMatchObject({
        catalogChangedAtHandoff: true,
      });
      expect(await inferenceCount()).toBe(4);
      expect(await reviewCapturedQueue()).not.toBe(staleApproval);
      await sweepCaptured();
      await expect.poll(inferenceCount, { timeout: 20_000 }).toBe(5);
      expect(
        (
          await capture("inspect_execution_operation", {
            operation_id: "captured-queued",
          })
        ).response,
      ).toMatchObject({
        operation: queuedCapture,
        queue_release: { state: "dispatched" },
      });

      const reviewFork = async (operation_id: string) => {
        const args = { conversation_id: child, operation_id };
        const pending = await capture("fork_conversation", args);
        expect(pending, JSON.stringify(pending)).toMatchObject({
          error: { code: "policy_approval_required" },
        });
        await approve(
          /Approval ID ([0-9a-f-]+)\./u.exec(pending.error?.message ?? "")?.[1],
        );
        return args;
      };
      const stale = await reviewFork("captured-fork-stale");
      const drift = await capture("fork_conversation", stale, {
        fixtureGeneration: "sixth",
      });
      expect(drift, JSON.stringify(drift)).toMatchObject({
        catalogChangedAtHandoff: true,
        response: {
          status: "failed",
          error: { code: "mcp_inventory_changed" },
        },
      });
      const verified = await reviewFork("captured-fork-reviewed");
      const result = await capture("fork_conversation", verified);
      expect(result, JSON.stringify(result)).toMatchObject({
        response: {
          status: "completed",
          child_operation_id: expect.any(String),
        },
      });
      expect((await capture("fork_conversation", verified)).response).toEqual(
        result.response,
      );
      expect(await inferenceCount()).toBe(5);

      await capturedReview("captured-hold");
      await writeFile(hold, "");
      const busy = (await sendCaptured("captured-hold")).response?.result
        ?.result?.turn_id;
      if (!busy)
        throw new Error("The captured child did not accept its second turn.");
      await expect.poll(inferenceCount, { timeout: 20_000 }).toBe(6);
      expect(await queueCaptured("captured-queue-revoked", busy)).toMatchObject(
        {
          response: { status: "completed" },
        },
      );
      await rm(hold);
      await reviewCapturedQueue();
      await capturedReview("captured-revoked");
      expect(
        await sendCaptured("captured-revoked", {
          fixtureRevokeAtHandoff: true,
        }),
      ).toMatchObject({
        response: { status: "failed", error: { code: "unauthorized" } },
      });
      expect(
        (
          await capture("inspect_execution_operation", {
            operation_id: "captured-fresh",
          })
        ).response?.operation,
      ).toEqual(capturedTurn);
      await sweepCaptured();
      expect(
        (
          await capture("inspect_execution_operation", {
            operation_id: "captured-queue-revoked",
          })
        ).response,
      ).toMatchObject({
        queue_release: { state: "settled", detail: "authority_revoked" },
      });
      expect(await inferenceCount()).toBe(6);
    } finally {
      await rm(hold, { force: true });
      try {
        await chat(paired || project ? "paired-cleanup" : "cleanup");
      } finally {
        output.close();
        fixture.stdin.end();
        await exited;
        await sentinel.close();
        await rm(root, { recursive: true, force: true });
      }
    }
  },
  windows ? 295_000 : 130_000,
);
