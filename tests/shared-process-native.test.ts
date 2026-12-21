import { execFile, execFileSync, spawn } from "node:child_process";
import {
  mkdir,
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
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { hash } from "../packages/orchestration/conversation/dist/scope.js";
import {
  installSessionCloseReview,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const codex = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
const nativeCodex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
const windows = process.platform === "win32";
const wait = windows ? 45_000 : 20_000;
const execute = promisify(execFile);

type Reviews = { conversationId: string; approvalId: string }[];
type Roster = Awaited<ReturnType<ConversationService["inspectSharedProcess"]>>;

async function approveControl(
  sentinel: { url: string; operator: string },
  failure: SentinelPolicyError,
) {
  expect(failure).toBeInstanceOf(SentinelPolicyError);
  expect(failure).toMatchObject({ code: "policy_approval_required" });
  const approvalId = failure.decision?.approval_id;
  if (!approvalId) throw new Error("Missing control approval ID.");
  const decision = await fetch(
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
  expect(decision.status).toBe(200);
  return approvalId;
}

async function approveRoster(
  sentinel: { url: string; operator: string },
  roster: Roster,
  attempt: (reviews: Reviews) => Promise<unknown>,
) {
  const reviews: Reviews = [];
  for (const member of roster.conversations) {
    const failure = await attempt(reviews).then(
      () => undefined,
      (error) => error,
    );
    const approvalId = await approveControl(sentinel, failure);
    reviews.push({ conversationId: member.conversation_id, approvalId });
  }
  return reviews;
}

it.for([
  ["protocol fixture", codex, false],
  ["native Codex binary", nativeCodex, true],
] as const)(
  "reviews session closure and every affected conversation before reload, restart, and stop (%s)",
  { timeout: windows ? 480_000 : 90_000 },
  async ([, executable, realBinary], context) => {
    const policyPython = sentinelPython;
    if (!python || !suite || !executable || !policyPython)
      return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "sc-"));
    const sentinel = await startSentinel(root);
    let closeOwner: (() => Promise<void>) | undefined;
    let service: ConversationService | undefined;
    try {
      const admin = (...args: string[]) =>
        execute(policyPython, [
          "-m",
          "sentinel.cli",
          "--db",
          join(root, "sentinel.sqlite3"),
          ...args,
        ]);
      await installSessionCloseReview(root);
      for (const action of ["reload", "restart", "stop", "fork"]) {
        const policyId = `shared-process-${action}`;
        const policyPath = join(root, `${policyId}.json`);
        await writeFile(
          policyPath,
          JSON.stringify({
            schema_version: 1,
            id: policyId,
            operation:
              action === "fork"
                ? `conversation.${action}`
                : `conversation.shared_process_${action}`,
            scope: { type: "project", id: "fixture-project" },
            rules: [
              {
                id: "review-impact",
                effect: "REQUIRE_APPROVAL",
                independent_reviewer: true,
                reason: "Review each affected shared conversation.",
                when: { field: "resource_id", op: "exists" },
              },
            ],
          }),
        );
        const draft = JSON.parse(
          (await admin("policy", "draft", policyPath)).stdout,
        );
        await admin(
          "policy",
          "publish",
          policyId,
          "--expected-generation",
          String(draft.draft_generation),
        );
      }
      const config = join(root, "maintenance-owner.json");
      const workspace = join(root, "workspace");
      const writing = execute(python, [
        "-c",
        [
          "import json, sys",
          "sys.path.insert(0, sys.argv[1])",
          "from orchestration_mcp.broker import write_private",
          "write_private(sys.argv[2], json.load(sys.stdin))",
        ].join("\n"),
        join(suite, "mcps", "orchestration", "src"),
        config,
      ]);
      writing.child.stdin?.end(
        JSON.stringify({
          url: sentinel.url,
          token: sentinel.operator,
          workspaces: {
            [workspace]: hash(JSON.stringify(["standalone", workspace])),
          },
        }),
      );
      await writing;
      const fixture = spawn(
        python,
        [
          fileURLToPath(
            new URL("./fixtures/turn-spend-owner.py", import.meta.url),
          ),
          root,
          suite,
          executable,
          "--shared-process",
          ...(realBinary
            ? ["--native-codex-binary", "--short-thread-unload"]
            : []),
        ],
        {
          stdio: ["pipe", "pipe", "inherit"],
          env: {
            ...process.env,
            SUITE_CONDUCTOR_SENTINEL_SHARED_PROCESS_CONFIG: config,
          },
        },
      );
      const exited = new Promise<number | null>((resolve) =>
        fixture.once("close", resolve),
      );
      const lines = createInterface({ input: fixture.stdout });
      closeOwner = async () => {
        lines.close();
        fixture.stdin.end();
        expect(await exited).toBe(0);
      };
      const first = await lines[Symbol.asyncIterator]().next();
      if (first.done)
        throw new Error("Native shared owner stopped during startup.");
      const { descriptor, environmentId, native } = JSON.parse(first.value);
      const owner = await ManagerHost.connect(descriptor);
      const stateDirectory = join(root, "state");
      const start = async (operationId: string) => {
        const startup = await ConversationService.open({
          owner,
          workspace,
          stateDirectory,
        });
        try {
          const result = await startup.start({
            operationId,
            cwd: workspace,
            provider: "codex",
            environmentId,
            model: realBinary ? "gpt-5.4" : "fixture-model",
            codexServerMode: "shared",
          });
          if (!result.conversationId)
            throw new Error(
              "Shared conversation startup was unconfirmed: " +
                JSON.stringify(result.error),
            );
          return result.conversationId;
        } finally {
          startup.close();
        }
      };
      const anchor = await start("first-chat");
      const second = await start("second-chat");
      const policy = new SentinelPolicy({
        url: sentinel.url,
        project: "fixture-project",
        actor: "fixture-actor",
        token: sentinel.client,
      });
      service = await ConversationService.open({
        owner,
        workspace,
        stateDirectory,
        policy,
      });
      const conversation = service;
      const env = {
        ...process.env,
        CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
        CONDUCTOR_WORKSPACE: workspace,
        CONDUCTOR_STATE_DIR: stateDirectory,
        CONDUCTOR_AUTHORITY: "standalone",
        CONDUCTOR_CONNECT_FD: "",
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_MODE: "enforce",
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      };
      const cli = fileURLToPath(
        new URL(
          "../packages/orchestration/conversation/dist/cli.js",
          import.meta.url,
        ),
      );
      const callMcp = async (
        action: "reload" | "restart" | "stop",
        args: {
          conversationId: string;
          operationId: string;
          expectedImpactDigest: string;
          approvals: Reviews;
        },
      ) => {
        const mcp = new Client({
          name: "shared-process-fixture",
          version: "1",
        });
        try {
          await mcp.connect(
            new StdioClientTransport({
              command: process.execPath,
              args: [
                fileURLToPath(
                  new URL("../packages/mcps/dist/index.js", import.meta.url),
                ),
              ],
              env,
            }),
          );
          const response = await mcp.callTool({
            name: `${action}_shared_conversation_process`,
            arguments: args,
          });
          expect(response.isError).not.toBe(true);
          return response.structuredContent;
        } finally {
          await mcp.close();
        }
      };
      const stale = JSON.parse(
        execFileSync(process.execPath, [cli, "shared-process-impact"], {
          env,
          input: JSON.stringify({ conversationId: anchor }),
          encoding: "utf8",
          timeout: wait,
        }),
      ) as Awaited<ReturnType<ConversationService["inspectSharedProcess"]>>;
      expect(
        stale.conversations
          .map(({ conversation_id }) => conversation_id)
          .sort(),
      ).toEqual([anchor, second].sort());
      const retiring = await start("retiring-chat");
      const beforeClose = await conversation.inspectSharedProcess(anchor);
      expect(beforeClose.conversations).toHaveLength(3);
      const retire = async (retiring: string, operationId: string) => {
        const close = {
          action: "close" as const,
          operationId,
          conversationId: retiring,
        };
        const pending = await conversation
          .control(close)
          .catch((error) => error);
        const approvalId = await approveControl(sentinel, pending);
        const closing = await conversation.control(close, {
          recoverApproval: { approvalId, revalidate: true },
        });
        expect(closing).toMatchObject({
          status: "accepted",
          conversationId: retiring,
        });
        const ended = await conversation.waitOperation(
          close.operationId,
          20000,
        );
        expect(ended).toMatchObject({
          timedOut: false,
          observation: { status: "completed", conversationId: retiring },
        });
        expect(await conversation.control(close)).toEqual(ended.observation);
      };
      await retire(retiring, "retire");
      const afterClose = await conversation.inspectSharedProcess(anchor);
      expect(afterClose.conversations).toEqual(stale.conversations);
      expect(afterClose.impact_digest).not.toEqual(stale.impact_digest);
      await expect(
        conversation.reloadSharedProcess({
          conversationId: anchor,
          operationId: "before-close-review",
          expectedImpactDigest: beforeClose.impact_digest,
        }),
      ).rejects.toMatchObject({ code: "shared_process_impact_changed" });
      const third = await start("third-chat");
      const operation = {
        conversationId: anchor,
        operationId: "reload-shared",
      };
      await expect(
        service.reloadSharedProcess({
          ...operation,
          expectedImpactDigest: stale.impact_digest,
        }),
      ).rejects.toMatchObject({ code: "shared_process_impact_changed" });
      // Native startup can still be emitting activity after the thread is idle.
      // Acquire a stable snapshot before asking anyone to review it.
      const stableRoster = async () => {
        let previous: string | undefined;
        return vi.waitFor(
          async () => {
            const current = await conversation.inspectSharedProcess(anchor);
            const expected = previous;
            previous = current.impact_digest;
            expect(current.impact_digest).toBe(expected);
            return current;
          },
          { timeout: wait, interval: windows ? 1000 : 250 },
        );
      };
      const current = await stableRoster();
      expect(
        current.conversations
          .map(({ conversation_id }) => conversation_id)
          .sort(),
      ).toEqual([anchor, second, third].sort());
      const request = {
        ...operation,
        expectedImpactDigest: current.impact_digest,
      };
      const reviews = await approveRoster(sentinel, current, (approvals) =>
        conversation.reloadSharedProcess({ ...request, approvals }),
      );
      const reloads = join(native, "mcp-reloads.jsonl");
      if (!realBinary)
        await expect(readFile(reloads)).rejects.toMatchObject({
          code: "ENOENT",
        });
      const result = await callMcp("reload", {
        ...request,
        approvals: reviews,
      });
      expect(result).toMatchObject({
        status: "completed",
        result: { impact_digest: current.impact_digest },
      });
      expect(await service.reloadSharedProcess(request)).toEqual(result);
      if (!realBinary)
        expect(
          (await readFile(reloads, "utf8")).trim().split("\n"),
        ).toHaveLength(1);
      const priorTurns = [];
      for (const conversationId of [anchor, second, third]) {
        const sent = await owner.send({
          conversationId,
          operationId: `after-reload-${conversationId}`,
          text: "Still accepting turns",
        });
        expect(sent).toMatchObject({ status: "completed" });
        const turnId = (sent.result as { result?: { turn_id?: string } })
          ?.result?.turn_id;
        if (!turnId)
          throw new Error("The native owner omitted the accepted turn ID.");
        const turn = await vi.waitFor(
          () => owner.result(conversationId, turnId),
          { timeout: wait },
        );
        expect(turn).toMatchObject({ status: "completed" });
        if (realBinary)
          expect(turn).toMatchObject({
            final_text: "Offline shared lifecycle verification.",
          });
        priorTurns.push({ conversationId, turnId, turn });
      }
      // A fork retains its transcript on the same worker as the live parent.
      const forkRequest = {
        action: "fork" as const,
        operationId: "fork",
        conversationId: anchor,
      };
      const forkApproval = await approveControl(
        sentinel,
        await conversation.control(forkRequest).catch((error) => error),
      );
      const fork = await conversation.control(forkRequest, {
        recoverApproval: { approvalId: forkApproval, revalidate: true },
      });
      expect(fork).toMatchObject({
        status: "completed",
        conversationId: expect.any(String),
      });
      if (!fork.conversationId)
        throw new Error("The shared fork was unconfirmed.");
      const withFork = await conversation.inspectSharedProcess(anchor);
      expect(withFork.conversations).toHaveLength(4);
      await retire(fork.conversationId, "retire-fork");
      const original = await stableRoster();
      expect(original.conversations).toEqual(current.conversations);
      expect(original.restart_impact_digest).toMatch(/^[a-f0-9]{64}$/u);
      if (!original.restart_impact_digest)
        throw new Error("The shared owner did not verify restart evidence.");
      const restartRequest = {
        conversationId: anchor,
        operationId: "restart-shared",
        expectedImpactDigest: original.restart_impact_digest,
      };
      await expect(
        conversation.restartSharedProcess({
          ...restartRequest,
          expectedImpactDigest:
            original.stop_impact_digest ?? original.impact_digest,
        }),
      ).rejects.toMatchObject({ code: "shared_process_impact_changed" });
      const restartReviews = await approveRoster(
        sentinel,
        original,
        (approvals) =>
          conversation.restartSharedProcess({ ...restartRequest, approvals }),
      );
      if (!windows) {
        // Windows holds the working directory open until the pool stops.
        const previous = join(root, "original-workspace");
        await rename(workspace, previous);
        try {
          await mkdir(workspace);
          const replaced = await conversation.inspectSharedProcess(anchor);
          expect(replaced.proof).toEqual(original.proof);
          expect(replaced.stop_impact_digest).toBe(original.stop_impact_digest);
          expect(replaced.restart_impact_digest).toBeNull();
          await expect(
            conversation.restartSharedProcess({
              ...restartRequest,
              approvals: restartReviews,
            }),
          ).rejects.toMatchObject({ code: "unsupported" });
          expect(
            (await conversation.inspectSharedProcess(anchor)).proof,
          ).toEqual(original.proof);
        } finally {
          await rm(workspace, { recursive: true, force: true });
          await rename(previous, workspace);
        }
      }
      const turns = realBinary
        ? join(root, "model-requests.jsonl")
        : join(native, "turns.jsonl");
      const beforeRestart = await readFile(turns, "utf8");
      expect(beforeRestart.trim().split("\n")).toHaveLength(3);
      const launches = join(native, "launches.jsonl");
      const originalLaunches = realBinary
        ? undefined
        : (await readFile(launches, "utf8")).trim();
      if (originalLaunches)
        expect(originalLaunches.split("\n")).toHaveLength(1);
      expect(
        await callMcp("restart", {
          ...restartRequest,
          approvals: restartReviews,
        }),
      ).toMatchObject({
        status: expect.stringMatching(/^(completed|uncertain)$/u),
      });
      const restarted = await vi.waitFor(
        async () => {
          const receipt =
            await conversation.restartSharedProcess(restartRequest);
          expect(receipt, receipt.error?.message).toMatchObject({
            status: "completed",
            result: {
              impact_digest: restartRequest.expectedImpactDigest,
              previous_epoch: original.proof.epoch,
              restored_conversation_ids: [anchor, second, third].sort(),
            },
          });
          return receipt;
        },
        { timeout: wait },
      );
      expect(
        JSON.parse(
          execFileSync(process.execPath, [cli, "restart-shared-process"], {
            env,
            input: JSON.stringify(restartRequest),
            encoding: "utf8",
            timeout: wait,
          }),
        ),
      ).toEqual(restarted);
      const idle = await stableRoster();
      expect(restarted.result).toMatchObject({
        replacement_epoch: idle.proof.epoch,
      });
      expect(idle.proof.epoch).not.toBe(original.proof.epoch);
      expect(idle.conversations).toEqual(original.conversations);
      for (const { conversationId, turnId, turn } of priorTurns)
        expect(await owner.result(conversationId, turnId)).toEqual(turn);
      expect(await readFile(turns, "utf8")).toBe(beforeRestart);
      const launchLog = realBinary
        ? undefined
        : await readFile(launches, "utf8");
      const currentLaunches = launchLog?.trim().split(/\r?\n/u);
      if (currentLaunches) {
        expect(currentLaunches).toHaveLength(2);
        expect(currentLaunches[0]).toBe(originalLaunches);
      }
      expect(idle.stop_impact_digest).toMatch(/^[a-f0-9]{64}$/u);
      await expect(
        conversation.stopSharedProcess({
          conversationId: anchor,
          operationId: "stop-shared",
          expectedImpactDigest: idle.impact_digest,
        }),
      ).rejects.toMatchObject({ code: "shared_process_impact_changed" });
      if (!idle.stop_impact_digest)
        throw new Error("The shared owner did not advertise stop.");
      const stopRequest = {
        conversationId: anchor,
        operationId: "stop-shared",
        expectedImpactDigest: idle.stop_impact_digest,
      };
      const stopReviews = await approveRoster(sentinel, idle, (approvals) =>
        conversation.stopSharedProcess({ ...stopRequest, approvals }),
      );
      expect(
        await callMcp("stop", { ...stopRequest, approvals: stopReviews }),
      ).toMatchObject({
        status: expect.stringMatching(/^(completed|uncertain)$/u),
      });
      const stopped = await vi.waitFor(
        async () => {
          const receipt = await conversation.stopSharedProcess(stopRequest);
          expect(receipt).toMatchObject({
            status: "completed",
            result: { impact_digest: stopRequest.expectedImpactDigest },
          });
          return receipt;
        },
        { timeout: wait },
      );
      if (currentLaunches) {
        const replacement = currentLaunches[1];
        if (!replacement)
          throw new Error("Missing replacement process launch.");
        const { pid } = JSON.parse(replacement) as { pid: number };
        expect(() => process.kill(pid, 0)).toThrow(
          expect.objectContaining({ code: "ESRCH" }),
        );
      }
      expect(
        JSON.parse(
          execFileSync(process.execPath, [cli, "stop-shared-process"], {
            env,
            input: JSON.stringify(stopRequest),
            encoding: "utf8",
            timeout: wait,
          }),
        ),
      ).toEqual(stopped);
      expect(await readFile(turns, "utf8")).toBe(beforeRestart);
      if (launchLog) expect(await readFile(launches, "utf8")).toBe(launchLog);
    } finally {
      service?.close();
      try {
        await closeOwner?.();
      } finally {
        await sentinel.close();
        await rm(root, { recursive: true, force: true });
      }
    }
  },
);
