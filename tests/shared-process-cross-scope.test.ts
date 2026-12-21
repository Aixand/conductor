import { execFile, spawn } from "node:child_process";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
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
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const actions = ["reload", "restart", "stop"] as const;
const windows = process.platform === "win32";
const wait = windows ? 45_000 : 20_000;
const alphaProject = "fixture-project";
const betaProject = "fixture-beta-project";
const cli = fileURLToPath(
  new URL(
    "../packages/orchestration/conversation/dist/cli.js",
    import.meta.url,
  ),
);
const mcpEntry = fileURLToPath(
  new URL("../packages/mcps/dist/index.js", import.meta.url),
);

async function callCli(
  env: NodeJS.ProcessEnv,
  command: string,
  input: Record<string, unknown>,
) {
  const result = execute(process.execPath, [cli, command], {
    env,
    timeout: wait,
  });
  result.child.stdin?.end(JSON.stringify(input));
  return JSON.parse((await result).stdout);
}

async function callMcp(
  env: NodeJS.ProcessEnv,
  name: string,
  args: Record<string, unknown>,
  expectedError?: string,
) {
  const mcp = new Client({
    name: "cross-scope-maintenance-fixture",
    version: "1",
  });
  try {
    await mcp.connect(
      new StdioClientTransport({
        command: process.execPath,
        args: [mcpEntry],
        env: Object.fromEntries(
          Object.entries(env).filter(
            (entry): entry is [string, string] => entry[1] !== undefined,
          ),
        ),
      }),
    );
    const response = await mcp.callTool({ name, arguments: args });
    if (expectedError) {
      expect(response.isError).toBe(true);
      expect(response.structuredContent).toMatchObject({ code: expectedError });
    } else
      expect(response.isError, JSON.stringify(response.content)).not.toBe(true);
    return response.structuredContent;
  } finally {
    await mcp.close();
  }
}

async function review(
  url: string,
  operator: string,
  attempt: () => Promise<unknown>,
  otherOperator?: string,
) {
  const failure = await attempt().then(
    () => undefined,
    (error) => error,
  );
  expect(failure).toBeInstanceOf(SentinelPolicyError);
  expect(failure).toMatchObject({ code: "policy_approval_required" });
  const approvalId = failure.decision.approval_id;
  expect(approvalId).toEqual(expect.any(String));
  const approve = (token: string) =>
    fetch(`${url}/v1/approvals/${approvalId}/review`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${token}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ resolution: "approved" }),
    });
  if (otherOperator) {
    const denied = await approve(otherOperator);
    expect([403, 404]).toContain(denied.status);
    await denied.body?.cancel();
  }
  const approved = await approve(operator);
  expect(approved.status).toBe(200);
  await approved.body?.cancel();
  return approvalId as string;
}

it(
  "requires separately reviewed exact native shared process grants from two Sentinel projects",
  async (context) => {
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    const codex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
    const sentinelInterpreter = sentinelPython;
    if (!python || !suite || !codex || !sentinelInterpreter)
      return context.skip();

    const root = await mkdtemp(join(await realpath(tmpdir()), "xs-"));
    const sentinel = await startSentinel(root);
    const services: ConversationService[] = [];
    let closeOwner: (() => Promise<void>) | undefined;
    try {
      const admin = (...args: string[]) =>
        execute(sentinelInterpreter, [
          "-m",
          "sentinel.cli",
          "--db",
          join(root, "sentinel.sqlite3"),
          ...args,
        ]);
      const betaActor = "fixture-beta-actor";
      const issueBeta = async (actor: string, role: "client" | "operator") => {
        const { stdout } = await admin(
          "credential",
          "issue",
          "--project",
          betaProject,
          "--actor",
          actor,
          "--role",
          role,
        );
        return (JSON.parse(stdout) as { token: string }).token;
      };
      const betaClient = await issueBeta(betaActor, "client");
      const betaOperator = await issueBeta("fixture-beta-reviewer", "operator");
      for (const project of [alphaProject, betaProject]) {
        for (const action of actions) {
          const id = `two-scope-${project}-${action}`;
          const path = join(root, `${id}.json`);
          await writeFile(
            path,
            JSON.stringify({
              schema_version: 1,
              id,
              operation: `conversation.shared_process_${action}`,
              scope: { type: "project", id: project },
              rules: [
                {
                  id: "review-impact",
                  effect: "REQUIRE_APPROVAL",
                  independent_reviewer: true,
                  reason:
                    "An independent operator reviews each affected thread.",
                  when: { field: "resource_id", op: "exists" },
                },
              ],
            }),
          );
          const draft = JSON.parse(
            (await admin("policy", "draft", path)).stdout,
          );
          await admin(
            "policy",
            "publish",
            id,
            "--expected-generation",
            String(draft.draft_generation),
          );
        }
      }

      const configPath = join(root, "maintenance.json");
      const workspace = join(root, "workspace");
      const writePrivate = (configuration: Record<string, unknown>) => {
        const writing = execute(python, [
          "-c",
          [
            "import json, sys",
            "sys.path.insert(0, sys.argv[1])",
            "from orchestration_mcp.broker import write_private",
            "write_private(sys.argv[2], json.load(sys.stdin))",
          ].join("\n"),
          join(suite, "mcps", "orchestration", "src"),
          configPath,
        ]);
        writing.child.stdin?.end(JSON.stringify(configuration));
        return writing;
      };
      const fixture = spawn(
        python,
        [
          fileURLToPath(
            new URL("./fixtures/turn-spend-owner.py", import.meta.url),
          ),
          root,
          suite,
          codex,
          "--shared-process",
          "--native-codex-binary",
        ],
        {
          stdio: ["pipe", "pipe", "inherit"],
          env: {
            ...process.env,
            SUITE_CONDUCTOR_SENTINEL_SHARED_PROCESS_CONFIG: configPath,
          },
        },
      );
      const lines = createInterface({ input: fixture.stdout });
      const exited = new Promise<number | null>((resolve) =>
        fixture.once("close", resolve),
      );
      closeOwner = async () => {
        lines.close();
        fixture.stdin.end();
        expect(await exited).toBe(0);
      };
      const first = await Promise.race([
        lines[Symbol.asyncIterator]().next(),
        new Promise<never>((_, reject) => fixture.once("error", reject)),
      ]);
      if (first.done)
        throw new Error("Native shared owner stopped during startup.");
      const { descriptor, environmentId } = JSON.parse(first.value);
      const owner = await ManagerHost.connect(descriptor);
      const alpha = {
        authority: "fixture-alpha",
        stateDirectory: join(root, "alpha"),
        project: alphaProject,
        actor: "fixture-actor",
        token: sentinel.client,
      };
      const beta = {
        authority: "fixture-beta",
        stateDirectory: join(root, "beta"),
        project: betaProject,
        actor: betaActor,
        token: betaClient,
      };
      const scope = async (authority: string) =>
        hash((await openWorkspaceScope(workspace, authority)).scope);
      const alphaScope = await scope(alpha.authority);
      const betaScope = await scope(beta.authority);
      const baseConfig = {
        url: sentinel.url,
        token: sentinel.operator,
        workspaces: { [workspace]: alphaScope },
      };
      await writePrivate(baseConfig);
      const open = async (binding: typeof alpha, enforce = true) => {
        const service = await ConversationService.open({
          owner,
          workspace,
          authority: binding.authority,
          stateDirectory: binding.stateDirectory,
          ...(enforce
            ? {
                policy: new SentinelPolicy({
                  url: sentinel.url,
                  project: binding.project,
                  actor: binding.actor,
                  token: binding.token,
                }),
              }
            : {}),
        });
        services.push(service);
        return service;
      };
      const start = async (binding: typeof alpha) => {
        const startup = await open(binding, false);
        try {
          const result = await startup.start({
            operationId: "start-shared",
            cwd: workspace,
            provider: "codex",
            environmentId,
            model: "gpt-5.4",
            codexServerMode: "shared",
          });
          if (!result.conversationId)
            throw new Error(
              `Native shared conversation startup in ${binding.authority}: ${result.error?.code ?? result.status} (${result.error?.message ?? "no conversation ID"})`,
            );
          return result.conversationId;
        } finally {
          services.pop();
          startup.close();
        }
      };
      const anchor = await start(alpha);
      const peer = await start(beta);
      const initiator = await open(alpha);
      const participant = await open(beta);
      const foreignProject = await open({
        ...alpha,
        authority: beta.authority,
        stateDirectory: beta.stateDirectory,
      });
      await expect(
        initiator.inspectSharedProcess(anchor),
      ).rejects.toMatchObject({ code: "not_found" });
      await writePrivate({
        ...baseConfig,
        cross_scope_pools: [
          {
            cwd: workspace,
            members: { [anchor]: alphaScope },
            scopes: {
              [alphaScope]: {
                project_id: alpha.project,
                token: sentinel.operator,
              },
            },
          },
        ],
      });
      await expect(
        initiator.inspectSharedProcess(anchor),
      ).rejects.toMatchObject({ code: "shared_process_scope" });
      const enroll = (token = betaOperator) =>
        writePrivate({
          ...baseConfig,
          cross_scope_pools: [
            {
              cwd: workspace,
              members: { [anchor]: alphaScope, [peer]: betaScope },
              scopes: {
                [alphaScope]: {
                  project_id: alpha.project,
                  token: sentinel.operator,
                },
                [betaScope]: { project_id: beta.project, token },
              },
            },
          ],
        });
      await enroll();
      const env = (binding: typeof alpha) => ({
        ...process.env,
        CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
        CONDUCTOR_WORKSPACE: workspace,
        CONDUCTOR_STATE_DIR: binding.stateDirectory,
        CONDUCTOR_AUTHORITY: binding.authority,
        CONDUCTOR_CONNECT_FD: "",
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_MODE: "enforce",
        CONDUCTOR_SENTINEL_PROJECT: binding.project,
        CONDUCTOR_SENTINEL_ACTOR: binding.actor,
        CONDUCTOR_SENTINEL_TOKEN: binding.token,
      });
      const enrolled = await initiator.inspectSharedProcess(anchor);
      expect(
        await callCli(env(alpha), "shared-process-impact", {
          conversationId: anchor,
        }),
      ).toEqual(enrolled);
      await execute(sentinelInterpreter, [
        "-c",
        `import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples/shared-process-impact-read.json").read_text())
policy["scope"]["id"] = sys.argv[2]
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        alphaProject,
      ]);
      const guarded = {
        ...env(alpha),
        CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: "1",
      };
      await expect(
        callCli(guarded, "shared-process-impact", { conversationId: anchor }),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining('"code":"policy_denied"'),
      });
      const denied = await callMcp(
        guarded,
        "inspect_shared_process_impact",
        { conversationId: anchor },
        "policy_denied",
      );
      expect(JSON.stringify(denied)).not.toContain(peer);
      expect(await participant.inspectSharedProcess(peer)).toEqual(enrolled);
      expect(enrolled.conversations).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            conversation_id: anchor,
            scope: alphaScope,
            project_id: alpha.project,
          }),
          expect.objectContaining({
            conversation_id: peer,
            scope: betaScope,
            project_id: beta.project,
          }),
        ]),
      );
      expect(enrolled.conversations).toHaveLength(2);
      await expect(initiator.inspectSharedProcess(peer)).rejects.toMatchObject({
        code: "not_found",
      });
      await expect(
        foreignProject.inspectSharedProcess(peer),
      ).rejects.toMatchObject({ code: "shared_process_scope" });
      await writePrivate(baseConfig);
      await expect(
        initiator.inspectSharedProcess(anchor),
      ).rejects.toMatchObject({ code: "shared_process_scope" });
      await expect(
        participant.inspectSharedProcess(peer),
      ).rejects.toMatchObject({ code: "shared_process_scope" });
      await enroll();
      expect(await initiator.inspectSharedProcess(anchor)).toEqual(enrolled);

      const priorTurns = [];
      for (const conversationId of [anchor, peer]) {
        const sent = await owner.send({
          conversationId,
          operationId: `offline-${conversationId}`,
          text: "Preserve this local history.",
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
        expect(turn).toMatchObject({
          status: "completed",
          final_text: "Offline shared lifecycle verification.",
        });
        priorTurns.push({ conversationId, turnId, turn });
      }
      const requests = join(root, "model-requests.jsonl");
      const before = await readFile(requests, "utf8");
      expect(before.trim().split("\n")).toHaveLength(2);

      const maintenance = {
        reload: initiator.reloadSharedProcess.bind(initiator),
        restart: initiator.restartSharedProcess.bind(initiator),
        stop: initiator.stopSharedProcess.bind(initiator),
      };
      let previousGrant:
        | { conversationId: string; decisionId: string }
        | undefined;
      for (const action of actions) {
        const roster = await vi.waitFor(
          () => initiator.inspectSharedProcess(anchor),
          { timeout: wait },
        );
        const digest = {
          reload: roster.impact_digest,
          restart: roster.restart_impact_digest,
          stop: roster.stop_impact_digest,
        }[action];
        if (!digest)
          throw new Error(`The shared owner did not advertise ${action}.`);
        const request = {
          conversationId: anchor,
          operationId: `${action}-cross-scope`,
          expectedImpactDigest: digest,
        };
        const peerRequest = {
          ...request,
          conversationId: peer,
          initiatorConversationId: anchor,
          action,
        };
        const perform = maintenance[action];
        await expect(perform(request)).rejects.toMatchObject({
          code: "shared_process_scope",
        });
        if (action === "reload") {
          await expect(
            initiator.authorizeSharedProcess(peerRequest),
          ).rejects.toMatchObject({ code: "not_found" });
          await expect(
            participant.authorizeSharedProcess({
              ...peerRequest,
              expectedImpactDigest: "0".repeat(64),
            }),
          ).rejects.toMatchObject({ code: "shared_process_impact_changed" });
        }
        const peerApproval = await review(
          sentinel.url,
          betaOperator,
          () => participant.authorizeSharedProcess(peerRequest),
          action === "reload" ? sentinel.operator : undefined,
        );
        const authorization = { ...peerRequest, approvalId: peerApproval };
        const peerGrant = (
          action === "reload"
            ? await callCli(
                env(beta),
                "authorize-shared-process",
                authorization,
              )
            : await callMcp(
                env(beta),
                "authorize_shared_conversation_process",
                authorization,
              )
        ) as { conversationId: string; decisionId: string };
        expect(peerGrant).toMatchObject({
          conversationId: peer,
          decisionId: expect.any(String),
        });
        const decisions = [peerGrant];
        const alphaApproval = await review(
          sentinel.url,
          sentinel.operator,
          () => perform({ ...request, decisions }),
        );
        const approved = {
          ...request,
          decisions,
          approvals: [{ conversationId: anchor, approvalId: alphaApproval }],
        };
        await expect(
          perform({ ...approved, decisions: [peerGrant, peerGrant] }),
        ).rejects.toMatchObject({ code: "shared_process_scope" });
        if (action === "reload") {
          await expect(
            perform({
              ...approved,
              decisions: [
                { conversationId: peer, decisionId: "unknown-grant" },
              ],
            }),
          ).rejects.toMatchObject({ code: "shared_process_policy_denied" });
          await enroll(sentinel.operator);
          await expect(perform(approved)).rejects.toMatchObject({
            code: "shared_process_policy_denied",
          });
          await enroll();
        } else if (previousGrant) {
          const prior = previousGrant;
          await expect(
            perform({ ...approved, decisions: [prior] }),
          ).rejects.toMatchObject({ code: "shared_process_policy_denied" });
        }
        expect(await initiator.inspectSharedProcess(anchor)).toEqual(roster);
        const accepted = await callMcp(
          env(alpha),
          `${action}_shared_conversation_process`,
          approved,
        );
        expect(accepted).toMatchObject({
          status: expect.stringMatching(/^(completed|uncertain)$/u),
        });
        const receipt = await vi.waitFor(
          async () => {
            const result = await perform(request);
            expect(result, result.error?.message).toMatchObject({
              status: "completed",
              result: { impact_digest: digest },
            });
            return result;
          },
          { timeout: wait },
        );
        expect(
          await callCli(env(alpha), `${action}-shared-process`, request),
        ).toEqual(receipt);
        if (action === "restart") {
          const replacement = await vi.waitFor(
            () => initiator.inspectSharedProcess(anchor),
            { timeout: wait },
          );
          expect(replacement.proof.epoch).not.toBe(roster.proof.epoch);
          expect(replacement.conversations).toEqual(roster.conversations);
          expect(receipt.result).toMatchObject({
            previous_epoch: roster.proof.epoch,
            replacement_epoch: replacement.proof.epoch,
            restored_conversation_ids: [anchor, peer].sort(),
          });
          for (const { conversationId, turnId, turn } of priorTurns)
            expect(await owner.result(conversationId, turnId)).toEqual(turn);
        }
        expect(await readFile(requests, "utf8")).toBe(before);
        previousGrant = peerGrant;
      }
    } finally {
      for (const service of services) service.close();
      try {
        await closeOwner?.();
      } finally {
        await sentinel.close();
        await rm(root, { recursive: true, force: true });
      }
    }
  },
  windows ? 540_000 : 120_000,
);
