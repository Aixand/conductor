import { ok as assert } from "node:assert/strict";
import { execFile, spawn, spawnSync } from "node:child_process";
import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import {
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  realpath,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { createServer } from "node:http";
import { EOL, tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, type TestContext, test, vi } from "vitest";
import { openPrivateDatabase } from "../packages/core/operations/dist/index.js";
import {
  openSentinelPolicy,
  type SentinelApproval,
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  ManagerHost,
  ManagerHostError,
} from "../packages/integrations/manager-suite/dist/index.js";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import {
  conversationReceiptSource,
  delegationReportSource,
  scheduledConversation,
  scheduledSupervision,
  scheduledWork,
} from "../packages/orchestration/automation-host/dist/targets.js";
import { WebhookInbox } from "../packages/orchestration/automation-host/dist/webhooks.js";
import {
  type ConversationOperation,
  ConversationService,
} from "../packages/orchestration/conversation/dist/index.js";
import {
  hash,
  openWorkspaceScope,
  SUPERVISION_OPERATION_PREFIX,
} from "../packages/orchestration/conversation/dist/scope.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";
import { operationEventSource } from "../packages/orchestration/operation-management/dist/automation-source.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import {
  conversationOperations,
  delegationOperations,
} from "../packages/orchestration/operation-management/dist/sources.js";
import {
  SupervisionError,
  SupervisionService,
} from "../packages/orchestration/supervision/dist/index.js";
import { localSupervisionDelegation } from "../packages/orchestration/supervision/dist/local.js";
import {
  WorkDispatcher,
  WorkService,
} from "../packages/orchestration/work/dist/index.js";
import {
  cleanIntegrationFixture,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const project = "fixture-project";
const windows = process.platform === "win32";
type Environment = { environmentId: string; native: string };

function reviewObject(value: unknown): Record<string, unknown> {
  assert(
    value && typeof value === "object" && !Array.isArray(value),
    "Expected a review object",
  );
  return value as Record<string, unknown>;
}

function reviewedOperation(value: unknown) {
  const { approval_id, request } = reviewObject(value);
  const { operation, parameters } = reviewObject(request);
  const { operation_key } = reviewObject(parameters);
  assert(typeof approval_id === "string" && approval_id);
  assert(typeof operation_key === "string" && operation_key);
  return { operation, operationKey: operation_key, approvalId: approval_id };
}

async function startFixture(
  python: string,
  fixture: "turn-spend-owner" | "carrier-incident-host",
  args: string[],
  cleanup: (() => void | Promise<void>)[],
  env: NodeJS.ProcessEnv,
) {
  const child = spawn(
    python,
    [
      fileURLToPath(new URL(`./fixtures/${fixture}.py`, import.meta.url)),
      ...args,
    ],
    { env, stdio: ["pipe", "pipe", "inherit"] },
  );
  const lines = createInterface({ input: child.stdout });
  const exited = new Promise<number | null>((resolve) =>
    child.once("close", resolve),
  );
  cleanup.unshift(async () => {
    lines.close();
    child.stdin.end();
    expect(await exited).toBe(0);
  });
  const first = await Promise.race([
    lines[Symbol.asyncIterator]().next(),
    new Promise<never>((_, reject) => child.once("error", reject)),
  ]);
  if (first.done)
    throw new Error(`The ${fixture} fixture stopped during startup.`);
  return first.value;
}

async function effects({ native }: Environment) {
  const count = async (file: string) => {
    try {
      const records = (await readFile(join(native, file), "utf8")).trim();
      return records ? records.split("\n").length : 0;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return 0;
      throw error;
    }
  };
  return {
    threads: await count("creations.jsonl"),
    turns: await count("turns.jsonl"),
    rejected: await count("rejected-turns.jsonl"),
  };
}

function fixturePaths() {
  const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
  const suite = process.env.CONDUCTOR_SUITE_ROOT;
  const executable = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
  const carrierPython = process.env.CONDUCTOR_CARRIER_FIXTURE_PYTHON ?? python;
  const policyPython = sentinelPython;
  if (
    !python ||
    !suite ||
    !executable ||
    !carrierPython ||
    !policyPython ||
    (windows && !process.env.CM_TEST_COMMAND_LAUNCHER)
  )
    return undefined;
  return { python, suite, executable, carrierPython, policyPython };
}

async function startProviderFixture(
  root: string,
  paths: NonNullable<ReturnType<typeof fixturePaths>>,
  cleanup: (() => void | Promise<void>)[],
  additionalPolicies: string[] = [],
  ownerOptions: string[] = [],
  maxStarts = 1,
) {
  const { python, suite, executable, carrierPython, policyPython } = paths;
  const at = Date.now();
  const marker = join(root, "advance-clock");
  const sentinel = await startSentinel(root, undefined, {
    clock: {
      before: new Date(at).toISOString(),
      after: new Date(at + 61_000).toISOString(),
      marker,
    },
  });
  cleanup.unshift(sentinel.close);
  await execute(policyPython, [
    "-c",
    `
from pathlib import Path
import sys
from sentinel import Sentinel

sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
project = "fixture-project"
sentinel.set_delegation_capacity(project, project_active=8, group_active=2, members=2, attempts=6, reason="Isolate provider rolling start capacity.")
for operation in ("delegation.assign_group", "delegation.assign", "delegation.inspect", "conversation.start", "conversation.batch", *sys.argv[2:]):
    document = {
        "schema_version": 1, "id": "fixture-provider-start-" + operation.replace(".", "-"),
        "scope": {"type": "project", "id": project}, "operation": operation,
        "rules": [{"id": "allow-fixture", "effect": "ALLOW",
                   "reason": "Authorize native fixture delegation.",
                   "when": {"field": "resource_id", "op": "exists"}}],
    }
    draft = sentinel.save_draft(document)
    sentinel.publish(document["id"], expected_generation=draft["draft_generation"])
`,
    root,
    ...additionalPolicies,
  ]);
  const admin = (...args: string[]) =>
    execute(policyPython, [
      "-m",
      "sentinel.cli",
      "--db",
      join(root, "sentinel.sqlite3"),
      ...args,
    ]);
  await admin(
    "budget",
    "delegation-provider-starts",
    "set",
    project,
    "--window-seconds",
    "60",
    "--max-starts",
    String(maxStarts),
    "--reason",
    "Limit separate managed payer routes in the native fixture.",
  );
  const actor = "provider-start-peer";
  const { stdout } = await admin(
    "credential",
    "issue",
    "--project",
    project,
    "--actor",
    actor,
    "--role",
    "client",
  );
  const peerClient = (JSON.parse(stdout) as { token: string }).token;
  const carrier = await startFixture(
    carrierPython,
    "carrier-incident-host",
    [root],
    cleanup,
    {
      ...process.env,
      ...(process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE
        ? { PYTHONPATH: process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE }
        : {}),
    },
  );
  const output = await startFixture(
    python,
    "turn-spend-owner",
    [
      root,
      suite,
      executable,
      "--delegation",
      "--provider-start-rates",
      ...ownerOptions,
    ],
    cleanup,
    {
      ...process.env,
      CARRIER_URL: carrier,
      CARRIER_DATABASE: join(root, "carrier.sqlite3"),
    },
  );
  const { descriptor, workspace, profiles } = JSON.parse(output) as {
    descriptor: string;
    workspace: string;
    profiles: Record<"work" | "peer" | "alternate" | "drift", Environment> & {
      aliasEnvironmentId: string;
    };
  };
  // This deadline also covers starting the native worker on a cold host.
  const manager = await ManagerHost.connect(
    descriptor,
    windows ? 30_000 : 5_000,
  );
  return {
    marker,
    sentinel,
    actor,
    peerClient,
    workspace,
    profiles,
    manager,
    descriptor,
    admin,
    carrier,
  };
}

function group(operationId: string, environmentId: string) {
  return {
    operationId,
    concurrency: 1,
    assignments: [
      {
        provider: "codex" as const,
        environmentId,
        cwd: ".",
        objective: "Deliver the offline fixture turn.",
      },
    ],
  };
}

test("provider fixture cleanup closes remaining services after a shutdown failure", async () => {
  const root = await mkdtemp(join(await realpath(tmpdir()), "cleanup-"));
  const failed = new Error("disconnect failed");
  const closed: string[] = [];
  try {
    await writeFile(join(root, "fixture.log"), "temporary");
    await expect(
      cleanIntegrationFixture(root, [
        () => {
          throw failed;
        },
        async () => {
          closed.push("owner");
        },
        () => {
          closed.push("sentinel");
        },
      ]),
    ).rejects.toBe(failed);
    expect(closed).toEqual(["owner", "sentinel"]);
    await expect(readdir(root)).rejects.toMatchObject({ code: "ENOENT" });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test.for(["start_conversation", "delegate_conversation_task"] as const)(
  "%s binds captured project launches to the approved registry target and payer window",
  {
    timeout: windows ? 240_000 : 120_000,
  },
  exerciseCapturedProjectLaunch,
);

async function exerciseCapturedProjectLaunch(
  tool: "start_conversation" | "delegate_conversation_task",
  context: TestContext,
) {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const delegated = tool === "delegate_conversation_task";
  const root = await mkdtemp(join(await realpath(tmpdir()), "pj-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let standalone: ConversationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
      carrier,
    } = await startProviderFixture(root, paths, cleanup, [], [], 2);
    const callers = new Map<
      string,
      { actor: string; token: string; reviewer: string }
    >();
    const suite = async (
      operation:
        | "chat-create"
        | "captured-tool"
        | "suite-project-create"
        | "suite-project-remove"
        | "suite-tools-revoke"
        | "cleanup",
      args: Record<string, unknown> = {},
      interruption?:
        | "lost-reply"
        | "lost-handoff"
        | "lost-seal-reply"
        | "removed-project"
        | "observe-only",
    ) => {
      const caller = callers.get(String(args.parent));
      const { stdout } = await execute(
        paths.python,
        [
          fileURLToPath(
            new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
          ),
          root,
          paths.suite,
          operation,
          JSON.stringify(args),
        ],
        {
          env: {
            ...process.env,
            CARRIER_URL: carrier,
            CARRIER_DATABASE: join(root, "carrier.sqlite3"),
            SUITE_CONDUCTOR_CAPTURED_TOOLS: "1",
            SUITE_CONDUCTOR_CHAT_ROUTE: "1",
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_STATE_DIR: join(root, "captured-conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE:
              interruption === "observe-only" ? "observe" : "enforce",
            CONDUCTOR_SENTINEL_PROJECT: project,
            CONDUCTOR_SENTINEL_ACTOR: caller?.actor ?? actor,
            CONDUCTOR_SENTINEL_TOKEN: caller?.token ?? peerClient,
            CONDUCTOR_FIXTURE_RETURN_CHAT_ROUTE: "1",
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
            CONDUCTOR_FIXTURE_DROP_SUITE_START_REPLY:
              interruption === "lost-reply" && !delegated ? "1" : "0",
            ...(delegated && {
              CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS: "60",
            }),
            CONDUCTOR_FIXTURE_DROP_CAPTURED_TASK_RECEIPT:
              interruption === "lost-reply" && delegated ? "1" : "0",
            CONDUCTOR_FIXTURE_DROP_CAPTURED_HANDOFF:
              interruption === "lost-handoff"
                ? "dispatch"
                : interruption === "lost-seal-reply"
                  ? "seal_revoked_project_start"
                  : "",
            CONDUCTOR_FIXTURE_REMOVE_PROJECT_BEFORE_HANDOFF:
              interruption === "removed-project" ? "1" : "0",
          },
        },
      );
      return JSON.parse(stdout) as {
        fixtureRoute?: { scope: string; owner: string };
        project?: { id: string; path: string };
        error?: { code: string; message: string; uncertain: boolean };
        response?: {
          status?: string;
          operation?: {
            child_operation_id: string;
            status: string;
            result: {
              cwd: string;
              project_id: string;
              execution_id?: string;
              turn_id?: string;
            };
          };
        };
      };
    };
    cleanup.unshift(async () => {
      await suite("cleanup");
    });
    const register = async (
      name: string,
      path: string,
      refreshProfile?: string,
    ) => {
      const { project: registered } = await suite("suite-project-create", {
        name,
        path,
        refreshProfile,
      });
      if (!registered)
        throw new Error(`The Suite registry did not return ${name}.`);
      return registered;
    };
    const source = await register("Fixture source", workspace);
    const destination = await register(
      "Fixture destination",
      join(workspace, "destination"),
      "peer",
    );
    const revoked = await register(
      "Fixture removed target",
      join(workspace, "removed-target"),
      "alternate",
    );
    await execute(paths.policyPython, [
      "-c",
      `
from pathlib import Path
import sys
from sentinel import Sentinel

sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
policy_id = sys.argv[4]
current = sentinel.get_policy(policy_id)
document = current["draft"]
document["rules"].append({
    "id": "review-exact-project", "effect": "REQUIRE_APPROVAL",
    "reason": "Review the exact source and destination projects.", "independent_reviewer": True,
    "guard": {"field": "context.source_project_id", "op": "exists"},
    "when": {"all": [
        {"field": "context.source", "op": "eq", "value": "suite_chat_tool"},
        {"field": "context.source_project_id", "op": "eq", "value": sys.argv[2]},
        {"field": "context.project_id", "op": "eq", "value": sys.argv[3]},
    ]},
})
draft = sentinel.save_draft(document, expected_generation=current["draft_generation"])
sentinel.publish(policy_id, expected_generation=draft["draft_generation"])
`,
      root,
      source.id,
      destination.id,
      delegated
        ? "fixture-provider-start-delegation-assign"
        : "fixture-provider-start-conversation-start",
    ]);
    const parent = "project-selecting-parent";
    const openChat = async (key: string, profile: string, target: string) => {
      const created = await suite("chat-create", {
        key,
        profile,
        provider: "codex",
        model: "fixture-model",
        cwd: workspace,
        projectId: source.id,
        permissionMode: "read-only",
        suiteTools: true,
      });
      if (!created.fixtureRoute)
        throw new Error("Missing the admitted Suite route");
      const { stdout } = await execute(paths.policyPython, [
        "-c",
        `
from hashlib import sha256
import json, sys
from sentinel import Sentinel
db, key, raw, source, destination, operation = sys.argv[1:]
api = Sentinel(db)
route = json.loads(raw)
project = "fixture-project"
scope = sha256(json.dumps("suite-chat:" + route["scope"]).encode()).hexdigest()
owner = dict(scope=scope, route="suite-embedded:" + route["owner"], operations=[operation])
def enroll(project_id, role, name, endpoints, **fields):
    identity = name + "-" + key
    api.register_service(dict(schema_version=1, project_id=project_id, actor_id=identity, service_id=identity,
        role=role, api_operations=endpoints, principal=dict(kind="human", id=identity), **fields),
        operator_id="fixture-admin")
    return api.issue_credential(project_id, identity, role, service_id=identity)["token"]
client = enroll(project, "client", "launcher", [
    "evaluate", "getOwnApprovalStatus", "verifyDecisionPrincipal", "getConversationProviderStartRequirement",
    "reserveConversationProviderStart", "withdrawConversationProviderStart", "confirmConversationProviderStart",
    "releaseUnsubmittedConversationProviderStart",
], owners=[owner])
consent = dict(source=source, destination=destination, client_project=project, client_service="launcher-"+key,
               scope=scope, route=owner["route"], operation=operation)
for side, name in ((source, "sender"), (destination, "receiver")):
    enroll(side, "operator", name, ["reviewApproval"], owners=[owner], project_consents=[consent])
reviewer = enroll(project, "operator", "reviewer", ["getApproval", "reviewApproval"], owners=[owner])
print(json.dumps(dict(actor="launcher-"+key, token=client, reviewer=reviewer)))
`,
        join(root, "sentinel.sqlite3"),
        key,
        JSON.stringify(created.fixtureRoute),
        source.id,
        target,
        delegated ? "delegation.assign" : "conversation.start",
      ]);
      callers.set(key, JSON.parse(stdout));
      return created;
    };
    expect(await openChat(parent, "peer", destination.id)).toMatchObject({
      response: { sessionConfirmed: true },
    });
    standalone = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "standalone"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
      quotaMaxAge: 180,
    });
    const occupied = await standalone.start({
      operationId: "project-parent-payer-blocker",
      provider: "codex",
      environmentId: profiles.work.environmentId,
      cwd: ".",
      model: "fixture-model",
    });
    expect(occupied.status).toBe("completed");
    const operation = "start-in-approved-project";
    const launch = (
      chat: string,
      id: string,
      environment: Environment,
      projectId: string | undefined,
      interruption?:
        | "lost-reply"
        | "lost-handoff"
        | "lost-seal-reply"
        | "removed-project"
        | "observe-only",
    ) =>
      suite(
        "captured-tool",
        {
          parent: chat,
          name: tool,
          arguments: {
            operation_id: id,
            provider: "codex",
            environment_id: environment.environmentId,
            ...(projectId === undefined
              ? { cwd: workspace }
              : { project_id: projectId }),
            settings: { model: "fixture-model" },
            ...(delegated
              ? { instruction: "Read the exact authorized project." }
              : {}),
          },
        },
        interruption,
      );
    const inspect = (chat: string, id: string) =>
      suite("captured-tool", {
        parent: chat,
        name: "inspect_execution_operation",
        arguments: { operation_id: id },
      });
    if (delegated)
      expect(
        await launch(
          parent,
          "project-with-observing-policy",
          profiles.peer,
          destination.id,
          "observe-only",
        ),
      ).toMatchObject({ error: { code: "policy_unavailable" } });
    const review = await launch(
      parent,
      operation,
      profiles.peer,
      destination.id,
    );
    expect(review.error?.code).toBe("policy_approval_required");
    expect(
      await launch(parent, operation, profiles.peer, revoked.id),
    ).toMatchObject({
      error: { code: "conflict" },
    });
    const approval = review.error?.message.match(
      /Approval ID ([\w:-]+)\./,
    )?.[1];
    expect(approval).toBeTruthy();
    const reviewer = callers.get(parent)?.reviewer;
    if (delegated) {
      const details = await fetch(`${sentinel.url}/v1/approvals/${approval}`, {
        headers: { authorization: `Bearer ${reviewer}` },
      });
      expect(details.status).toBe(200);
      expect(await details.json()).toMatchObject({
        request: { context: { cancel_unanswered_seconds: 60 } },
      });
    }
    expect(
      (
        await fetch(`${sentinel.url}/v1/approvals/${approval}/review`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${reviewer}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    expect(
      await launch(parent, operation, profiles.peer, destination.id),
    ).toMatchObject({ error: { code: "provider_start_waiting" } });
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    await writeFile(marker, "advance", { mode: 0o600 });
    expect(
      await launch(
        parent,
        operation,
        profiles.peer,
        destination.id,
        "lost-reply",
      ),
    ).toMatchObject(
      delegated
        ? { response: { status: "uncertain" } }
        : { error: { code: "host_unavailable", uncertain: true } },
    );
    expect(
      await suite("suite-project-remove", { projectId: destination.id }),
    ).toMatchObject({ removed: true });
    expect(await suite("suite-tools-revoke", { parent })).toMatchObject({
      revoked: true,
    });
    expect(
      await launch(parent, operation, profiles.peer, destination.id),
    ).toMatchObject({
      response: { status: "completed" },
    });
    const recovered = (await inspect(parent, operation)).response?.operation;
    expect(recovered).toMatchObject({
      status: "completed",
      child_operation_id: expect.any(String),
      result: {
        cwd: destination.path,
        project_id: destination.id,
        ...(delegated
          ? { execution_id: expect.any(String), turn_id: expect.any(String) }
          : {}),
      },
    });
    expect((await inspect(parent, operation)).response?.operation).toEqual(
      recovered,
    );
    expect(await effects(profiles.peer)).toEqual({
      threads: 2,
      turns: delegated ? 1 : 0,
      rejected: 0,
    });

    const revokedParent = "project-removal-parent";
    expect(
      await openChat(revokedParent, "alternate", revoked.id),
    ).toMatchObject({
      response: { sessionConfirmed: true },
    });
    const cancelled = "remove-target-before-start";
    expect(
      await launch(
        revokedParent,
        cancelled,
        profiles.alternate,
        revoked.id,
        "removed-project",
      ),
    ).toMatchObject({
      response: { status: "failed", error: { code: "workspace_scope" } },
    });

    const lostOnRevocation = "lose-handoff-before-capture-revocation";
    const selectedProject = delegated ? source.id : undefined;
    const pendingRevocation = (interruption?: "lost-handoff") =>
      launch(
        revokedParent,
        lostOnRevocation,
        profiles.alternate,
        selectedProject,
        interruption,
      );
    expect(await pendingRevocation("lost-handoff")).toMatchObject({
      error: { code: "host_unavailable", uncertain: true },
    });
    expect(
      await suite("suite-tools-revoke", { parent: revokedParent }),
    ).toMatchObject({ revoked: true });
    expect(
      await launch(
        revokedParent,
        "new-key-after-revocation",
        profiles.alternate,
        selectedProject,
      ),
    ).toMatchObject({ error: { code: "unauthorized" } });
    expect(
      await launch(
        revokedParent,
        lostOnRevocation,
        profiles.alternate,
        delegated ? undefined : source.id,
      ),
    ).toMatchObject({ error: { code: "conflict" } });
    expect(await inspect(revokedParent, lostOnRevocation)).toMatchObject({
      error: { code: "not_found", uncertain: true },
    });
    const retryAfterRevocation = (await pendingRevocation()).response;
    expect(retryAfterRevocation).toMatchObject({
      status: "failed",
      error: { code: "authority_revoked" },
    });
    expect(
      (await inspect(revokedParent, lostOnRevocation)).response?.operation,
    ).toEqual(retryAfterRevocation);

    expect(await effects(profiles.alternate)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    expect(
      await standalone.start({
        operationId: "reuse-removed-project-payer-slot",
        provider: "codex",
        model: "fixture-model",
        environmentId: profiles.alternate.environmentId,
        cwd: ".",
      }),
    ).toMatchObject({ status: "completed" });

    const interrupted = await register(
      "Fixture interrupted target",
      join(workspace, "interrupted-target"),
      "drift",
    );
    const interruptedParent = "interrupted-project-parent";
    expect(
      await openChat(interruptedParent, "drift", interrupted.id),
    ).toMatchObject({
      response: { sessionConfirmed: true },
    });
    const lost = "lose-target-before-owner-handoff";
    const handoff = (interruption?: "lost-handoff" | "lost-seal-reply") =>
      launch(
        interruptedParent,
        lost,
        profiles.drift,
        interrupted.id,
        interruption,
      );
    for (const attempt of [1, 2]) {
      expect(
        await handoff("lost-handoff"),
        `lost handoff ${attempt}`,
      ).toMatchObject({
        error: { code: "host_unavailable", uncertain: true },
      });
    }
    expect(
      await suite("suite-project-remove", { projectId: interrupted.id }),
    ).toMatchObject({ removed: true });
    expect(await inspect(interruptedParent, lost)).toMatchObject({
      error: { code: "not_found", uncertain: true },
    });
    const waiting = {
      operationId: "reuse-interrupted-project-payer-slot",
      provider: "codex" as const,
      model: "fixture-model",
      environmentId: profiles.drift.environmentId,
      cwd: ".",
    };
    expect(await standalone.start(waiting)).toMatchObject({
      status: "pending",
      error: { code: "provider_start_waiting" },
    });
    const sealed = {
      status: "failed",
      child_operation_id: expect.any(String),
      error: { code: "workspace_scope" },
    };
    expect(await handoff("lost-seal-reply")).toMatchObject({
      error: { code: "host_unavailable", uncertain: true },
    });
    expect(await standalone.start(waiting)).toMatchObject({
      status: "pending",
      error: { code: "provider_start_waiting" },
    });
    expect(
      (await inspect(interruptedParent, lost)).response?.operation,
    ).toMatchObject(sealed);
    expect(await handoff()).toMatchObject({ response: sealed });
    expect(await effects(profiles.drift)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    expect(await standalone.start(waiting)).toMatchObject({
      status: "completed",
    });

    const { stdout } = await execute(paths.policyPython, [
      "-c",
      `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    db.row_factory = sqlite3.Row
    print(json.dumps([dict(row) for row in db.execute(
        "SELECT operation_key, provider_route, state, execution_id FROM conversation_provider_starts"
    )]))
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const slots = JSON.parse(stdout) as {
      operation_key: string;
      provider_route: string;
      state: string;
      execution_id: string | null;
    }[];
    expect(slots).toHaveLength(10);
    expect(
      slots.filter((slot) => slot.operation_key.startsWith("suite-create:")),
    ).toHaveLength(3);
    const direct = slots.find(
      (slot) => slot.operation_key === occupied.ownerOperationId,
    );
    const executionId = delegated
      ? recovered?.result.execution_id
      : recovered?.child_operation_id;
    expect(
      slots.find((slot) => slot.execution_id === executionId),
    ).toMatchObject({
      operation_key: expect.stringMatching(/^suite-tool:/),
      provider_route: direct?.provider_route,
      state: "started",
    });
    expect(slots.filter((slot) => slot.state === "unsubmitted")).toEqual([
      expect.objectContaining({
        operation_key: expect.stringMatching(/^suite-tool:/),
        execution_id: null,
      }),
      expect.objectContaining({
        operation_key: expect.stringMatching(/^suite-tool:/),
        execution_id: null,
      }),
      expect.objectContaining({
        operation_key: expect.stringMatching(/^suite-tool:/),
        execution_id: null,
      }),
    ]);
  } finally {
    standalone?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
}

test.for(["codex", "opencode"] as const)(
  "charges one payer start for a captured Suite delegation from a %s parent and recovers its task",
  { timeout: windows ? 240_000 : 120_000 },
  exerciseCapturedDelegation,
);

async function managedWorkerMcp(
  root: string,
  paths: NonNullable<ReturnType<typeof fixturePaths>>,
) {
  const store = join(root, "managed-mcp");
  await execute(paths.python, [
    "-c",
    `import sys
from pathlib import Path
from mcp_manager import Manager
Manager(home=Path(sys.argv[1])).ensure_registered("example", {"command": sys.executable, "args": ["-V"]},
    server_id="fixture", publisher_revision=1)`,
    store,
  ]);
  return {
    store,
    resources: {
      mcp: {
        add: [
          {
            required: false,
            target: {
              kind: "managed",
              store,
              publisher_id: "example",
              server_id: "fixture",
            },
          },
        ],
      },
    },
  };
}

test.for(["pinned-start", "task", "opencode-start"] as const)(
  "reviews inherited MCP servers before a captured %s and blocks substitution at handoff",
  { timeout: windows ? 240_000 : 120_000 },
  (worker, context) =>
    exerciseCapturedDelegation(
      worker === "opencode-start" ? "opencode" : "codex",
      context,
      worker,
    ),
);

test(
  "reviews the live task catalog before the first prompt and accounts for stopped workers",
  { timeout: windows ? 400_000 : 170_000 },
  (context) => exerciseCapturedDelegation("codex", context, "live-task"),
);

test(
  "closes a pinned task after the live review window and never dispatches a late approval",
  { timeout: windows ? 300_000 : 140_000 },
  (context) => exerciseCapturedDelegation("codex", context, "pinned-live"),
);

async function exerciseCapturedDelegation(
  parentProvider: "codex" | "opencode",
  context: TestContext,
  mcpWorker?:
    | "pinned-start"
    | "task"
    | "opencode-start"
    | "live-task"
    | "pinned-live",
) {
  const paths = fixturePaths();
  const pinnedLive = mcpWorker === "pinned-live";
  const liveReview = pinnedLive || mcpWorker === "live-task";
  const maxStarts = pinnedLive ? 3 : 6;
  const crossProvider = parentProvider === "opencode";
  if (
    !paths ||
    (crossProvider && !process.env.CONDUCTOR_NATIVE_OPENCODE_BINARY)
  )
    return context.skip();
  const parentThreads = crossProvider ? 0 : 1;
  const root = await mkdtemp(join(await realpath(tmpdir()), "cd-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let standalone: ConversationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
      carrier,
      admin,
    } = await startProviderFixture(
      root,
      paths,
      cleanup,
      liveReview ? ["delegation.worker_tools"] : [],
      crossProvider ? ["--opencode-parent"] : [],
      liveReview ? maxStarts : crossProvider ? 1 : 2,
    );
    if (crossProvider) {
      await execute(paths.policyPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = "conversation-quota"
controller = dict(field="context.provider", op="eq", value="opencode")
worker = dict(field="context.provider", op="eq", value="codex")
draft = s.save_draft(dict(schema_version=1, id=policy, operation="conversation.start",
    scope=dict(type="project", id="fixture-project"), rules=[
    dict(id="check-cap", effect="DENY", reason="Require OpenRouter headroom.", guard=controller,
         when={"not": dict(field="context.quota_spending_cap.remaining.usd", op="gte", value=10)}),
    dict(id="check-worker", effect="DENY", reason="Require worker allowance.", guard=worker,
         when={"not": dict(field="context.quota_state", op="in", value=["available", "unlimited"])})]),
    expected_generation=s.get_policy(policy)["draft_generation"])
s.publish(policy, expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
      ]);
    }
    const suite = async (
      operation: "chat-create" | "captured-tool" | "cleanup",
      args: Record<string, unknown> = {},
      interruption?: "lost-receipt" | "revoked",
    ) => {
      const { stdout } = await execute(
        paths.python,
        [
          fileURLToPath(
            new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
          ),
          root,
          paths.suite,
          operation,
          JSON.stringify(args),
        ],
        {
          env: {
            ...process.env,
            CARRIER_URL: carrier,
            CARRIER_DATABASE: join(root, "carrier.sqlite3"),
            SUITE_CONDUCTOR_CAPTURED_TOOLS: "1",
            SUITE_CONDUCTOR_CHAT_ROUTE: "1",
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_STATE_DIR: join(root, "captured-conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: project,
            CONDUCTOR_SENTINEL_ACTOR: actor,
            CONDUCTOR_SENTINEL_TOKEN: peerClient,
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
            ...(mcpWorker === "live-task" && {
              CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS: "60",
            }),
            CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY:
              liveReview && operation === "chat-create" ? "1" : "0",
            SUITE_CONDUCTOR_PIN_CODEX_ACCESS:
              mcpWorker === "pinned-start" || pinnedLive ? "1" : "0",
            CONDUCTOR_FIXTURE_DROP_CAPTURED_TASK_RECEIPT:
              interruption === "lost-receipt" ? "1" : "0",
            CONDUCTOR_FIXTURE_REVOKE_CAPTURED_TASK_HANDOFF:
              interruption === "revoked" ? "1" : "0",
          },
        },
      );
      return JSON.parse(stdout) as {
        error?: { code: string; message: string; uncertain: boolean };
        response?: {
          operation?: {
            status: string;
            child_operation_id: string;
            result?: { execution_id: string; turn_id: string };
          };
          status?: string;
          execution_outcome?: string;
        };
      };
    };
    cleanup.unshift(async () => {
      await suite("cleanup");
    });
    const create = (key: string, profile: "peer" | "alternate" | "drift") =>
      suite("chat-create", {
        key,
        profile: crossProvider ? `controller-${profile}` : profile,
        provider: parentProvider,
        model: crossProvider ? "openrouter/openai/gpt-4o" : "fixture-model",
        ...(crossProvider && {
          toolWorkerEnvironmentId: profiles[profile].environmentId,
          toolWorkerPermissionMode: "read-only",
        }),
        ...(!crossProvider && { permissionMode: "read-only" }),
        cwd: workspace,
        suiteTools: true,
      });
    await execute(paths.policyPython, [
      "-c",
      `import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
for example in ("codex-worker-review.json", "codex-captured-worker-review.json"):
    policy = json.loads(files("sentinel").joinpath("examples", example).read_text())
    policy["scope"]["id"] = "fixture-project"
    draft = s.save_draft(policy)
    s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
    ]);
    const parent = "delegating-captured-parent";
    if (liveReview) {
      const database = join(root, "sentinel.sqlite3");
      await execute(paths.policyPython, [
        "-c",
        `import sys
from sentinel import Sentinel
from sentinel.mcp_capabilities import catalog_policy
from importlib.resources import files
import json
s = Sentinel(sys.argv[1])
gate = json.loads(files("sentinel").joinpath("examples", "codex-task-tool-review.json").read_text())
gate["scope"]["id"] = "fixture-project"
draft = s.save_draft(gate)
s.publish(gate["id"], expected_generation=draft["draft_generation"])
policy = catalog_policy({"servers":{"agent_manager_task_result":["submit_task_result"]}},
    "fixture-project","delegation.worker_tools")
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        database,
      ]);
      const created = await create(parent, "peer");
      expect(created, JSON.stringify(created)).toMatchObject({
        response: { sessionConfirmed: true },
      });
      const reporter = (changed = false) => ({
        name: "agent_manager_task_result",
        runtimeStatus: "connected",
        serverCapabilities: {},
        tools: {
          submit_task_result: {
            name: "submit_task_result",
            inputSchema: {
              type: "object",
              ...(changed && { additionalProperties: false }),
            },
          },
        },
      });
      const catalog = (...servers: unknown[]) =>
        writeFile(
          join(profiles.peer.native, "fixture-catalog.json"),
          JSON.stringify(servers),
        );
      const instruction = "Read the private fixture report.";
      const run = (id: string) =>
        suite("captured-tool", {
          parent,
          name: "delegate_conversation_task",
          arguments: {
            operation_id: id,
            provider: "codex",
            environment_id: profiles.peer.environmentId,
            cwd: workspace,
            settings: { model: "fixture-model" },
            instruction,
          },
        });
      const check = async (threads: number, turns = 0) => {
        expect(await effects(profiles.peer)).toEqual({
          threads,
          turns,
          rejected: 0,
        });
      };
      if (!pinnedLive) {
        await catalog();
        const missing = await run("missing-reporter");
        expect(missing, JSON.stringify(missing)).toMatchObject({
          response: { status: "failed" },
        });
        await check(2);
        await catalog(reporter(), { ...reporter(), name: "unexpected" });
        const denied = await run("unexpected-server");
        expect(denied, JSON.stringify(denied)).toMatchObject({
          response: { status: "failed" },
        });
        await check(3);
        await run("unexpected-server");
        await check(3);
      }
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const cases = pinnedLive
        ? ([
            ["late", 2],
            ["approved", 3],
          ] as const)
        : ([
            ["rejected", 4],
            ["drift", 5],
            ["approved", 6],
          ] as const);
      for (const [state, threads] of cases) {
        await catalog(reporter());
        const running = run(`${state}-worker`);
        const waitForReview = async () => {
          for (let i = 0; i < 180; i++) {
            const pending = (await (
              await fetch(`${sentinel.url}/v1/approvals`, { headers })
            ).json()) as {
              approval_id: string;
              request: { operation: string };
            }[];
            const live = pending.find(
              (item) => item.request.operation === "delegation.worker_tools",
            );
            if (live) return live;
            const early = await Promise.race([
              running,
              new Promise<undefined>((resolve) =>
                setTimeout(() => resolve(undefined), 250),
              ),
            ]);
            if (early) throw Error(JSON.stringify(early));
          }
          throw Error("Timed out waiting for live tool review");
        };
        const review = await waitForReview();
        expect(review).toMatchObject({
          request: {
            context: {
              assignment_decision_id: expect.any(String),
              suite_task_tools: {
                task_id: expect.any(String),
                worker_id: expect.any(String),
                capture_digest: expect.stringMatching(/^sha256:/),
              },
              mcp_capabilities: {
                connected: 1,
                missing: 0,
                required: 1,
                definition_digest: expect.stringMatching(/^sha256:/),
              },
            },
          },
        });
        expect(JSON.stringify(review)).not.toContain(instruction);
        await check(threads);
        if (state === "late") {
          const closed = await running;
          expect(closed, JSON.stringify(closed)).toMatchObject({
            response: { status: "failed" },
          });
          await check(threads);
        }
        if (state === "drift") await catalog(reporter(true));
        expect(
          (
            await fetch(
              `${sentinel.url}/v1/approvals/${review.approval_id}/review`,
              {
                method: "POST",
                headers,
                body: JSON.stringify({
                  resolution: state === "rejected" ? "rejected" : "approved",
                }),
              },
            )
          ).status,
        ).toBe(200);
        const result =
          state === "late" ? await run("late-worker") : await running;
        expect(result, JSON.stringify(result)).toMatchObject({
          response: { status: state === "approved" ? "completed" : "failed" },
        });
        await check(threads, state === "approved" ? 1 : 0);
      }
      const { stdout } = await execute(paths.policyPython, [
        "-c",
        `import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
    print(db.execute("SELECT count(distinct execution_id) FROM conversation_provider_starts WHERE state='started'").fetchone()[0])`,
        database,
      ]);
      expect(Number(stdout)).toBe(maxStarts);
      expect(await run("over-budget")).toMatchObject({
        error: { code: "provider_start_waiting" },
      });
      await check(maxStarts, 1);
      return;
    }
    if (mcpWorker) {
      const { store, resources } = await managedWorkerMcp(root, paths);
      const created = await suite("chat-create", {
        key: parent,
        profile: crossProvider ? "controller-peer" : "peer",
        provider: parentProvider,
        model: crossProvider ? "openrouter/openai/gpt-4o" : "fixture-model",
        ...(crossProvider
          ? {
              toolWorkerEnvironmentId: profiles.peer.environmentId,
              toolWorkerPermissionMode: "read-only",
            }
          : { permissionMode: "read-only" }),
        cwd: workspace,
        suiteTools: true,
        resources,
      });
      expect(created, JSON.stringify(created)).toMatchObject({
        response: { sessionConfirmed: true },
      });
      const task = mcpWorker === "task";
      const run = (id: string, change = false) =>
        suite("captured-tool", {
          parent,
          name: task ? "delegate_conversation_task" : "start_conversation",
          fixtureChangeWorkerMcp: change,
          fixtureInspectWorkerMcp: true,
          arguments: {
            operation_id: id,
            provider: "codex",
            environment_id: profiles.peer.environmentId,
            cwd: workspace,
            settings: { model: "fixture-model" },
            ...(task && { instruction: "Read the retained fixture report." }),
          },
        });
      for (const change of [true, false]) {
        const id = change ? "reject-mcp-drift" : "review-mcp-worker";
        const pending = await run(id);
        expect(pending, JSON.stringify(pending)).toMatchObject({
          error: { code: "policy_approval_required" },
        });
        const approval = pending.error?.message.match(
          /Approval ID ([\w:-]+)\./,
        )?.[1];
        expect(approval).toBeTruthy();
        expect(await effects(profiles.peer)).toEqual({
          threads: parentThreads,
          turns: 0,
          rejected: 0,
        });
        const url = `${sentinel.url}/v1/approvals/${approval}`;
        const headers = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        const review = await (await fetch(url, { headers })).json();
        expect(review).toMatchObject({
          request: {
            context: {
              suite_worker_mcp: {
                server_count: 1,
                required_count: 0,
                selection_digest: expect.stringMatching(/^sha256:/),
                resource_digest: expect.stringMatching(/^sha256:/),
                suite_tool_capture_digest: expect.stringMatching(/^sha256:/),
              },
            },
          },
        });
        expect(JSON.stringify(review)).not.toContain(store);
        expect(
          (
            await fetch(`${url}/review`, {
              method: "POST",
              headers,
              body: JSON.stringify({ resolution: "approved" }),
            })
          ).status,
        ).toBe(200);
        const launched = await run(id, change);
        expect(launched, JSON.stringify(launched)).toMatchObject({
          response: { status: change ? "failed" : "completed" },
          workerSelectionMatches: true,
        });
        expect(await effects(profiles.peer)).toEqual({
          threads: parentThreads + (change ? 0 : 1),
          turns: !change && task ? 1 : 0,
          rejected: 0,
        });
      }
      return;
    }
    const created = await create(parent, "peer");
    expect(created, JSON.stringify(created)).toMatchObject({
      response: { sessionConfirmed: true },
    });
    standalone = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "standalone"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
      quotaMaxAge: 180,
    });
    const unbound = await suite("captured-tool", {
      parent,
      name: "start_conversation",
      fixtureDropParentOperation: true,
      arguments: {
        operation_id: "unbound-worker",
        provider: "codex",
        environment_id: profiles.peer.environmentId,
        cwd: workspace,
        settings: { model: "fixture-model" },
      },
    });
    expect(unbound, JSON.stringify(unbound)).toMatchObject({
      error: { code: "authority_changed" },
    });
    const blocking = await standalone.start({
      operationId: "occupies-captured-delegation-payer",
      provider: "codex",
      environmentId: profiles.work.environmentId,
      cwd: ".",
      model: "fixture-model",
    });
    expect(blocking.status).toBe("completed");
    const rejectedParent = "rejecting-delegated-prompt-parent";
    if (crossProvider) {
      // Both controllers use the same OpenRouter key, independent of their Codex workers.
      expect(await create(rejectedParent, "alternate")).toMatchObject({
        error: { code: "provider_start_waiting" },
        startup: { status: "pending", executionId: null },
        owner: null,
      });
    }
    await admin(
      "budget",
      "delegation-tree",
      "set",
      project,
      "--max-depth",
      "1",
      "--max-descendants",
      "1",
      "--max-children",
      "1",
      "--reason",
      "Allow one delegated task per captured parent.",
    );
    const operationId = "assign-captured-task";
    const peerGroupId = randomUUID();
    const delegate = (
      parentChat: string,
      id: string,
      target: Environment,
      interruption?: "lost-receipt" | "revoked",
    ) =>
      suite(
        "captured-tool",
        {
          parent: parentChat,
          name: "delegate_conversation_task",
          arguments: {
            operation_id: id,
            provider: "codex",
            environment_id: target.environmentId,
            cwd: workspace,
            instruction: "Read the retained fixture report.",
            settings: { model: "fixture-model" },
            ...(id === operationId ? { peer_group_id: peerGroupId } : {}),
          },
        },
        interruption,
      );
    const inspect = (parentChat: string, id: string) =>
      suite("captured-tool", {
        parent: parentChat,
        name: "inspect_execution_operation",
        arguments: { operation_id: id },
      });
    const direct = (chat: string, target: Environment, changeWorker = false) =>
      suite("captured-tool", {
        parent: chat,
        name: "start_conversation",
        ...(changeWorker && {
          fixtureWorkerAtHandoff: profiles.work.environmentId,
        }),
        arguments: {
          operation_id: changeWorker
            ? "changed-worker"
            : "start-captured-worker",
          provider: "codex",
          environment_id: target.environmentId,
          cwd: workspace,
          settings: { model: "fixture-model" },
        },
      });
    if (crossProvider) {
      expect(await direct(parent, profiles.work)).toMatchObject({
        error: { code: "validation" },
      });
      expect(await direct(parent, profiles.peer)).toMatchObject({
        error: { code: "provider_start_waiting" },
      });
    }
    expect(await delegate(parent, operationId, profiles.peer)).toMatchObject({
      error: { code: "provider_start_waiting" },
    });
    expect(await inspect(parent, operationId)).toMatchObject({
      error: { code: "provider_start_waiting" },
    });
    expect(await effects(profiles.peer)).toEqual({
      threads: parentThreads,
      turns: 0,
      rejected: 0,
    });
    await writeFile(marker, "advance", { mode: 0o600 });
    expect(
      await delegate(parent, operationId, profiles.peer, "lost-receipt"),
    ).toMatchObject({ response: { status: "uncertain" } });
    const task = (await inspect(parent, operationId)).response?.operation;
    expect(task).toMatchObject({
      status: "completed",
      result: { execution_id: expect.any(String), turn_id: expect.any(String) },
    });
    expect((await inspect(parent, operationId)).response?.operation).toEqual(
      task,
    );
    expect(await effects(profiles.peer)).toEqual({
      threads: parentThreads + 1,
      turns: 1,
      rejected: 0,
    });

    const workerAccess = async () =>
      (await readFile(join(profiles.peer.native, "access.jsonl"), "utf8"))
        .trim()
        .split(/\r?\n/u)
        .map((line) => JSON.parse(line));
    const readOnly = { sandbox: "read-only", approvalPolicy: "on-request" };
    expect((await workerAccess()).at(-1)).toEqual(readOnly);
    expect(await delegate(parent, "second-child", profiles.peer)).toMatchObject(
      {
        error: { code: "policy_denied" },
      },
    );
    expect(await effects(profiles.peer)).toMatchObject({
      threads: parentThreads + 1,
    });
    expect(await create(rejectedParent, "alternate")).toMatchObject({
      response: { sessionConfirmed: true },
    });
    await writeFile(join(profiles.alternate.native, "reject-first-turn"), "");
    const rejected = "task-with-rejected-first-prompt";
    await delegate(rejectedParent, rejected, profiles.alternate);
    const failed = (await inspect(rejectedParent, rejected)).response
      ?.operation;
    expect(failed?.child_operation_id).toEqual(expect.any(String));
    await expect
      .poll(() =>
        suite("captured-tool", {
          parent: rejectedParent,
          name: "get_delegated_task",
          arguments: { task_id: failed?.child_operation_id },
        }),
      )
      .toMatchObject({
        response: { status: "failed", execution_outcome: "failed" },
      });
    expect(await effects(profiles.alternate)).toEqual({
      threads: parentThreads + 1,
      turns: 0,
      rejected: 1,
    });
    await inspect(rejectedParent, rejected);
    expect(await effects(profiles.alternate)).toEqual({
      threads: parentThreads + 1,
      turns: 0,
      rejected: 1,
    });
    const revokedParent = "revoked-delegated-parent";
    expect(await create(revokedParent, "drift")).toMatchObject({
      response: { sessionConfirmed: true },
    });
    if (crossProvider) {
      const drifted = await suite("captured-tool", {
        parent: revokedParent,
        name: "start_conversation",
        fixtureWorkerModeAtHandoff: "full-access",
        arguments: {
          operation_id: "changed-worker-mode",
          provider: "codex",
          environment_id: profiles.drift.environmentId,
          cwd: workspace,
          settings: { model: "fixture-model" },
        },
      });
      expect(drifted, JSON.stringify(drifted)).toMatchObject({
        response: { status: "failed" },
      });
      expect(await effects(profiles.drift)).toMatchObject({ threads: 0 });
      const changed = await direct(revokedParent, profiles.drift, true);
      expect(changed, JSON.stringify(changed)).toMatchObject({
        response: { status: "failed" },
      });
      expect(await effects(profiles.drift)).toMatchObject({ threads: 0 });
    }
    const revoked = "revoked-delegation-at-handoff";
    expect(
      await delegate(revokedParent, revoked, profiles.drift, "revoked"),
    ).toMatchObject({ response: { status: "failed" } });
    expect(
      (await inspect(revokedParent, revoked)).response?.operation,
    ).toMatchObject({ status: "failed" });
    expect(await effects(profiles.drift)).toEqual({
      threads: parentThreads,
      turns: 0,
      rejected: 0,
    });
    expect(
      await standalone.start({
        operationId: "reuse-revoked-delegation-slot",
        provider: "codex",
        model: "fixture-model",
        environmentId: profiles.drift.environmentId,
        cwd: ".",
      }),
    ).toMatchObject({ status: "completed" });
    const { stdout } = await execute(paths.policyPython, [
      "-c",
      `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    db.row_factory = sqlite3.Row
    print(json.dumps([dict(row) for row in db.execute(
        "SELECT operation_key, provider_route, state, execution_id FROM conversation_provider_starts"
    )]))
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const slots = JSON.parse(stdout) as {
      operation_key: string;
      provider_route: string;
      state: string;
      execution_id: string;
    }[];
    expect(slots).toHaveLength(crossProvider ? 10 : 8);
    const controllers = slots.filter(({ operation_key }) =>
      operation_key.startsWith("suite-create:"),
    );
    expect(controllers).toHaveLength(3);
    expect(controllers.every(({ state }) => state === "started")).toBe(true);
    const standaloneSlot = slots.find(
      ({ operation_key }) => operation_key === blocking.ownerOperationId,
    );
    const parentSlot = controllers.find(
      ({ operation_key }) => operation_key === `suite-create:${parent}`,
    );
    expect(parentSlot?.provider_route).toEqual(
      crossProvider
        ? expect.stringMatching(/^native-openrouter:/)
        : standaloneSlot?.provider_route,
    );
    const assignmentSlot = slots.find(
      ({ execution_id }) => execution_id === task?.result?.execution_id,
    );
    expect(assignmentSlot).toMatchObject({
      operation_key: expect.stringMatching(/^suite-tool:/),
      provider_route: standaloneSlot?.provider_route,
      state: "started",
    });
    const rejectedSlot = slots.find(
      ({ provider_route, operation_key, state }) =>
        provider_route !== standaloneSlot?.provider_route &&
        operation_key.startsWith("suite-tool:") &&
        state === "started",
    );
    expect(rejectedSlot).toMatchObject({
      operation_key: expect.stringMatching(/^suite-tool:/),
      state: "started",
      execution_id: expect.any(String),
    });
    expect(slots.find(({ state }) => state === "unsubmitted")).toMatchObject({
      operation_key: expect.stringMatching(/^suite-tool:/),
      execution_id: null,
    });
    if (crossProvider) {
      await admin(
        "budget",
        "delegation-provider-starts",
        "set",
        project,
        "--window-seconds",
        "60",
        "--max-starts",
        "2",
        "--reason",
        "Allow the original waiting direct start.",
      );
      const started = await direct(parent, profiles.peer);
      expect(started, JSON.stringify(started)).toMatchObject({
        response: { status: "completed" },
      });
      expect(await direct(parent, profiles.peer)).toEqual(started);
      expect(await workerAccess()).toEqual([readOnly, readOnly]);
      expect(await effects(profiles.peer)).toEqual({
        threads: 2,
        turns: 1,
        rejected: 0,
      });
    }
  } finally {
    standalone?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
}

test("shares verified payer windows with paired project launches and recovers the original receipt", {
  timeout: windows ? 360_000 : 150_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "ppr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let standalone: ConversationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
    } = await startProviderFixture(root, paths, cleanup);
    const paired = async (
      action: "project-relay" | "paired-cleanup",
      args: Record<string, unknown> = {},
      interruption?:
        | "lost-reply"
        | "lost-handoff"
        | "changed-before-retry"
        | "strip-status"
        | "strip-prepare",
    ) => {
      const { stdout } = await execute(
        paths.python,
        [
          fileURLToPath(
            new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
          ),
          root,
          paths.suite,
          action,
          JSON.stringify(args),
        ],
        {
          env: {
            ...process.env,
            SUITE_CONDUCTOR_NODE: process.execPath,
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_STATE_DIR: join(root, "paired-conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: project,
            CONDUCTOR_SENTINEL_ACTOR: actor,
            CONDUCTOR_SENTINEL_TOKEN: peerClient,
            SUITE_CONDUCTOR_PROJECT_CODEX_MAX_BACKGROUND_AGENTS:
              args.profile === "peer" ? "1" : undefined,
            SUITE_CONDUCTOR_PIN_PROJECT_CODEX_ACCESS:
              args.profile === "peer" &&
              (args.command as { name?: string })?.name === "start"
                ? "1"
                : "0",
            CONDUCTOR_FIXTURE_STRIP_ACCESS:
              interruption === "strip-status"
                ? "inspect_create"
                : interruption === "strip-prepare"
                  ? "prepare_create"
                  : "",
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS:
              args.profile === "alternate" ? undefined : "180",
            CONDUCTOR_FIXTURE_DROP_COMPANION_START_REPLY:
              interruption === "lost-reply" ? "1" : "0",
            CONDUCTOR_FIXTURE_REFRESH_COMPANION_PAYER:
              interruption === "changed-before-retry" ? "1" : "0",
            CONDUCTOR_FIXTURE_LOSE_COMPANION_HANDOFF:
              interruption === "changed-before-retry" ||
              interruption === "lost-handoff"
                ? "1"
                : "0",
          },
        },
      );
      return JSON.parse(stdout) as {
        response?: {
          status: string;
          conversationId?: string;
          error?: { code: string };
        };
        error?: { code: string };
      };
    };
    cleanup.unshift(async () => {
      await paired("paired-cleanup");
    });
    standalone = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "standalone"),
      quotaMaxAge: 180,
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    });
    const direct = await standalone.start({
      operationId: "standalone-occupies-project-payer",
      provider: "codex",
      model: "fixture-model",
      environmentId: profiles.work.environmentId,
      cwd: ".",
    });
    expect(direct.status).toBe("completed");
    const launch = (
      profile: "peer" | "alternate" | "drift" | "work",
      operationId: string,
    ) => ({
      profile,
      command: {
        name: "start",
        provider: "codex",
        environmentId: profiles[profile].environmentId,
        operationId,
      },
    });
    const peer = launch("peer", "project-start-peer");
    const inspect = {
      profile: "peer",
      command: { name: "operation", operationId: peer.command.operationId },
    };
    const waiting = {
      response: {
        status: "pending",
        error: { code: "provider_start_waiting" },
      },
    };
    const stripped = await paired(
      "project-relay",
      launch("peer", "missing-prepared-pin"),
      "strip-prepare",
    );
    expect(stripped, JSON.stringify(stripped)).toMatchObject({
      error: { code: "provider_start_unavailable" },
    });
    expect(await paired("project-relay", peer)).toMatchObject(waiting);
    expect(await paired("project-relay", inspect)).toMatchObject(waiting);
    expect(await paired("project-relay", peer)).toMatchObject(waiting);
    expect((await effects(profiles.peer)).threads).toBe(0);
    // The default fixture policy also requires separate launch quota evidence.
    expect(
      await paired("project-relay", launch("alternate", "no-launch-quota")),
    ).toMatchObject({ error: { code: "policy_denied" } });
    expect((await effects(profiles.alternate)).threads).toBe(0);
    await execute(paths.policyPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
key = "conversation-quota"
draft = s.save_draft(dict(schema_version=1, id=key, operation="conversation.start",
    scope=dict(type="project", id="fixture-project"),
    rules=[dict(id="verified-payer", effect="ALLOW", reason="Require a prepared payer.",
                when=dict(field="context.conversation_provider_start.route_key", op="exists")),
           dict(id="missing-payer", effect="DENY", reason="A verified payer is required.",
                when={"not": dict(field="context.conversation_provider_start.route_key", op="exists")})]),
    expected_generation=s.get_policy(key)["draft_generation"])
s.publish(key, expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const alternate = launch("alternate", "project-start-alternate");
    expect(
      await paired("project-relay", alternate, "lost-handoff"),
    ).toMatchObject({
      response: { status: "uncertain" },
    });
    expect((await effects(profiles.alternate)).threads).toBe(0);
    const other = await paired("project-relay", alternate);
    expect(other).toMatchObject({
      response: { status: "completed", conversationId: expect.any(String) },
    });
    // Only the native worker sees the exhausted quota. The reviewed cache is unchanged.
    const blocked = join(profiles.drift.native, "blocked-allowance");
    await writeFile(blocked, "");
    const refused = launch("drift", "project-worker-refusal");
    const refusal = await paired("project-relay", refused);
    expect(refusal).toMatchObject({
      response: { status: "failed", error: { code: "quota_exhausted" } },
    });
    await rm(blocked);
    expect((await paired("project-relay", refused)).response).toEqual(
      refusal.response,
    );
    const drift = launch("drift", "project-start-drift");
    expect(
      await paired("project-relay", drift, "changed-before-retry"),
    ).toMatchObject({
      response: { status: "uncertain" },
    });
    expect(await paired("project-relay", drift)).toMatchObject({
      response: {
        status: "failed",
        error: { code: "provider_route_changed" },
      },
    });
    expect((await effects(profiles.drift)).threads).toBe(0);
    await writeFile(marker, "advance", { mode: 0o600 });
    expect(await paired("project-relay", peer, "lost-reply")).toMatchObject({
      response: { status: "uncertain" },
    });
    const missing = await paired("project-relay", inspect, "strip-status");
    expect(missing, JSON.stringify(missing)).toMatchObject({
      error: { code: "receipt_mismatch" },
    });
    const restored = await paired("project-relay", inspect);
    expect(restored).toMatchObject({
      response: { status: "completed", conversationId: expect.any(String) },
    });
    expect((await paired("project-relay", peer)).response).toEqual(
      restored.response,
    );
    expect(
      await paired("project-relay", launch("work", "project-start-work")),
    ).toMatchObject(waiting);
    expect((await effects(profiles.peer)).threads).toBe(1);
    expect((await effects(profiles.alternate)).threads).toBe(1);
    const { stdout } = await execute(paths.policyPython, [
      "-c",
      `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps(db.execute("SELECT state, execution_id FROM conversation_provider_starts WHERE operation_key LIKE 'connect-create:%' ORDER BY state").fetchall()))
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const starts = JSON.parse(stdout) as [string, string | null][];
    expect(starts.filter(([state]) => state === "unsubmitted")).toEqual([
      ["unsubmitted", null],
      ["unsubmitted", null],
    ]);
    expect(starts).toEqual(
      expect.arrayContaining([
        ["started", restored.response?.conversationId],
        ["started", other.response?.conversationId],
        ["unsubmitted", null],
      ]),
    );
  } finally {
    standalone?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

function pairedChatFixture(
  root: string,
  paths: NonNullable<ReturnType<typeof fixturePaths>>,
  {
    sentinel,
    actor,
    peerClient,
  }: Pick<
    Awaited<ReturnType<typeof startProviderFixture>>,
    "sentinel" | "actor" | "peerClient"
  >,
  offline?: NodeJS.ProcessEnv,
) {
  return async (
    action:
      | "paired-create"
      | "paired-status"
      | "paired-cleanup"
      | "chat-send"
      | "project-relay"
      | "chat-backend-resume"
      | "chat-open",
    args: Record<string, unknown> = {},
    interruption?:
      | "lost-reply"
      | "payer-changed"
      | "strip-prepare"
      | "strip-create"
      | "strip-state"
      | "strip-status"
      | "strip-resume",
    pin = false,
  ) => {
    const { stdout } = await execute(
      paths.python,
      [
        fileURLToPath(
          new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
        ),
        root,
        paths.suite,
        action,
        JSON.stringify(args),
      ],
      {
        env: {
          ...(offline ?? process.env),
          CONDUCTOR_FIXTURE_PROBE_RESUME: "1",
          SUITE_CONDUCTOR_PIN_PAIRED_CODEX_ACCESS: pin ? "1" : "0",
          SUITE_CONDUCTOR_PIN_PROJECT_CODEX_ACCESS: pin ? "1" : "0",
          CONDUCTOR_FIXTURE_STRIP_ACCESS:
            interruption === "strip-create"
              ? "create"
              : interruption === "strip-state"
                ? "state"
                : interruption === "strip-prepare"
                  ? "prepare_create"
                  : interruption === "strip-status"
                    ? "inspect_create"
                    : interruption === "strip-resume"
                      ? "resume"
                      : "",
          SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE: "1",
          SUITE_CONDUCTOR_CLI: fileURLToPath(
            new URL(
              "../packages/orchestration/conversation/dist/cli.js",
              import.meta.url,
            ),
          ),
          CONDUCTOR_STATE_DIR: join(root, "paired-conductor"),
          CONDUCTOR_SENTINEL_URL: sentinel.url,
          CONDUCTOR_SENTINEL_MODE: "enforce",
          CONDUCTOR_SENTINEL_PROJECT: project,
          CONDUCTOR_SENTINEL_ACTOR: actor,
          CONDUCTOR_SENTINEL_TOKEN: peerClient,
          ...(!offline && { CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180" }),
          CONDUCTOR_FIXTURE_DROP_COMPANION_START_REPLY:
            interruption === "lost-reply" ? "1" : "0",
          CONDUCTOR_FIXTURE_REFRESH_COMPANION_PAYER:
            interruption === "payer-changed" ? "1" : "0",
        },
      },
    );
    return JSON.parse(stdout) as {
      response?: {
        state: string;
        sessionConfirmed: boolean;
        conversationId?: string;
      };
      error?: { code: string; message: string; uncertain: boolean };
      recovery?: { sentinel?: { approval?: { id: string } } };
      remoteSessionId?: string;
      nativeSessionId?: string;
      status: string;
      ownerStatus: string;
      ownerFailure?: { code: string; provider_start: string };
      approval?: string;
      pin?: string;
      ownerPin?: string;
    };
  };
}

test("pinned paired Chat verifies the reviewed preset through lost reply recovery", {
  timeout: windows ? 360_000 : 150_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "ppc-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const fixture = await startProviderFixture(
      root,
      paths,
      cleanup,
      ["conversation.resume", "conversation.send"],
      [],
      6,
    );
    const { workspace, sentinel } = fixture;
    const paired = pairedChatFixture(root, paths, fixture);
    cleanup.unshift(async () => {
      await paired("paired-cleanup");
    });
    await execute(paths.policyPython, [
      "-c",
      `
from importlib.resources import files
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
review = json.loads(files("sentinel").joinpath("examples", "codex-workspace-review.json").read_text())
review["scope"]["id"] = sys.argv[2]
draft = s.save_draft(review)
s.publish(review["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      project,
    ]);
    const input = {
      key: randomUUID(),
      provider: "codex",
      mode: "chat",
      cwd: workspace,
      remoteProfile: "peer",
      model: "fixture-model",
      permissionMode: "workspace-write",
    };
    const waiting = await paired("paired-create", input, undefined, true);
    expect(waiting, JSON.stringify(waiting)).toMatchObject({
      status: "pending",
      ownerStatus: "prepared",
      pin: "workspace-write",
      ownerPin: "workspace-write",
      approval: expect.any(String),
      error: { code: "policy_approval_required" },
    });
    const reviewed = await fetch(
      `${sentinel.url}/v1/approvals/${waiting.approval}/review`,
      {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ resolution: "approved" }),
      },
    );
    expect(reviewed.status).toBe(200);
    const lost = await paired("paired-create", input, "lost-reply");
    expect(lost, JSON.stringify(lost)).toMatchObject({
      status: "uncertain",
      ownerStatus: "ready",
      ownerPin: "workspace-write",
      nativeSessionId: expect.any(String),
    });
    const status = { key: input.key };
    expect(await paired("paired-status", status, "strip-status")).toMatchObject(
      {
        status: "uncertain",
        remoteSessionId: null,
      },
    );
    const recovered = await paired("paired-status", status);
    expect(recovered, JSON.stringify(recovered)).toMatchObject({
      status: "completed",
      remoteSessionId: expect.any(String),
      nativeSessionId: lost.nativeSessionId,
    });
    expect(await paired("paired-create", input)).toMatchObject({
      status: "completed",
      remoteSessionId: recovered.remoteSessionId,
      nativeSessionId: lost.nativeSessionId,
    });
    await paired("paired-cleanup");
    const resumed = await paired("chat-backend-resume", {
      chatId: input.key,
      key: randomUUID(),
    });
    expect(resumed, JSON.stringify(resumed)).toMatchObject({
      remoteSessionId: expect.any(String),
      nativeSessionId: lost.nativeSessionId,
    });
    expect(resumed.remoteSessionId).not.toBe(recovered.remoteSessionId);
    const send = () =>
      paired("chat-send", {
        chatId: input.key,
        key: randomUUID(),
        text: "Check this paired turn.",
        fixtureNativeThread: true,
      });
    const permitted = await send();
    expect(permitted, JSON.stringify(permitted)).toMatchObject({
      status: "completed",
    });
    const approval = await fetch(
      `${sentinel.url}/v1/approvals/${waiting.approval}`,
      {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      },
    );
    const launch = (await approval.json()) as { redeemed_decision_id: string };
    await fixture.admin(
      "decision-grant",
      "revoke",
      project,
      launch.redeemed_decision_id,
      "--operator",
      "fixture-admin",
      "--reason",
      "End the paired Chat launch.",
    );
    const rejected = await send();
    expect(rejected, JSON.stringify(rejected)).toMatchObject({
      error: { code: "policy_denied" },
    });
    expect(
      await paired(
        "paired-create",
        { ...input, key: randomUUID(), permissionMode: "full-access" },
        undefined,
        true,
      ),
    ).toMatchObject({
      status: "failed",
      ownerStatus: "prepared",
      nativeSessionId: null,
      error: { code: "policy_denied" },
    });
    expect(
      await paired(
        "paired-create",
        { ...input, key: randomUUID(), permissionMode: "read-only" },
        "strip-prepare",
        true,
      ),
    ).toMatchObject({
      status: "failed",
      ownerStatus: "prepared",
      nativeSessionId: null,
      error: { code: "integrity" },
    });
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

async function publishContinuationReview(
  root: string,
  paths: NonNullable<ReturnType<typeof fixturePaths>>,
  example = "codex-resume-review.json",
) {
  await execute(paths.policyPython, [
    "-c",
    `
from importlib.resources import files
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
rule = json.loads(files("sentinel").joinpath("examples", sys.argv[3]).read_text())
rule["scope"]["id"] = sys.argv[2]
draft = s.save_draft(rule)
s.publish(rule["id"], expected_generation=draft["draft_generation"])
`,
    join(root, "sentinel.sqlite3"),
    project,
    example,
  ]);
}

test("writable paired Chat requires approval and recovers an incomplete companion restore receipt", {
  timeout: windows ? 300_000 : 120_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "pwr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const fixture = await startProviderFixture(
      root,
      paths,
      cleanup,
      ["conversation.resume"],
      [],
      3,
    );
    const { workspace, profiles, sentinel } = fixture;
    await publishContinuationReview(root, paths);
    const paired = pairedChatFixture(root, paths, fixture);
    cleanup.unshift(async () => {
      await paired("paired-cleanup");
    });
    const chatId = randomUUID();
    const initial = await paired(
      "paired-create",
      {
        key: chatId,
        provider: "codex",
        mode: "chat",
        cwd: workspace,
        remoteProfile: "peer",
        model: "fixture-model",
        permissionMode: "workspace-write",
      },
      undefined,
      true,
    );
    expect(initial, JSON.stringify(initial)).toMatchObject({
      status: "completed",
      remoteSessionId: expect.any(String),
      nativeSessionId: expect.any(String),
    });
    expect(
      await paired("chat-backend-resume", { chatId, key: randomUUID() }),
    ).toEqual({
      remoteSessionId: initial.remoteSessionId,
      nativeSessionId: initial.nativeSessionId,
    });
    await paired("paired-cleanup");
    const open = (fault?: "strip-resume") =>
      paired("chat-open", { chatId }, fault);
    const waiting = await open();
    expect(waiting, JSON.stringify(waiting)).toMatchObject({
      error: { code: "policy_approval_required" },
      recovery: { sentinel: { approval: { id: expect.any(String) } } },
    });
    const review = waiting.recovery?.sentinel?.approval?.id;
    expect((await open()).recovery?.sentinel?.approval?.id).toBe(review);
    const reviewed = await fetch(
      `${sentinel.url}/v1/approvals/${review}/review`,
      {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ resolution: "approved" }),
      },
    );
    expect(reviewed.status).toBe(200);
    const incomplete = await open("strip-resume");
    expect(incomplete, JSON.stringify(incomplete)).toMatchObject({
      error: { uncertain: true },
    });
    const restored = await open();
    expect(restored, JSON.stringify(restored)).toMatchObject({
      remoteSessionId: expect.any(String),
      nativeSessionId: initial.nativeSessionId,
    });
    expect(restored.remoteSessionId).not.toBe(initial.remoteSessionId);
    expect(
      (await readFile(join(profiles.peer.native, "resumes.jsonl"), "utf8"))
        .trim()
        .split("\n"),
    ).toHaveLength(1);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test.for([false, true] as const)(
  "paired Chat replacements recover lost receipts under the verified payer window (pinned=%s)",
  { timeout: windows ? 300_000 : 120_000 },
  exercisePairedRestore,
);
async function exercisePairedRestore(pinned: boolean, context: TestContext) {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "prr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const fixture = await startProviderFixture(root, paths, cleanup, [
      "conversation.resume",
    ]);
    const { workspace, marker, profiles } = fixture;
    if (pinned) await publishContinuationReview(root, paths);
    const paired = pairedChatFixture(root, paths, fixture);
    cleanup.unshift(async () => {
      await paired("paired-cleanup");
    });
    const chatId = randomUUID();
    const initial = await paired(
      "paired-create",
      {
        key: chatId,
        provider: "codex",
        mode: "chat",
        cwd: workspace,
        remoteProfile: "peer",
        model: "fixture-model",
        permissionMode: "read-only",
      },
      undefined,
      pinned,
    );
    expect(initial, JSON.stringify(initial)).toMatchObject({
      status: "completed",
      remoteSessionId: expect.any(String),
      nativeSessionId: expect.any(String),
    });
    const resume = (key: string, lost = false) =>
      paired(
        "chat-backend-resume",
        { chatId, key },
        lost ? "lost-reply" : undefined,
      );
    const ledger = async () =>
      JSON.parse(
        (
          await execute(paths.policyPython, [
            "-c",
            `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps(db.execute(
        "SELECT state,execution_id,operation_key,provider_route FROM conversation_provider_starts ORDER BY rowid"
    ).fetchall()))
`,
            join(root, "sentinel.sqlite3"),
          ])
        ).stdout,
      ) as [string, string | null, string, string][];
    expect(await resume(randomUUID())).toEqual({
      remoteSessionId: initial.remoteSessionId,
      nativeSessionId: initial.nativeSessionId,
    });
    const first = (await ledger())[0];
    assert(first);
    expect(first).toEqual([
      "started",
      initial.remoteSessionId,
      `connect-create:${chatId}`,
      expect.any(String),
    ]);
    await paired("paired-cleanup");
    const refused = randomUUID();
    expect(await resume(refused)).toMatchObject({
      error: { code: "provider_start_waiting" },
    });
    expect(await ledger()).toEqual([first]);
    await writeFile(marker, "advance");
    const payer = join(profiles.peer.native, "fixture-payer-id");
    const original = await readFile(payer, "utf8");
    await writeFile(payer, "changed-companion-payer");
    expect(await resume(refused, true)).toMatchObject({
      error: { uncertain: true },
    });
    await writeFile(payer, original);
    const refusal = (await ledger())[1];
    assert(refusal);
    expect(refusal).toEqual([
      "reserved",
      null,
      expect.stringMatching(/^suite-resume:/),
      first[3],
    ]);
    // Reopening must surface the lost refusal without launching a second replacement.
    expect(await paired("chat-open", { chatId })).toMatchObject({
      error: { code: "quota_evidence_changed" },
    });
    expect(await resume(refused)).toMatchObject({
      error: { code: "quota_evidence_changed" },
    });
    const returned = ["unsubmitted", null, refusal[2], first[3]];
    expect(await ledger()).toEqual([first, returned]);
    const accepted = randomUUID();
    expect(await resume(accepted, true)).toMatchObject({
      error: { uncertain: true },
    });
    const replacement = (await ledger())[2];
    assert(replacement);
    expect(replacement).toEqual([
      "reserved",
      null,
      expect.stringMatching(/^suite-resume:/),
      first[3],
    ]);
    const restored = await paired("chat-open", { chatId });
    expect(restored).toMatchObject({
      remoteSessionId: expect.any(String),
      nativeSessionId: initial.nativeSessionId,
    });
    expect(restored.remoteSessionId).not.toBe(initial.remoteSessionId);
    expect(await resume(accepted)).toEqual(restored);
    expect(await ledger()).toEqual([
      first,
      returned,
      ["started", replacement[2], replacement[2], first[3]],
    ]);
    expect(
      (await readFile(join(profiles.peer.native, "resumes.jsonl"), "utf8"))
        .trim()
        .split("\n"),
    ).toHaveLength(1);
    expect(await effects(profiles.peer)).toMatchObject({
      threads: 1,
      turns: 0,
    });
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
}

test("shares verified payer windows with paired Chats on the authenticated companion", {
  timeout: windows ? 360_000 : 150_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "pr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let standalone: ConversationService | undefined;
  try {
    const fixture = await startProviderFixture(root, paths, cleanup);
    const { marker, sentinel, workspace, profiles, manager } = fixture;
    const paired = pairedChatFixture(root, paths, fixture);
    cleanup.unshift(async () => {
      await paired("paired-cleanup");
    });
    standalone = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "standalone"),
      quotaMaxAge: 180,
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    });
    const direct = await standalone.start({
      operationId: "standalone-occupies-companion-payer",
      provider: "codex",
      model: "fixture-model",
      environmentId: profiles.work.environmentId,
      cwd: ".",
    });
    expect(direct.status).toBe("completed");
    const createArgs = (profile: string) => ({
      key: randomUUID(),
      provider: "codex",
      mode: "chat",
      cwd: workspace,
      remoteProfile: profile,
      model: "fixture-model",
      permissionMode: "read-only",
    });
    const peerChat = createArgs("peer");
    const differentChat = createArgs("alternate");
    expect(await paired("paired-create", peerChat)).toMatchObject({
      error: { code: "provider_start_waiting" },
      status: "pending",
      ownerStatus: "prepared",
    });
    expect(await paired("paired-status", { key: peerChat.key })).toMatchObject({
      status: "pending",
      ownerStatus: "prepared",
    });
    expect(await effects(profiles.peer)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });
    const different = await paired("paired-create", differentChat);
    expect(different).toMatchObject({
      status: "completed",
      ownerStatus: "ready",
      nativeSessionId: expect.any(String),
    });
    // Lose the refusal after the worker detects a different live payer.
    const payer = join(profiles.drift.native, "fixture-payer-id");
    const original = await readFile(payer, "utf8");
    await writeFile(payer, "different-live-payer");
    const refusedChat = createArgs("drift");
    const workerRefusal = {
      ownerStatus: "failed",
      ownerFailure: {
        code: "quota_evidence_changed",
        provider_start: "unsubmitted",
      },
    };
    expect(
      await paired("paired-create", refusedChat, "lost-reply"),
    ).toMatchObject({
      status: "uncertain",
      ...workerRefusal,
    });
    await writeFile(payer, original);
    // A lost reply must still block the same payer until status verifies the refusal.
    const driftChat = createArgs("drift");
    expect(await paired("paired-create", driftChat)).toMatchObject({
      error: { code: "provider_start_waiting" },
      status: "pending",
      ownerStatus: "prepared",
    });
    expect(
      await paired("paired-status", { key: refusedChat.key }),
    ).toMatchObject({
      status: "failed",
      ...workerRefusal,
    });
    expect(
      await paired("paired-create", driftChat, "payer-changed"),
    ).toMatchObject({
      status: "failed",
      ownerStatus: "failed",
      ownerFailure: {
        code: "provider_route_changed",
        provider_start: "unsubmitted",
      },
    });
    expect(await effects(profiles.drift)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });
    await writeFile(marker, "advance", { mode: 0o600 });
    const dropped = await paired("paired-create", peerChat, "lost-reply");
    expect(dropped).toMatchObject({
      status: "uncertain",
      ownerStatus: "ready",
      nativeSessionId: expect.any(String),
    });
    const restored = await paired("paired-status", { key: peerChat.key });
    expect(restored).toMatchObject({
      status: "completed",
      ownerStatus: "ready",
      nativeSessionId: dropped.nativeSessionId,
      remoteSessionId: expect.any(String),
    });
    expect(await paired("paired-create", peerChat)).toMatchObject({
      remoteSessionId: restored.remoteSessionId,
      nativeSessionId: restored.nativeSessionId,
    });
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    const { stdout } = await execute(paths.policyPython, [
      "-c",
      `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    db.row_factory = sqlite3.Row
    print(json.dumps([dict(row) for row in db.execute(
        "SELECT operation_key, provider_route, state, execution_id FROM conversation_provider_starts"
    )]))
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const slots = new Map(
      (
        JSON.parse(stdout) as {
          operation_key: string;
          provider_route: string;
          state: string;
          execution_id: string | null;
        }[]
      ).map((row) => [row.operation_key, row]),
    );
    expect(slots.size).toBe(5);
    const directSlot = slots.get(direct.ownerOperationId);
    expect(directSlot).toMatchObject({
      state: "started",
      provider_route: expect.any(String),
    });
    expect(slots.get(`connect-create:${peerChat.key}`)).toMatchObject({
      provider_route: directSlot?.provider_route,
      state: "started",
      execution_id: restored.remoteSessionId,
    });
    expect(slots.get(`connect-create:${differentChat.key}`)).toMatchObject({
      state: "started",
      execution_id: different.remoteSessionId,
    });
    expect(
      slots.get(`connect-create:${differentChat.key}`)?.provider_route,
    ).not.toBe(directSlot?.provider_route);
    expect(slots.get(`connect-create:${refusedChat.key}`)).toMatchObject({
      state: "unsubmitted",
      execution_id: null,
      provider_route: slots.get(`connect-create:${driftChat.key}`)
        ?.provider_route,
    });
    expect(slots.get(`connect-create:${driftChat.key}`)).toMatchObject({
      state: "unsubmitted",
      execution_id: null,
    });
  } finally {
    standalone?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test.for(["window", "no window"] as const)(
  "pinned Suite supervisor retains read-only access and delegates within its grant (%s)",
  { timeout: windows ? 300_000 : 120_000 },
  async (mode, context) => {
    const paths = fixturePaths();
    if (!paths) return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "sup-"));
    const cleanup: (() => void | Promise<void>)[] = [];
    try {
      const {
        sentinel,
        workspace,
        profiles,
        carrier,
        actor,
        peerClient,
        admin,
      } = await startProviderFixture(
        root,
        paths,
        cleanup,
        [
          "conversation.send",
          "conversation.resume",
          "supervision.create",
          "supervision.launch",
          "supervision.evaluate",
        ],
        [],
        6,
      );
      if (mode === "no window")
        await admin(
          "budget",
          "provider-starts",
          "remove",
          project,
          "--window-seconds",
          "60",
          "--reason",
          "Test a supervisor without payer windows.",
        );
      await execute(paths.policyPython, [
        "-c",
        `
from importlib.resources import files
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
review = json.loads(files("sentinel").joinpath("examples", "codex-workspace-review.json").read_text())
review["scope"]["id"] = sys.argv[2]
draft = s.save_draft(review)
s.publish(review["id"], expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        project,
      ]);
      const environment = {
        ...process.env,
        SUITE_CONDUCTOR_PIN_SUPERVISOR_CODEX_ACCESS: "1",
        SUITE_CONDUCTOR_SUPERVISOR_CODEX_MAX_BACKGROUND_AGENTS: "1",
      };
      const suite = pinChatFixture(
        paths,
        root,
        sentinel.url,
        workspace,
        carrier,
        actor,
        peerClient,
        environment,
      );
      cleanup.unshift(async () => {
        await suite("cleanup");
      });
      const create = (key: string, permissionMode: string) =>
        suite("command-create", {
          key,
          title: "Read the private workspace",
          instruction: "Inspect the report.",
          profile: "work",
          model: "fixture-model",
          permissionMode,
          watches: [],
        });
      const { monitor } = await create("pinned-panel", "read-only");
      environment.SUITE_CONDUCTOR_SUPERVISOR_CODEX_MAX_BACKGROUND_AGENTS = "0";
      environment.SUITE_CONDUCTOR_PIN_SUPERVISOR_CODEX_ACCESS = "0";
      const tick = await suite("command-tick", { monitorId: monitor.id });
      expect(tick, JSON.stringify(tick)).toMatchObject({
        monitor: {
          supervisorChatId: expect.any(String),
          permissionMode: "read-only",
        },
        supervisorPin: "read-only",
        supervisorLimit: 1,
      });
      const chatId = tick.monitor.supervisorChatId;
      const command = {
        name: "assign",
        operationId: "pin-supervisor-assign",
        objective: "Review the report.",
      };
      const result = await suite("chat-delegation", { chatId, command });
      expect(result, JSON.stringify(result)).toMatchObject({
        response: { status: "completed" },
      });
      expect(await suite("chat-delegation", { chatId, command })).toEqual(
        result,
      );
      const { stdout } = await execute(paths.policyPython, [
        "-c",
        `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps(db.execute("""SELECT worker.mode, parent.mode FROM codex_access_grants worker
        JOIN codex_access_grants parent ON worker.parent_decision_id=parent.decision_id
        WHERE worker.operation='delegation.assign'""").fetchall()))
`,
        join(root, "sentinel.sqlite3"),
      ]);
      expect(JSON.parse(stdout)).toEqual([["read-only", "read-only"]]);
      const before = await effects(profiles.work);
      environment.SUITE_CONDUCTOR_PIN_SUPERVISOR_CODEX_ACCESS = "1";
      const denied = await create("denied-panel", "full-access");
      const refused = await suite("command-tick", {
        monitorId: denied.monitor.id,
      });
      expect(refused.monitor.supervisorChatId).toBeNull();
      expect(refused.monitor.error).toContain("policy_denied");
      expect((await effects(profiles.work)).threads).toBe(before.threads);
      const review = await create("review-panel", "workspace-write");
      const target = { monitorId: review.monitor.id };
      const blocked = await suite("command-tick", target);
      const approval = blocked.activity.find(
        (item: { kind: string }) => item.kind === "policy_blocked",
      );
      expect(approval, JSON.stringify(blocked)).toMatchObject({
        approvalId: expect.any(String),
        policyDecisionId: expect.any(String),
      });
      expect((await effects(profiles.work)).threads).toBe(before.threads);
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${approval.approvalId}/review`,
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
      environment.SUITE_CONDUCTOR_PIN_SUPERVISOR_CODEX_ACCESS = "0";
      const approved = await suite("command-tick", target);
      expect(approved, JSON.stringify(approved)).toMatchObject({
        supervisorPin: "workspace-write",
        monitor: { supervisorChatId: expect.any(String) },
      });
      expect((await effects(profiles.work)).threads).toBe(before.threads + 1);
    } finally {
      await cleanIntegrationFixture(root, cleanup);
    }
  },
);

test.for(["unpinned", "read-only", "workspace-write"] as const)(
  "recovers a Suite supervision panel launch and replacement through its payer window (%s)",
  { timeout: windows ? 300_000 : 90_000 },
  exerciseSupervisorRecovery,
);

async function exerciseSupervisorRecovery(
  preset: "unpinned" | "read-only" | "workspace-write",
  context: TestContext,
) {
  const pinned = preset !== "unpinned";
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "sp-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let standalone: ConversationService | undefined;
  try {
    const {
      marker,
      admin,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
    } = await startProviderFixture(root, paths, cleanup, [
      "supervision.create",
      "supervision.launch",
      "supervision.evaluate",
      "conversation.resume",
      "conversation.send",
    ]);
    const panel = async (
      operation: "command-create" | "command-tick" | "cleanup",
      args: Record<string, unknown> = {},
      interruption?: "lost-reply" | "lost-resume" | "cancel",
    ) => {
      const { stdout } = await execute(
        paths.python,
        [
          fileURLToPath(
            new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
          ),
          root,
          paths.suite,
          operation,
          JSON.stringify(args),
        ],
        {
          env: {
            ...process.env,
            SUITE_CONDUCTOR_CHAT_ROUTE: "1",
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_STATE_DIR: join(root, "panel-conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: project,
            CONDUCTOR_SENTINEL_ACTOR: actor,
            CONDUCTOR_SENTINEL_TOKEN: peerClient,
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
            SUITE_CONDUCTOR_PIN_SUPERVISOR_CODEX_ACCESS: pinned ? "1" : "0",
            SUITE_CONDUCTOR_SUPERVISOR_CODEX_MAX_BACKGROUND_AGENTS: "0",
            CONDUCTOR_FIXTURE_DROP_SUPERVISOR_START_REPLY:
              interruption === "lost-reply" ? "1" : "0",
            CONDUCTOR_FIXTURE_DROP_SUPERVISOR_RESUME_REPLY:
              interruption === "lost-resume" ? "1" : "0",
            CONDUCTOR_FIXTURE_CANCEL_SUPERVISOR_BEFORE_HANDOFF:
              interruption === "cancel" ? "1" : "0",
          },
        },
      );
      return JSON.parse(stdout) as {
        monitor: {
          id: string;
          supervisorChatId: string | null;
          error: unknown;
        };
        supervisorPin: string | null;
        supervisorLimit: number | null;
        activity: { kind: string; approvalId?: string }[];
        launches: {
          key: string;
          chatExecutionId: string | null;
          receipt: {
            operation_id: string;
            child_operation_id: string;
            status: string;
          } | null;
        }[];
      };
    };
    cleanup.unshift(async () => {
      await panel("cleanup");
    });
    standalone = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "standalone"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
      quotaMaxAge: 180,
    });
    const occupied = await standalone.start({
      operationId: "panel-same-payer-blocker",
      provider: "codex",
      environmentId: profiles.work.environmentId,
      cwd: ".",
      model: "fixture-model",
    });
    expect(occupied.status).toBe("completed");
    if (pinned) await publishContinuationReview(root, paths);
    const { monitor } = await panel("command-create", {
      key: "payer-panel-create",
      title: "Payer-governed panel",
      instruction: "Review the native test report.",
      profile: "peer",
      model: "fixture-model",
      permissionMode: pinned ? preset : "read-only",
      watches: [],
    });
    const target = { monitorId: monitor.id };
    const waiting = await panel("command-tick", target);
    expect(waiting.monitor).toMatchObject({
      supervisorChatId: null,
      error: null,
    });
    expect(waiting.launches).toEqual([
      {
        key: expect.stringMatching(/^suite-create:/),
        chatExecutionId: null,
        receipt: null,
      },
    ]);
    expect(await effects(profiles.peer)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });
    const [original] = waiting.launches;
    if (!original)
      throw new Error("No retained supervisor launch was prepared.");
    await writeFile(marker, "advance", { mode: 0o600 });
    const dropped = await panel("command-tick", target, "lost-reply");
    expect(dropped.launches).toEqual([
      {
        key: original.key,
        chatExecutionId: null,
        receipt: expect.objectContaining({
          operation_id: original.key,
          status: "completed",
        }),
      },
    ]);
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    // Stop the accepted worker before the panel links the Chat and sends its first evaluation.
    await panel("cleanup");
    const recovered = await panel("command-tick", target);
    const receipt = dropped.launches[0]?.receipt;
    expect(recovered.monitor.supervisorChatId).toBe(
      original.key.slice("suite-create:".length),
    );
    expect(recovered.launches).toEqual([
      {
        key: original.key,
        chatExecutionId: receipt?.child_operation_id,
        receipt,
      },
    ]);
    const blocked = await panel("command-tick", target);
    if (preset === "workspace-write") {
      const reviews = blocked.activity.filter(
        (item) => item.kind === "policy_blocked" && item.approvalId,
      );
      expect(reviews, JSON.stringify(blocked)).toHaveLength(1);
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${reviews[0]?.approvalId}/review`,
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
      await panel("command-tick", target);
    }
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    const { stdout } = await execute(paths.policyPython, [
      "-c",
      `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    db.row_factory = sqlite3.Row
    print(json.dumps([dict(row) for row in db.execute(
        "SELECT operation_key, provider_route, state, execution_id FROM conversation_provider_starts ORDER BY operation_key"
    )]))
`,
      join(root, "sentinel.sqlite3"),
    ]);
    expect(JSON.parse(stdout)).toEqual([
      {
        operation_key: occupied.ownerOperationId,
        provider_route: expect.any(String),
        state: "started",
        execution_id: occupied.conversationId,
      },
      {
        operation_key: original.key,
        provider_route: expect.any(String),
        state: "started",
        execution_id: receipt?.child_operation_id,
      },
    ]);
    expect(JSON.parse(stdout)[0].provider_route).toBe(
      JSON.parse(stdout)[1].provider_route,
    );

    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "2",
      "--reason",
      "Provide a second start for the retained supervisor.",
    );
    await panel("command-tick", target, "lost-resume");
    expect((await effects(profiles.peer)).turns).toBe(0);
    const restored = await panel("command-tick", target);
    if (preset === "workspace-write") {
      const { stdout: approvals } = await execute(paths.policyPython, [
        "-c",
        `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps([[json.loads(request)["operation"], status] for request, status in
                      db.execute("SELECT request, status FROM approvals")]))
`,
        join(root, "sentinel.sqlite3"),
      ]);
      expect(JSON.parse(approvals)).toEqual([
        ["conversation.resume", "redeemed"],
      ]);
    }
    expect(restored.supervisorPin).toBe(pinned ? preset : null);
    expect(restored.supervisorLimit).toBe(0);
    expect(restored.monitor.supervisorChatId).toBe(
      recovered.monitor.supervisorChatId,
    );
    const active = await panel("command-tick", target);
    await expect
      .poll(() => effects(profiles.peer), { timeout: 5000 })
      .toEqual({ threads: 1, turns: 1, rejected: 0 });
    expect(restored.monitor.error).toBeNull();
    // This worker only records the turn. A later tick may already have
    // observed that it finished without submitting a monitor checkpoint.
    expect([null, "The supervisor finished without a checkpoint."]).toContain(
      active.monitor.error,
    );
    const { stdout: replacements } = await execute(paths.policyPython, [
      "-c",
      `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps(db.execute(
        "SELECT operation_key,state,execution_id,provider_route FROM conversation_provider_starts WHERE operation_key NOT IN (?,?)",
        tuple(sys.argv[2:]),
    ).fetchall()))
`,
      join(root, "sentinel.sqlite3"),
      occupied.ownerOperationId,
      original.key,
    ]);
    const attempts = JSON.parse(replacements);
    expect(attempts).toEqual([
      [
        expect.stringMatching(/^[0-9a-f-]{36}$/),
        "started",
        expect.any(String),
        JSON.parse(stdout)[0].provider_route,
      ],
    ]);
    expect(attempts[0][2]).not.toBe(receipt?.child_operation_id);
    expect(
      (await readFile(join(profiles.peer.native, "resumes.jsonl"), "utf8"))
        .trim()
        .split("\n"),
    ).toHaveLength(1);

    const cancelled = await panel("command-create", {
      key: "payer-panel-cancel",
      title: "Revoked panel launch",
      instruction: "Await the report.",
      profile: "alternate",
      model: "fixture-model",
      permissionMode: "read-only",
      watches: [],
    });
    const unsubmitted = await panel(
      "command-tick",
      { monitorId: cancelled.monitor.id },
      "cancel",
    );
    expect(unsubmitted.monitor.supervisorChatId).toBeNull();
    expect(
      unsubmitted.launches.find(({ key }) => key !== original.key),
    ).toMatchObject({
      chatExecutionId: null,
      receipt: {
        status: "failed",
        provider_start: "unsubmitted",
        error: { code: "authority_revoked" },
      },
    });
    expect(await effects(profiles.alternate)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });
    expect(
      await standalone.start({
        operationId: "reuse-unsubmitted-panel-payer-slot",
        provider: "codex",
        environmentId: profiles.alternate.environmentId,
        model: "fixture-model",
        cwd: ".",
      }),
    ).toMatchObject({ status: "completed" });
  } finally {
    standalone?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
}

test.for(["basic", "tools"] as const)(
  "shares standalone payer windows with the embedded Suite Chat owner with %s",
  { timeout: windows ? 180_000 : 85_000 },
  exerciseChatOwner,
);

async function exerciseChatOwner(
  mode: "basic" | "tools",
  context: TestContext,
) {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "ep-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let standalone: ConversationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
    } = await startProviderFixture(root, paths, cleanup);
    let holdConfirmation = false;
    const policyProxy = createServer((request, response) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of request) chunks.push(Buffer.from(chunk));
        if (
          holdConfirmation &&
          request.url === "/v1/conversation-provider-starts/start"
        ) {
          response.writeHead(503).end();
          return;
        }
        const body = Buffer.concat(chunks).toString();
        const upstream = await fetch(
          new URL(request.url ?? "/", sentinel.url),
          {
            method: request.method,
            headers: {
              authorization: String(request.headers.authorization),
              "content-type": "application/json",
            },
            ...(body ? { body } : {}),
          },
        );
        response.writeHead(upstream.status, {
          "content-type": "application/json",
        });
        response.end(await upstream.text());
      })().catch(() => response.destroy());
    });
    const listening = once(policyProxy, "listening");
    policyProxy.listen(0, "127.0.0.1");
    await listening;
    cleanup.unshift(async () => {
      const closed = once(policyProxy, "close");
      policyProxy.close();
      await closed;
    });
    const proxyAddress = policyProxy.address();
    if (!proxyAddress || typeof proxyAddress === "string")
      throw new Error("The embedded Chat policy proxy has no HTTP address.");
    const embedded = (
      operation: "chat-create" | "chat-create-status" | "cleanup",
      arguments_: Record<string, unknown> = {},
      loseReply = false,
    ) =>
      execute(
        paths.python,
        [
          fileURLToPath(
            new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
          ),
          root,
          paths.suite,
          operation,
          JSON.stringify(arguments_),
        ],
        {
          env: {
            ...process.env,
            SUITE_CONDUCTOR_CHAT_ROUTE: "1",
            SUITE_CONDUCTOR_CAPTURED_TOOLS: "1",
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_STATE_DIR: join(root, "embedded-conductor"),
            CONDUCTOR_SENTINEL_URL: `http://127.0.0.1:${proxyAddress.port}`,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: project,
            CONDUCTOR_SENTINEL_ACTOR: actor,
            CONDUCTOR_SENTINEL_TOKEN: peerClient,
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
            CONDUCTOR_FIXTURE_DROP_SUITE_START_REPLY: loseReply ? "1" : "0",
          },
        },
      ).then(
        ({ stdout }) =>
          JSON.parse(stdout) as {
            startup: {
              id: string;
              status: string;
              executionId: string | null;
            };
            owner: {
              operation_id: string;
              status: string;
              conversation_id: string | null;
            } | null;
          },
      );
    cleanup.unshift(async () => {
      await embedded("cleanup");
    });

    standalone = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "standalone"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
      quotaMaxAge: 180,
    });
    const native = { threads: 1, turns: 0, rejected: 0 };
    const empty = { threads: 0, turns: 0, rejected: 0 };
    const started = await standalone.start({
      operationId: "standalone-occupies-payer",
      provider: "codex",
      model: "fixture-model",
      cwd: workspace,
      environmentId: profiles.work.environmentId,
    });
    expect(started).toMatchObject({
      status: "completed",
      conversationId: expect.any(String),
    });
    expect(await effects(profiles.work)).toEqual(native);

    const same = {
      key: "embedded-same-payer",
      suiteTools: mode === "tools",
      profile: "peer",
      provider: "codex",
      model: "fixture-model",
      permissionMode: "read-only",
      cwd: workspace,
    };
    if (mode === "tools") {
      const setServerLimit = (limit: number) =>
        execute(paths.policyPython, [
          "-c",
          `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
name = "fixture-provider-start-conversation-start"
current = s.get_policy(name)
document = current["draft"]
document["rules"] = [document["rules"][0], dict(
    id="limit-chat-tools", effect="DENY", reason="Only admit the approved Suite tool selection.",
    guard=dict(field="context.source", op="eq", value="suite_chat"),
    when={"not": {"all": [
        dict(field="context.mcp_startup.selection_digest", op="exists"),
        dict(field="context.mcp_startup.resource_digest", op="exists"),
        dict(field="context.mcp_startup.suite_tool_capture_digest", op="exists"),
        dict(field="context.mcp_startup.server_count", op="lte", value=int(sys.argv[2])),
        dict(field="context.mcp_startup.required_count", op="eq", value=1),
    ]}},
)]
draft = s.save_draft(document, expected_generation=current["draft_generation"])
s.publish(name, expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
          String(limit),
        ]);
      await setServerLimit(0);
      expect(
        await embedded("chat-create", {
          ...same,
          key: "tools-forbidden",
          profile: "drift",
        }),
      ).toMatchObject({
        error: { code: "policy_denied" },
        owner: null,
      });
      expect(await effects(profiles.drift)).toEqual(empty);
      await setServerLimit(1);
      const store = join(root, "managed-mcp");
      await execute(paths.python, [
        "-c",
        `import sys
from pathlib import Path
from mcp_manager import Manager
Manager(home=Path(sys.argv[1])).ensure_registered("example", {"command": sys.executable, "args": ["-V"]},
    server_id="fixture", publisher_revision=1)`,
        store,
      ]);
      const extra = {
        required: false,
        target: {
          kind: "managed",
          store,
          publisher_id: "example",
          server_id: "fixture",
        },
      };
      for (const suiteTools of [false, true]) {
        const denied = await embedded("chat-create", {
          ...same,
          key: `extra-server-${suiteTools}`,
          profile: "drift",
          suiteTools,
          resources: { mcp: { add: [extra] } },
        });
        expect(denied, JSON.stringify(denied)).toMatchObject({
          error: { code: "policy_denied" },
          owner: null,
        });
      }
      expect(await effects(profiles.drift)).toEqual(empty);
    }
    const waiting = {
      error: { code: "provider_start_waiting" },
      startup: {
        id: `suite-create:${same.key}`,
        status: "pending",
        executionId: null,
      },
      owner: null,
    };
    expect(await embedded("chat-create", same)).toMatchObject(waiting);
    expect(
      await embedded("chat-create-status", { key: same.key }),
    ).toMatchObject({
      response: { state: "creating", sessionConfirmed: false },
      startup: waiting.startup,
      owner: null,
    });
    expect(await embedded("chat-create", same)).toMatchObject(waiting);
    expect(await effects(profiles.peer)).toEqual(empty);

    const different = {
      ...same,
      key: "embedded-other-payer",
      profile: "alternate",
    };
    expect(await embedded("chat-create", different, true)).toMatchObject({
      error: { code: "host_unavailable" },
      startup: {
        id: `suite-create:${different.key}`,
        status: "pending",
        executionId: null,
      },
      owner: {
        operation_id: `suite-create:${different.key}`,
        status: "completed",
        conversation_id: expect.any(String),
      },
    });
    expect(await effects(profiles.alternate)).toEqual(native);
    expect(
      await standalone.start({
        operationId: "standalone-after-embedded-lost-reply",
        provider: "codex",
        model: "fixture-model",
        cwd: workspace,
        environmentId: profiles.alternate.environmentId,
      }),
    ).toMatchObject({
      status: "pending",
      error: { code: "provider_start_waiting" },
    });
    expect(
      await embedded("chat-create-status", { key: different.key }),
    ).toMatchObject({
      response: { state: "created", sessionConfirmed: true },
      startup: {
        id: `suite-create:${different.key}`,
        status: "completed",
        executionId: expect.any(String),
      },
      owner: {
        operation_id: `suite-create:${different.key}`,
        status: "completed",
      },
    });
    expect(await effects(profiles.alternate)).toEqual(native);
    expect(await effects(profiles.peer)).toEqual(empty);

    await writeFile(marker, "advance", { mode: 0o600 });
    holdConfirmation = true;
    const resumed = await embedded("chat-create", same);
    expect(resumed).toMatchObject({
      startup: {
        ...waiting.startup,
        status: "completed",
        executionId: expect.any(String),
      },
      owner: {
        operation_id: waiting.startup.id,
        status: "completed",
        conversation_id: resumed.startup.executionId,
      },
    });
    expect(
      await standalone.start({
        operationId: "standalone-while-embedded-confirmation-is-unavailable",
        provider: "codex",
        model: "fixture-model",
        cwd: workspace,
        environmentId: profiles.work.environmentId,
      }),
    ).toMatchObject({
      status: "pending",
      error: { code: "provider_start_waiting" },
    });
    holdConfirmation = false;
    expect(await embedded("chat-create", same)).toMatchObject({
      startup: resumed.startup,
      owner: resumed.owner,
    });
    expect(await effects(profiles.peer)).toEqual(native);
    expect(await effects(profiles.work)).toEqual(native);
    expect(await effects(profiles.alternate)).toEqual(native);

    const { stdout } = await execute(paths.policyPython, [
      "-c",
      `
import json
import sqlite3
import sys

with sqlite3.connect(sys.argv[1]) as db:
    db.row_factory = sqlite3.Row
    print(json.dumps([dict(row) for row in db.execute("""
        SELECT operation_key, actor_id, provider_route, state, execution_id
          FROM conversation_provider_starts
    """)]))
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const slots = JSON.parse(stdout) as {
      operation_key: string;
      actor_id: string;
      provider_route: string;
      state: string;
      execution_id: string;
    }[];
    expect(slots).toHaveLength(3);
    const soloSlot = slots.find(
      (slot) => slot.operation_key === started.ownerOperationId,
    );
    const embeddedSlot = slots.find(
      (slot) => slot.operation_key === waiting.startup.id,
    );
    const differentSlot = slots.find(
      (slot) => slot.operation_key === `suite-create:${different.key}`,
    );
    expect(soloSlot).toMatchObject({
      state: "started",
      execution_id: started.conversationId,
    });
    expect(embeddedSlot).toMatchObject({
      actor_id: actor,
      state: "started",
      execution_id: resumed.startup.executionId,
      provider_route: soloSlot?.provider_route,
    });
    expect(differentSlot).toMatchObject({
      actor_id: actor,
      state: "started",
    });
    expect(differentSlot?.provider_route).not.toBe(soloSlot?.provider_route);
  } finally {
    standalone?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
}

test("supervised native starts keep the payer wait and reconcile revoked launches without a turn", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "sv-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let direct: ConversationService | undefined;
  let supervision: SupervisionService | undefined;
  let conversations: ConversationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
    } = await startProviderFixture(root, paths, cleanup, [
      "conversation.send",
      "supervision.create",
      "supervision.launch",
      "supervision.evaluate",
      "supervision.pause",
    ]);
    const supervisedCalls = new Map<string, string[]>();
    let lostOwnerKey: string | undefined;
    let revealLost = false;
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "start")
          return async (input: Parameters<ManagerHost["start"]>[0]) => {
            expect(input.expectedStartRoute).toMatchObject({
              operation_id: input.operationId,
              environment_id: input.environmentId,
            });
            const calls = supervisedCalls.get(input.environmentId) ?? [];
            calls.push(input.operationId);
            supervisedCalls.set(input.environmentId, calls);
            const receipt = await target.start(input);
            if (input.environmentId === profiles.drift.environmentId) {
              expect(receipt.status).toBe("completed");
              lostOwnerKey = input.operationId;
              throw new ManagerHostError(
                "host_unavailable",
                "The supervisor's accepted launch reply was lost.",
                true,
              );
            }
            return receipt;
          };
        if (name === "lookup")
          return (...input: Parameters<ManagerHost["lookup"]>) => {
            if (input[0] === lostOwnerKey && !revealLost)
              throw new ManagerHostError(
                "host_unavailable",
                "The supervisor's owner receipt is temporarily unavailable.",
                true,
              );
            return target.lookup(...input);
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const startStates = async () => {
      const { stdout } = await execute(paths.policyPython, [
        "-c",
        `
import json
import sqlite3
import sys

with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps(dict(db.execute("SELECT operation_key, state FROM conversation_provider_starts"))))
`,
        join(root, "sentinel.sqlite3"),
      ]);
      return JSON.parse(stdout) as Record<string, string>;
    };
    const peerPolicy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor,
      token: peerClient,
    });
    let revokeBeforeHandoff: (() => Promise<void>) | undefined;
    let reservedWithoutHandoff: string | undefined;
    const conversationPolicy = new Proxy(peerPolicy, {
      get(target, name) {
        if (name === "reserveConversationProviderStart")
          return async (
            input: Parameters<
              SentinelPolicy["reserveConversationProviderStart"]
            >[0],
          ) => {
            const reservation =
              await target.reserveConversationProviderStart(input);
            if (reservation?.state === "reserved" && revokeBeforeHandoff) {
              const revoke = revokeBeforeHandoff;
              revokeBeforeHandoff = undefined;
              reservedWithoutHandoff = input.key;
              await revoke();
            }
            return reservation;
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const directory = join(root, "supervision");
    const open = async () => {
      const runtime = await ConversationService.open({
        owner,
        workspace,
        stateDirectory: directory,
        policy: conversationPolicy,
        quotaMaxAge: 180,
      });
      const monitors = new SupervisionService({
        directory,
        scope: "fixture-supervision",
        conversations: runtime,
        policy: peerPolicy,
      });
      return { conversations: runtime, supervision: monitors };
    };
    ({ conversations, supervision } = await open());
    direct = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "direct"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
      quotaMaxAge: 180,
    });
    const launch = (profile: Environment) => ({
      provider: "codex" as const,
      environmentId: profile.environmentId,
      cwd: workspace,
      model: "fixture-model",
    });
    expect(
      await direct.start({
        ...launch(profiles.work),
        operationId: "occupies-supervisor-payer",
      }),
    ).toMatchObject({
      status: "completed",
    });
    const supervised = (name: string, profile: Environment) => ({
      key: name,
      mandate: {
        title: name,
        instruction: "Evaluate the retained offline observations.",
        evaluateOnCreate: true,
        supervisor: { launch: launch(profile) },
      },
    });
    const keep = (
      await supervision.create(supervised("keep-waiting", profiles.peer))
    ).monitor;
    const stale = (
      await supervision.create(
        supervised("revoke-while-waiting", profiles.peer),
      )
    ).monitor;
    const key = (monitor: typeof keep) =>
      `supervision:${hash([monitor.id, "launch", String(monitor.generation)])}`;
    const pause = (service: SupervisionService, id: string) =>
      service.applyOperatorControl({
        name: "pause",
        key: `pause-${id}`,
        monitorId: id,
      });
    await supervision.tick();
    const empty = { threads: 0, turns: 0, rejected: 0 };
    for (const monitor of [keep, stale]) {
      expect(supervision.inspect(monitor.id)).toMatchObject({
        evaluation: { phase: "launching" },
      });
    }
    expect(await effects(profiles.peer)).toEqual(empty);
    const pending = await conversations.inspectOperation(key(keep));
    expect(pending).toMatchObject({
      ownerAttemptId: null,
      conversationId: null,
    });
    expect(() =>
      conversations?.start({
        ...launch(profiles.peer),
        operationId: key(keep),
      }),
    ).toThrow(expect.objectContaining({ code: "authority_required" }));
    await pause(supervision, stale.id);
    supervision.close();
    conversations.close();
    ({ conversations, supervision } = await open());
    expect(await effects(profiles.peer)).toEqual(empty);

    await writeFile(marker, "advance", { mode: 0o600 });
    await supervision.tick();
    expect(await conversations.inspectOperation(key(keep))).toMatchObject({
      status: "completed",
      ownerOperationId: pending.ownerOperationId,
      conversationId: expect.any(String),
    });
    expect(supervision.inspect(stale.id)).toMatchObject({
      monitor: { state: "paused", supervisorId: null },
      evaluation: null,
    });
    expect(supervisedCalls.get(profiles.peer.environmentId)).toEqual([
      pending.ownerOperationId,
    ]);
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 1,
      rejected: 0,
    });

    const lost = (
      await supervision.create(supervised("lost-then-revoked", profiles.drift))
    ).monitor;
    await supervision.tick();
    expect(lostOwnerKey).toEqual(expect.any(String));
    expect(await effects(profiles.drift)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    await pause(supervision, lost.id);
    await supervision.tick();
    expect(supervision.inspect(lost.id)).toMatchObject({
      monitor: { state: "paused", supervisorId: null },
      evaluation: null,
    });
    supervision.close();
    conversations.close();
    revealLost = true;
    ({ conversations, supervision } = await open());
    await supervision.tick();
    expect((await startStates())[lostOwnerKey as string]).toBe("started");
    expect(await conversations.inspectOperation(key(lost))).toMatchObject({
      status: "completed",
      ownerOperationId: lostOwnerKey,
      conversationId: expect.any(String),
    });
    expect(await effects(profiles.drift)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });

    const beforeHandoff = (
      await supervision.create(
        supervised("revoke-after-reserve", profiles.alternate),
      )
    ).monitor;
    const currentSupervisor = supervision;
    revokeBeforeHandoff = async () => {
      await pause(currentSupervisor, beforeHandoff.id);
    };
    await supervision.tick();
    expect(reservedWithoutHandoff).toEqual(expect.any(String));
    expect(supervision.inspect(beforeHandoff.id)).toMatchObject({
      monitor: { state: "paused", supervisorId: null },
      evaluation: null,
    });
    expect(
      supervisedCalls.get(profiles.alternate.environmentId),
    ).toBeUndefined();
    expect(await effects(profiles.alternate)).toEqual(empty);
    if (!reservedWithoutHandoff)
      throw new Error("Expected a revoked reservation.");
    expect(
      (await manager.lookup(reservedWithoutHandoff)).operation,
    ).toMatchObject({
      operation_id: reservedWithoutHandoff,
      status: "failed",
      error: { code: "authority_revoked" },
      provider_start: "unsubmitted",
    });

    const states = await startStates();
    expect(states[pending.ownerOperationId]).toBe("started");
    expect(states[lostOwnerKey as string]).toBe("started");
    expect(states[reservedWithoutHandoff]).toBe("unsubmitted");
    expect(
      await direct.start({
        ...launch(profiles.alternate),
        operationId: "direct-after-revoked-supervisor",
      }),
    ).toMatchObject({
      status: "completed",
      conversationId: expect.any(String),
    });
    expect(await effects(profiles.alternate)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
  } finally {
    supervision?.close();
    conversations?.close();
    direct?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("retains independent batch member reviews across waves and bridge restarts", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "br-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let service: ConversationService | undefined;
  try {
    const { sentinel, workspace, profiles, manager, actor, peerClient } =
      await startProviderFixture(root, paths, cleanup, [], [], 3);
    await execute(paths.policyPython, [
      "-c",
      `
from sentinel import Sentinel
from importlib.resources import files
import json,sys
s=Sentinel(sys.argv[1])
batch=json.loads(files("sentinel").joinpath("examples/conversation-batch-review.json").read_text())
batch["scope"]["id"]="fixture-project"
draft=s.save_draft(batch)
s.publish(batch["id"],expected_generation=draft["draft_generation"])
policy=dict(schema_version=1,id="review-profiles",scope=dict(type="project",id="fixture-project"),
    operation="conversation.start",rules=[dict(id="review",effect="REQUIRE_APPROVAL",independent_reviewer=True,
    reason="Review each selected profile.",when=dict(field="context.environment_id",op="in",value=sys.argv[2:]))])
draft=s.save_draft(policy)
s.publish(policy["id"],expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      profiles.peer.environmentId,
      profiles.alternate.environmentId,
    ]);
    const open = (identity = "fixture-actor", token = sentinel.client) =>
      ConversationService.open({
        owner: manager,
        workspace,
        stateDirectory: join(root, "batch"),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: identity,
          token,
        }),
        quotaMaxAge: 180,
      });
    const targets = [profiles.work, profiles.peer, profiles.alternate];
    const counts = () =>
      Promise.all(targets.map(async (p) => (await effects(p)).threads));
    const request = {
      operationId: "reviewed-batch",
      concurrency: 2,
      launches: [...targets, profiles.peer].map((p) => ({
        mode: "conversation" as const,
        provider: "codex" as const,
        model: "fixture-model",
        cwd: workspace,
        environmentId: p.environmentId,
      })),
    };
    const resolveReview = async (
      id: string | undefined,
      resolution: "approved" | "rejected",
    ) => {
      if (!id) throw new Error("Expected a pending member approval");
      expect(
        (
          await fetch(`${sentinel.url}/v1/approvals/${id}/review`, {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.operator}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution }),
          })
        ).status,
      ).toBe(200);
    };
    service = await open();
    const held = await service.startParallel(request).catch((error) => error);
    expect(held).toMatchObject({
      code: "policy_approval_required",
      decision: { approval_id: expect.any(String) },
    });
    const batchReview = held.decision.approval_id;
    const record = await (
      await fetch(`${sentinel.url}/v1/approvals/${batchReview}`, {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      })
    ).json();
    expect(record).toHaveProperty("request.context", {
      count: 4,
      concurrency: 2,
    });
    expect(await counts()).toEqual([0, 0, 0]);
    service.close();
    service = await open();
    await expect(service.startParallel(request)).rejects.toMatchObject({
      decision: { approval_id: batchReview },
    });
    await resolveReview(batchReview, "approved");
    await expect(
      service.startParallel({
        ...request,
        launches: [...request.launches].reverse(),
      }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    const first = await service.startParallel(request);
    const waiting = {
      status: "pending",
      error: { code: "policy_approval_required" },
      approvalId: expect.any(String),
      ownerOperationId: null,
    };
    expect(first.batch.status).toBe("pending");
    expect(first.members).toMatchObject([{ status: "completed" }, waiting]);
    expect(await counts()).toEqual([1, 0, 0]);
    service.close();
    service = await open(actor, peerClient);
    await expect(service.startParallel(request)).rejects.toMatchObject({
      code: "authority_changed",
    });
    service.close();
    service = await open();
    expect(await service.startParallel(request)).toEqual(first);
    await resolveReview(first.members[1]?.approvalId, "approved");
    const setLimit = (maximum: number) =>
      execute(paths.policyPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
rule=dict(id="limit",effect="DENY",reason="Apply the current project limit.",
    when=dict(field="context.count",op="gt",value=int(sys.argv[2])))
policy=dict(schema_version=1,id="project-batch-cap",scope=dict(type="project",id="fixture-project"),
    operation="conversation.batch",rules=[rule])
draft=s.save_draft(policy,expected_generation=int(sys.argv[3]))
s.publish(policy["id"],expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        String(maximum),
        maximum === 3 ? "0" : "1",
      ]);
    await setLimit(3);
    await expect(service.startParallel(request)).rejects.toMatchObject({
      code: "policy_denied",
    });
    expect(await counts()).toEqual([1, 0, 0]);
    await setLimit(4);
    const second = await service.startParallel(request);
    expect(second.members).toMatchObject([
      first.members[0],
      { status: "completed" },
      waiting,
      waiting,
    ]);
    expect(second.members[2]?.approvalId).not.toBe(
      second.members[3]?.approvalId,
    );
    expect(await counts()).toEqual([1, 1, 0]);
    await resolveReview(second.members[2]?.approvalId, "approved");
    await resolveReview(second.members[3]?.approvalId, "rejected");
    service.close();
    service = await open();
    const result = await service.startParallel(request);
    expect(result.batch.status).toBe("completed");
    expect(result.members).toMatchObject([
      ...second.members.slice(0, 2),
      { status: "completed" },
      {
        status: "failed",
        error: { code: "policy_denied" },
        policyDecisionId: expect.any(String),
      },
    ]);
    expect(result.members.map((m) => m.operationId)).toEqual(
      first.batch.memberOperationIds,
    );
    expect(await service.startParallel(request)).toEqual(result);
    expect(await counts()).toEqual([1, 1, 1]);
  } finally {
    service?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test.for(["confirmed", "lost reply"] as const)(
  "withdraws a refused batch member after a payer wait (%s)",
  {
    timeout: windows ? 180_000 : 85_000,
  },
  async (outcome, context) => {
    const paths = fixturePaths();
    if (!paths) return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "bw-"));
    const cleanup: (() => void | Promise<void>)[] = [];
    let service: ConversationService | undefined;
    try {
      const { sentinel, workspace, profiles, manager, marker } =
        await startProviderFixture(root, paths, cleanup);
      const policy = new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      });
      const open = () =>
        ConversationService.open({
          owner: manager,
          workspace,
          stateDirectory: join(root, "batch"),
          policy,
          quotaMaxAge: 180,
        });
      const targets = [profiles.work, profiles.peer, profiles.alternate];
      const counts = () =>
        Promise.all(targets.map(async (p) => (await effects(p)).threads));
      const request = {
        operationId: "withdraw-waiter",
        concurrency: 1,
        launches: targets.map((p) => ({
          mode: "conversation" as const,
          provider: "codex" as const,
          model: "fixture-model",
          cwd: workspace,
          environmentId: p.environmentId,
        })),
      };
      service = await open();
      const first = await service.startParallel(request);
      expect(first.members).toMatchObject([
        { status: "completed" },
        { status: "pending", error: { code: "provider_start_waiting" } },
      ]);
      service.close();
      expect(await counts()).toEqual([1, 0, 0]);
      const blockProfile = (profile: string, generation: number) =>
        execute(paths.policyPython, [
          "-c",
          `
from sentinel import Sentinel
import sys
s=Sentinel(sys.argv[1])
block=dict(schema_version=1,id="block-waiter",scope=dict(type="project",id="fixture-project"),
    operation="conversation.start",rules=[dict(id="deny",effect="DENY",reason="The waiting profile is unavailable.",
        when=dict(field="context.environment_id",op="eq",value=sys.argv[2]))])
draft=s.save_draft(block,expected_generation=int(sys.argv[3]))
s.publish(block["id"],expected_generation=draft["draft_generation"])
`,
          join(root, "sentinel.sqlite3"),
          profile,
          String(generation),
        ]);
      await blockProfile(profiles.peer.environmentId, 0);
      await writeFile(marker, "advance", { mode: 0o600 });
      service = await open();
      let denial: string | undefined;
      if (outcome === "lost reply") {
        const withdraw = policy.withdrawConversationProviderStart.bind(policy);
        vi.spyOn(
          policy,
          "withdrawConversationProviderStart",
        ).mockImplementationOnce(async (input) => {
          denial = (await withdraw(input))?.denial_id;
          throw new SentinelPolicyError(
            "policy_unavailable",
            "Lost the withdrawal reply.",
          );
        });
        await expect(service.startParallel(request)).rejects.toMatchObject({
          code: "policy_unavailable",
        });
        expect(denial).toEqual(expect.any(String));
        expect(await counts()).toEqual([1, 0, 0]);
        service.close();
        // Even if the policy permits this profile again, the original key is closed.
        await blockProfile("unused", 1);
        service = await open();
      }
      const result = await service.startParallel(request);
      if (denial) expect(result.members[1]?.policyDecisionId).toBe(denial);
      expect(result.batch.status).toBe("completed");
      expect(result.members).toMatchObject([
        first.members[0],
        {
          operationId: first.members[1]?.operationId,
          ownerOperationId: first.members[1]?.ownerOperationId,
          status: "failed",
          error: { code: "policy_denied" },
          policyDecisionId: expect.any(String),
        },
        { status: "completed" },
      ]);
      expect(result.members[1]?.policyDecisionId).not.toBe(
        first.members[1]?.policyDecisionId,
      );
      service.close();
      service = await open();
      const verify = vi.spyOn(policy, "verifyDecisionPrincipal");
      expect(await service.startParallel(request)).toEqual(result);
      expect(verify).toHaveBeenCalledWith(
        first.members[1]?.policyDecisionId,
        expect.objectContaining({ operation: "conversation.start" }),
      );
      expect(verify).not.toHaveBeenCalledWith(
        result.members[1]?.policyDecisionId,
        expect.anything(),
      );
      expect(await counts()).toEqual([1, 0, 1]);
    } finally {
      service?.close();
      await cleanIntegrationFixture(root, cleanup);
    }
  },
);

test("reports a denied Codex batch member without losing accepted launches across restart", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "bd-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let service: ConversationService | undefined;
  try {
    const { sentinel, workspace, profiles, manager } =
      await startProviderFixture(root, paths, cleanup, [], [], 3);
    await execute(paths.policyPython, [
      "-c",
      `
from importlib.resources import files
from sentinel import Sentinel
import json,sys
s=Sentinel(sys.argv[1])
batch=json.loads(files("sentinel").joinpath("examples/conversation-batch.json").read_text())
batch["scope"]["id"]="fixture-project"
block=dict(schema_version=1,id="block-peer",scope=batch["scope"],operation="conversation.start",
    rules=[dict(id="deny",effect="DENY",reason="The peer profile is unavailable.",
        when=dict(field="context.environment_id",op="eq",value=sys.argv[2]))])
for policy in (batch,block):
    draft=s.save_draft(policy)
    s.publish(policy["id"],expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      profiles.peer.environmentId,
    ]);
    const open = () =>
      ConversationService.open({
        owner: manager,
        workspace,
        stateDirectory: join(root, "batch"),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: "fixture-actor",
          token: sentinel.client,
        }),
        quotaMaxAge: 180,
      });
    service = await open();
    const targets = [profiles.work, profiles.peer, profiles.alternate];
    const counts = () =>
      Promise.all(targets.map(async (p) => (await effects(p)).threads));
    const launches = targets.map((p) => ({
      mode: "conversation" as const,
      provider: "codex" as const,
      model: "fixture-model",
      cwd: workspace,
      environmentId: p.environmentId,
    }));
    const request = { operationId: "partial-batch", concurrency: 2, launches };
    for (const invalid of [
      { concurrency: 3 },
      { launches: [...launches, ...launches] },
    ]) {
      await expect(
        service.startParallel({ ...request, ...invalid }),
      ).rejects.toMatchObject({ code: "policy_denied" });
    }
    expect(await counts()).toEqual([0, 0, 0]);
    const result = await service.startParallel(request);
    expect(result.batch.status).toBe("completed");
    expect(result.members).toMatchObject([
      { status: "completed", conversationId: expect.any(String) },
      {
        status: "failed",
        error: { code: "policy_denied" },
        policyDecisionId: expect.any(String),
      },
      { status: "completed", conversationId: expect.any(String) },
    ]);
    expect(result.members.map((m) => m.operationId)).toEqual(
      result.batch.memberOperationIds,
    );
    expect(await counts()).toEqual([1, 0, 1]);
    service.close();
    service = await open();
    expect(await service.startParallel(request)).toEqual(result);
    expect(await counts()).toEqual([1, 0, 1]);
  } finally {
    service?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("shares a provider pool between separate verified payer routes and recovers the waiting launch", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "pw-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const {
      marker,
      sentinel,
      workspace,
      profiles,
      manager,
      admin,
      actor,
      peerClient,
    } = await startProviderFixture(root, paths, cleanup);
    const open = async (identity: string, token: string) => {
      const service = await ConversationService.open({
        owner: manager,
        workspace,
        stateDirectory: join(root, identity),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: identity,
          token,
        }),
        quotaMaxAge: 180,
      });
      cleanup.unshift(() => service.close());
      return service;
    };
    const launch = (profile: Environment, operationId: string) => ({
      provider: "codex" as const,
      model: "fixture-model",
      cwd: workspace,
      environmentId: profile.environmentId,
      operationId,
    });
    const first = launch(profiles.work, "first");
    const second = launch(profiles.alternate, "second");
    const routes = await Promise.all(
      [first, second].map(
        async (input) =>
          (
            await manager.prepareConversationStartRoute({
              ...input,
              operationId: `inspect-${input.operationId}`,
              maxAge: 180,
            })
          ).route_key,
      ),
    );
    expect(new Set(routes).size).toBe(2);
    await admin(
      "budget",
      "provider-pool-starts",
      "set",
      project,
      "--pool",
      "account",
      "--window-seconds",
      "60",
      "--max-starts",
      "1",
      ...routes.flatMap((route) => ["--route", route]),
      "--reason",
      "Shared account allowance.",
    );
    await admin(
      "budget",
      "provider-starts",
      "remove",
      project,
      "--window-seconds",
      "60",
      "--reason",
      "Use the shared pool alone.",
    );
    const owner = await open("fixture-actor", sentinel.client);
    expect(await owner.start(first)).toMatchObject({ status: "completed" });
    const peer = await open(actor, peerClient);
    const waiting = {
      error: {
        code: "provider_start_waiting",
        message: expect.stringContaining("shared provider pool"),
      },
    };
    expect(await peer.start(second)).toMatchObject(waiting);
    expect((await effects(profiles.alternate)).threads).toBe(0);
    peer.close();
    const recovered = await open(actor, peerClient);
    expect(await recovered.start(second)).toMatchObject(waiting);
    expect((await effects(profiles.alternate)).threads).toBe(0);
    await writeFile(marker, "advance", { mode: 0o600 });
    const result = await recovered.start(second);
    expect(result).toMatchObject({ status: "completed" });
    expect(await recovered.start(second)).toEqual(result);
    expect((await effects(profiles.work)).threads).toBe(1);
    expect((await effects(profiles.alternate)).threads).toBe(1);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("limits a provider actor across paying accounts and recovers a waiting batch after restart", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "aw-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const {
      marker,
      sentinel,
      workspace,
      profiles,
      manager,
      admin,
      actor,
      peerClient,
    } = await startProviderFixture(root, paths, cleanup);
    await admin(
      "budget",
      "provider-starts",
      "remove",
      project,
      "--window-seconds",
      "60",
      "--reason",
      "Only the actor window requires provider admission.",
    );
    await admin(
      "budget",
      "provider-actor-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "1",
      "--reason",
      "Limit one actor across both payer routes.",
    );
    const usage = async (identity: string) => {
      const response = await fetch(
        `${sentinel.url}/v1/provider-actor-start-usage?actor=${encodeURIComponent(identity)}`,
        {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        },
      );
      expect(response.ok).toBe(true);
      return response.json();
    };
    const open = async (
      identity = "fixture-actor",
      token = sentinel.client,
    ) => {
      const service = await ConversationService.open({
        owner: manager,
        workspace,
        stateDirectory: join(root, identity),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: identity,
          token,
        }),
        quotaMaxAge: 180,
      });
      cleanup.unshift(() => service.close());
      return service;
    };
    const launch = (profile: Environment) => ({
      mode: "conversation" as const,
      provider: "codex" as const,
      model: "fixture-model",
      cwd: workspace,
      environmentId: profile.environmentId,
    });
    const request = {
      operationId: "actor-batch",
      concurrency: 2,
      launches: [launch(profiles.work), launch(profiles.alternate)],
    };
    const counts = async () =>
      (await effects(profiles.work)).threads +
      (await effects(profiles.alternate)).threads;
    const first = await open();
    const held = await first.startParallel(request);
    expect(held.batch.status).toBe("pending");
    expect(held.members.map(({ status }) => status).sort()).toEqual([
      "completed",
      "pending",
    ]);
    expect(
      held.members.find(({ status }) => status === "pending")?.error,
    ).toMatchObject({
      code: "provider_start_waiting",
      message: expect.stringContaining("across paying accounts"),
    });
    expect(await counts()).toBe(1);
    expect(await usage("fixture-actor")).toMatchObject({
      remaining: 0,
      windows: [{ started: 1, reserved: 0 }],
    });
    first.close();
    const peer = await open(actor, peerClient);
    expect(
      await peer.start({
        operationId: "peer-start",
        provider: "codex",
        model: "fixture-model",
        cwd: workspace,
        environmentId: profiles.peer.environmentId,
      }),
    ).toMatchObject({ status: "completed" });
    expect((await effects(profiles.peer)).threads).toBe(1);
    const reopened = await open();
    expect((await reopened.startParallel(request)).batch).toEqual(held.batch);
    expect(await counts()).toBe(1);
    await writeFile(marker, "advance", { mode: 0o600 });
    const complete = await reopened.startParallel(request);
    expect(complete.batch).toMatchObject({
      status: "completed",
      memberOperationIds: held.batch.memberOperationIds,
    });
    expect(await reopened.startParallel(request)).toEqual(complete);
    expect((await effects(profiles.work)).threads).toBe(1);
    expect((await effects(profiles.alternate)).threads).toBe(1);
    expect(await usage("fixture-actor")).toMatchObject({
      remaining: 0,
      windows: [{ started: 1, reserved: 0 }],
    });
    expect(await usage(actor)).toMatchObject({ remaining: 1 });
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("admits standalone Codex batch members by verified payer across waves and retries", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "bp-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let batchService: ConversationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
      admin,
    } = await startProviderFixture(root, paths, cleanup);
    const starts: string[] = [];
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "start")
          return (input: Parameters<ManagerHost["start"]>[0]) => {
            expect(input.concurrent).toBe(true);
            expect(input.expectedStartRoute).toMatchObject({
              operation_id: input.operationId,
              environment_id: input.environmentId,
            });
            starts.push(input.operationId);
            return target.start(input);
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const openBatch = (
      identity = "fixture-actor",
      token = sentinel.client,
      journal = "batch",
    ) =>
      ConversationService.open({
        owner,
        workspace,
        stateDirectory: join(root, journal),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: identity,
          token,
        }),
        quotaMaxAge: 180,
      });
    batchService = await openBatch();
    const launch = (environment: Environment) => ({
      mode: "conversation" as const,
      provider: "codex" as const,
      model: "fixture-model",
      cwd: workspace,
      environmentId: environment.environmentId,
    });
    const request = {
      operationId: "concurrent-payer-batch",
      concurrency: 2,
      launches: [
        launch(profiles.work),
        launch(profiles.peer),
        launch(profiles.alternate),
      ],
    };

    const first = await batchService.startParallel(request);
    expect(first.batch.status).toBe("pending");
    expect(first.members).toHaveLength(2);
    const accepted = first.members.find(
      (member) => member.status === "completed",
    );
    const waiting = first.members.find((member) => member.status === "pending");
    expect(accepted?.conversationId).toEqual(expect.any(String));
    expect(waiting).toMatchObject({
      error: { code: "provider_start_waiting" },
    });
    expect(first.batch.memberOperationIds?.slice(0, 2)).toEqual(
      first.members.map(({ operationId }) => operationId),
    );
    const counts = async () =>
      Promise.all(
        [profiles.work, profiles.peer, profiles.alternate].map(
          async (profile) => (await effects(profile)).threads,
        ),
      );
    const [work, peer, alternate] = await counts();
    assert(work !== undefined && peer !== undefined);
    expect(work + peer).toBe(1);
    expect(alternate).toBe(0);
    expect(starts).toHaveLength(1);

    batchService.close();
    batchService = undefined;
    const wrongActor = await openBatch(actor, peerClient);
    try {
      await expect(wrongActor.startParallel(request)).rejects.toMatchObject({
        code: "authority_changed",
      });
    } finally {
      wrongActor.close();
    }
    expect(starts).toHaveLength(1);
    expect(await counts()).toEqual([work, peer, alternate]);
    batchService = await openBatch();
    const retried = await batchService.startParallel(request);
    expect(retried.batch).toEqual(first.batch);
    expect(retried.members).toMatchObject(
      first.members.map(({ operationId, ownerOperationId, status }) => ({
        operationId,
        ownerOperationId,
        status,
      })),
    );
    expect(
      retried.members.find(
        ({ operationId }) => operationId === accepted?.operationId,
      ),
    ).toEqual(accepted);
    expect(starts).toHaveLength(1);

    await writeFile(marker, "advance", { mode: 0o600 });
    const complete = await batchService.startParallel(request);
    expect(complete.batch).toMatchObject({
      status: "completed",
      memberOperationIds: first.batch.memberOperationIds,
    });
    expect(complete.members.map(({ status }) => status)).toEqual([
      "completed",
      "completed",
      "completed",
    ]);
    expect(
      complete.members.find(
        ({ operationId }) => operationId === accepted?.operationId,
      ),
    ).toEqual(accepted);
    expect(
      complete.members.find(
        ({ operationId }) => operationId === waiting?.operationId,
      ),
    ).toMatchObject({
      ownerOperationId: waiting?.ownerOperationId,
    });
    expect(await counts()).toEqual([1, 1, 1]);
    expect(new Set(starts).size).toBe(3);
    expect(await batchService.startParallel(request)).toEqual(complete);

    await admin(
      "budget",
      "delegation-provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "5",
      "--reason",
      "Leave spare payer capacity while testing replay from another journal.",
    );
    const otherJournal = await openBatch(actor, peerClient, "separate-state");
    try {
      await expect(otherJournal.startParallel(request)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    } finally {
      otherJournal.close();
    }
    expect(await counts()).toEqual([1, 1, 1]);
    expect(starts).toHaveLength(3);
  } finally {
    batchService?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("starts the missing members of a retained batch under a newly configured payer window", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "lb-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let service: ConversationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
      admin,
    } = await startProviderFixture(root, paths, cleanup);
    await admin(
      "budget",
      "delegation-provider-starts",
      "remove",
      project,
      "--window-seconds",
      "60",
      "--reason",
      "Start the batch before enabling payer limits.",
    );
    let enabled = false;
    let interrupt = true;
    const guardedStarts: string[] = [];
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "start")
          return (input: Parameters<ManagerHost["start"]>[0]) => {
            if (
              interrupt &&
              input.environmentId === profiles.peer.environmentId
            ) {
              interrupt = false;
              throw new ManagerHostError(
                "host_unavailable",
                "The owner did not receive this batch member.",
                true,
              );
            }
            if (enabled) {
              expect(input.expectedStartRoute?.operation_id).toBe(
                input.operationId,
              );
              guardedStarts.push(input.operationId);
            } else {
              expect(input.expectedStartRoute).toBeUndefined();
            }
            return target.start(input);
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const open = (identity = "fixture-actor", token = sentinel.client) =>
      ConversationService.open({
        owner,
        workspace,
        stateDirectory: join(root, "retained-batch"),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: identity,
          token,
        }),
        quotaMaxAge: 180,
      });
    const launch = (environment: Environment) => ({
      mode: "conversation" as const,
      provider: "codex" as const,
      model: "fixture-model",
      cwd: workspace,
      environmentId: environment.environmentId,
    });
    const request = {
      operationId: "batch-before-configuration",
      concurrency: 2,
      launches: [
        launch(profiles.work),
        launch(profiles.peer),
        launch(profiles.alternate),
      ],
    };
    service = await open();
    const legacy = await service.startParallel(request);
    expect(legacy.batch.status).toBe("pending");
    expect(legacy.members.map(({ status }) => status)).toEqual([
      "completed",
      "uncertain",
    ]);
    expect((await effects(profiles.work)).threads).toBe(1);
    expect((await effects(profiles.peer)).threads).toBe(0);

    await admin(
      "budget",
      "delegation-provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "1",
      "--reason",
      "Enable an exact payer window before resuming a legacy pending batch.",
    );
    enabled = true;
    const { mode: _mode, ...ordinary } = launch(profiles.work);
    expect(
      await service.start({ ...ordinary, operationId: "fill-payer-window" }),
    ).toMatchObject({
      status: "completed",
    });
    const waiting = await service.startParallel(request);
    expect(waiting.batch).toMatchObject({
      status: "pending",
      memberOperationIds: legacy.batch.memberOperationIds,
    });
    expect(waiting.batch.policyDecisionId).not.toBe(
      legacy.batch.policyDecisionId,
    );
    expect(waiting.members[0]).toEqual(legacy.members[0]);
    expect(waiting.members[1]).toMatchObject({
      status: "pending",
      ownerOperationId: legacy.members[1]?.ownerOperationId,
      error: { code: "provider_start_waiting" },
    });
    expect((await effects(profiles.peer)).threads).toBe(0);
    expect((await effects(profiles.alternate)).threads).toBe(0);

    service.close();
    service = undefined;
    const wrongActor = await open(actor, peerClient);
    try {
      await expect(wrongActor.startParallel(request)).rejects.toMatchObject({
        code: "authority_changed",
      });
    } finally {
      wrongActor.close();
    }
    await writeFile(marker, "advance", { mode: 0o600 });
    service = await open();
    const resumed = await service.startParallel(request);
    expect(resumed.batch).toMatchObject({
      status: "completed",
      memberOperationIds: legacy.batch.memberOperationIds,
    });
    expect(resumed.members[0]).toEqual(legacy.members[0]);
    expect(resumed.members.slice(1).map(({ status }) => status)).toEqual([
      "completed",
      "completed",
    ]);
    expect(guardedStarts).toEqual([
      expect.any(String),
      legacy.members[1]?.ownerOperationId,
      resumed.members[2]?.ownerOperationId,
    ]);
    expect((await effects(profiles.work)).threads).toBe(2);
    expect((await effects(profiles.peer)).threads).toBe(1);
    expect((await effects(profiles.alternate)).threads).toBe(1);
  } finally {
    service?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("shares verified native delegation starts by paying route across groups, actors, and profiles", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "dp-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let alpha: DelegationService | undefined;
  let beta: DelegationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
      admin,
    } = await startProviderFixture(root, paths, cleanup);
    expect(profiles.work.environmentId).not.toBe(profiles.peer.environmentId);
    expect(profiles.aliasEnvironmentId).toBe(profiles.peer.environmentId);
    const dispatches: string[] = [];
    const prepared = new Map<string, string>();
    let drop = true;
    let hidden: string | undefined;
    let changePayer = false;
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "prepareDelegatedStartRoute")
          return async (
            input: Parameters<ManagerHost["prepareDelegatedStartRoute"]>[0],
          ) => {
            const proof = await target.prepareDelegatedStartRoute(input);
            prepared.set(input.environmentId, proof.route_key);
            return proof;
          };
        if (name === "delegateConversation")
          return async (
            input: Parameters<ManagerHost["delegateConversation"]>[0],
          ) => {
            expect(input.expectedStartRoute).toMatchObject({
              operation_id: input.operationId,
              environment_id: input.environmentId,
              route_key: prepared.get(input.environmentId),
            });
            dispatches.push(input.operationId);
            if (
              changePayer &&
              input.environmentId === profiles.drift.environmentId
            ) {
              changePayer = false;
              await writeFile(
                join(profiles.drift.native, "fixture-payer-id"),
                "fixture-replaced-payer",
              );
            }
            const receipt = await target.delegateConversation(input);
            if (drop) {
              drop = false;
              expect(receipt.status).toBe("completed");
              hidden = input.operationId;
              throw new ManagerHostError(
                "host_unavailable",
                "Delegation reply was lost.",
                true,
              );
            }
            return receipt;
          };
        if (name === "lookupDelegation")
          return (operationId: string, signal?: AbortSignal) => {
            if (operationId === hidden)
              throw new ManagerHostError(
                "host_unavailable",
                "Retained receipt lookup is unavailable.",
              );
            return target.lookupDelegation(operationId, signal);
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const build = (actorId: string, token: string, state: string) =>
      DelegationService.open({
        owner,
        workspace,
        stateDirectory: join(root, state),
        quotaMaxAge: 180,
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: actorId,
          token,
        }),
      });
    alpha = await build("fixture-actor", sentinel.client, "alpha");
    beta = await build(actor, peerClient, "beta");
    const firstGroup = group("shared-payer-first", profiles.work.environmentId);
    const aliasGroup = group("shared-payer-alias", profiles.aliasEnvironmentId);
    const differentGroup = group(
      "different-payer",
      profiles.alternate.environmentId,
    );
    const untouched = { threads: 0, turns: 0, rejected: 0 };
    const started = { threads: 1, turns: 1, rejected: 0 };

    const unknown = (await alpha.assignGroup(firstGroup)).members[0];
    assert(unknown);
    expect(unknown).toMatchObject({ status: "uncertain", assignmentId: null });
    expect(await effects(profiles.work)).toEqual(started);
    const waiting = (await beta.assignGroup(aliasGroup)).members[0];
    assert(waiting);
    expect(waiting).toMatchObject({ status: "queued", assignmentId: null });
    expect(prepared.get(profiles.work.environmentId)).toMatch(
      /^native-codex:[a-f0-9]{64}$/u,
    );
    expect(prepared.get(profiles.peer.environmentId)).toBe(
      prepared.get(profiles.work.environmentId),
    );
    expect(await effects(profiles.peer)).toEqual(untouched);
    expect(dispatches).toHaveLength(1);
    expect((await alpha.assignGroup(firstGroup)).members[0]?.status).toBe(
      "uncertain",
    );
    expect(dispatches).toHaveLength(1);

    const independent = (await beta.assignGroup(differentGroup)).members[0];
    expect(independent).toMatchObject({
      status: "completed",
      assignmentId: expect.any(String),
    });
    expect(prepared.get(profiles.alternate.environmentId)).not.toBe(
      prepared.get(profiles.work.environmentId),
    );
    expect(await effects(profiles.alternate)).toEqual(started);
    expect(dispatches).toHaveLength(2);

    hidden = undefined;
    alpha.close();
    alpha = await build("fixture-actor", sentinel.client, "alpha");
    const recovered = (await alpha.assignGroup(firstGroup)).members[0];
    expect(recovered).toMatchObject({
      operationId: unknown.operationId,
      status: "completed",
      assignmentId: expect.any(String),
      attemptId: expect.any(String),
    });
    expect((await alpha.assignGroup(firstGroup)).members[0]).toEqual(recovered);
    expect(await effects(profiles.work)).toEqual(started);
    expect((await beta.assignGroup(aliasGroup)).members[0]).toMatchObject({
      operationId: waiting.operationId,
      status: "queued",
      assignmentId: null,
    });
    expect(await effects(profiles.peer)).toEqual(untouched);
    expect(dispatches).toHaveLength(2);

    changePayer = true;
    const drift = (
      await beta.assignGroup(
        group("payer-proof-drift", profiles.drift.environmentId),
      )
    ).members[0];
    expect(changePayer).toBe(false);
    expect(drift).not.toMatchObject({ status: "completed" });
    expect(await effects(profiles.drift)).toEqual(untouched);
    expect(dispatches).toHaveLength(3);

    const withdrawn = group(
      "withdrawn-payer-wait",
      profiles.aliasEnvironmentId,
    );
    const queued = await beta.assignGroup(withdrawn);
    expect(queued.members[0]).toMatchObject({
      status: "queued",
      assignmentId: null,
    });
    if (!queued.policyDecisionId)
      throw new Error("Missing queued group grant.");
    await admin(
      "decision-grant",
      "revoke",
      project,
      queued.policyDecisionId,
      "--operator",
      "fixture-admin",
      "--reason",
      "Withdraw queued work before payer capacity returns.",
    );
    beta.close();
    beta = await build(actor, peerClient, "beta");
    await writeFile(marker, "");
    const stopped = await beta.assignGroup(withdrawn);
    expect(stopped).toMatchObject({
      admissionStatus: "completed",
      members: [
        {
          status: "failed",
          assignmentId: null,
          error: {
            code: "policy_denied",
            message: expect.stringContaining("worker_grant_inactive"),
          },
        },
      ],
    });
    expect(await beta.assignGroup(withdrawn)).toEqual(stopped);
    expect(await effects(profiles.peer)).toEqual(untouched);
    expect(dispatches).toHaveLength(3);
    const resumed = (await beta.assignGroup(aliasGroup)).members[0];
    expect(resumed).toMatchObject({
      operationId: waiting.operationId,
      status: "completed",
      assignmentId: expect.any(String),
    });
    expect(await effects(profiles.peer)).toEqual(started);
    expect((await beta.assignGroup(aliasGroup)).members[0]).toEqual(resumed);

    await writeFile(join(profiles.alternate.native, "reject-first-turn"), "");
    const failingGroup = group(
      "different-payer-rejected-turn",
      profiles.alternate.environmentId,
    );
    const rejected = (await beta.assignGroup(failingGroup)).members[0];
    const rejectedTurn = { threads: 2, turns: 1, rejected: 1 };
    expect(await effects(profiles.alternate)).toEqual(rejectedTurn);
    expect(rejected?.assignmentId).toEqual(expect.any(String));
    if (!rejected?.assignmentId)
      throw new Error("The rejected turn has no retained assignment.");
    expect(await beta.inspect(rejected.assignmentId)).toMatchObject({
      status: "failed",
      executionOutcome: "failed",
    });
    const blocked = (
      await alpha.assignGroup(
        group(
          "different-payer-after-rejected-turn",
          profiles.alternate.environmentId,
        ),
      )
    ).members[0];
    expect(blocked).toMatchObject({ status: "queued", assignmentId: null });
    expect(await effects(profiles.alternate)).toEqual(rejectedTurn);
    expect((await beta.assignGroup(failingGroup)).members[0]).toEqual(rejected);
    expect(await effects(profiles.alternate)).toEqual(rejectedTurn);
    expect(dispatches).toHaveLength(5);
    expect(new Set(dispatches).size).toBe(5);
  } finally {
    alpha?.close();
    beta?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("individual assignments share the payer window and recover lost and failed starts", {
  timeout: windows ? 240_000 : 115_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "da-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const {
      marker,
      admin,
      sentinel,
      workspace,
      profiles,
      manager,
      actor,
      peerClient,
    } = await startProviderFixture(root, paths, cleanup, [
      "delegation.inspect_operation",
      "delegation.reassign",
    ]);
    const options = {
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    };
    const policy = new SentinelPolicy(options);
    const open = (policy?: SentinelPolicy) =>
      DelegationService.open({
        owner: manager,
        workspace,
        stateDirectory: join(root, "tasks"),
        policy,
        quotaMaxAge: 180,
      });
    let service = await open(policy);
    cleanup.unshift(() => service.close());
    const first = group("fill-payer", profiles.work.environmentId);
    expect((await service.assignGroup(first)).members[0]?.status).toBe(
      "completed",
    );
    const target = {
      provider: "codex" as const,
      environmentId: profiles.peer.environmentId,
      cwd: ".",
      objective: "Deliver one offline turn.",
      operationId: "held-assignment",
    };
    const waiting = {
      status: "pending",
      assignmentId: null,
      error: { code: "provider_start_waiting" },
    };
    expect(await service.assign(target)).toMatchObject(waiting);
    expect(await service.inspectOperation(target.operationId)).toMatchObject(
      waiting,
    );
    expect(await effects(profiles.peer)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });
    service.close();
    for (const other of [
      undefined,
      new SentinelPolicy({ ...options, actor, token: peerClient }),
    ]) {
      const outsider = await open(other);
      try {
        await expect(outsider.assign(target)).rejects.toMatchObject({
          code: "authority_changed",
        });
      } finally {
        outsider.close();
      }
    }
    service = await open(policy);
    await writeFile(marker, "advance");
    const delegate = manager.delegateConversation.bind(manager);
    const dispatch = vi
      .spyOn(manager, "delegateConversation")
      .mockImplementationOnce(async (input) => {
        expect(input.expectedStartRoute?.operation_id).toBe(input.operationId);
        const accepted = await delegate(input);
        expect(accepted.status).toBe("completed");
        throw new ManagerHostError(
          "host_unavailable",
          "The assignment reply was lost.",
          true,
        );
      });
    expect(await service.assign(target)).toMatchObject({ status: "uncertain" });
    const follower = {
      ...target,
      operationId: "follower",
      environmentId: profiles.work.environmentId,
    };
    expect(await service.assign(follower)).toMatchObject(waiting);
    const recovered = await service.inspectOperation(target.operationId);
    expect(recovered).toMatchObject({
      status: "completed",
      childConversationId: expect.any(String),
    });
    expect(await service.assign(target)).toEqual(recovered);
    expect(
      (
        await service.assignGroup(
          group("group-after-single", profiles.work.environmentId),
        )
      ).members[0],
    ).toMatchObject({ status: "queued" });
    expect(dispatch).toHaveBeenCalledTimes(1);
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 1,
      rejected: 0,
    });
    await admin(
      "budget",
      "delegation-tree",
      "set",
      project,
      "--max-depth",
      "1",
      "--max-descendants",
      "1",
      "--max-children",
      "1",
      "--reason",
      "Count the replacement in its predecessor's place.",
    );
    const rejected = {
      ...target,
      operationId: "rejected",
      environmentId: profiles.alternate.environmentId,
    };
    await writeFile(join(profiles.alternate.native, "reject-first-turn"), "");
    const failure = await service.assign(rejected);
    if (!failure.assignmentId || !failure.attemptId)
      throw new Error("Missing rejected assignment.");
    expect(await service.inspect(failure.assignmentId)).toMatchObject({
      status: "failed",
      executionOutcome: "failed",
    });
    const replacement = {
      ...rejected,
      operationId: "replace-rejected",
      assignmentId: failure.assignmentId,
      attemptId: failure.attemptId,
    };
    expect(await service.reassign(replacement)).toMatchObject(waiting);
    expect(
      await service.assign({ ...rejected, operationId: "after-rejection" }),
    ).toMatchObject(waiting);
    expect(await effects(profiles.alternate)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 1,
    });
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "2",
      "--reason",
      "Make room for one replacement.",
    );
    const fresh = await service.reassign(replacement);
    expect(fresh).toMatchObject({
      status: "completed",
      previousAssignmentId: failure.assignmentId,
      childConversationId: expect.any(String),
    });
    expect(fresh.childConversationId).not.toEqual(failure.childConversationId);
    expect(await service.reassign(replacement)).toEqual(fresh);
    expect(await effects(profiles.alternate)).toEqual({
      threads: 2,
      turns: 1,
      rejected: 1,
    });
    const db = openPrivateDatabase(root, "sentinel.sqlite3");
    try {
      expect(
        db
          .prepare(
            "SELECT count(*) AS attempts, count(DISTINCT slot) AS children FROM delegation_tree_attempts",
          )
          .get(),
      ).toEqual({ attempts: 3, children: 2 });
      expect(
        db
          .prepare(
            "SELECT state FROM conversation_provider_starts ORDER BY rowid",
          )
          .all(),
      ).toEqual([
        { state: "started" },
        { state: "started" },
        { state: "started" },
      ]);
    } finally {
      db.close();
    }
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("individual assignment reservations survive outages and release only proven refusals", {
  timeout: windows ? 240_000 : 100_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "ar-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, manager } =
      await startProviderFixture(root, paths, cleanup, [
        "delegation.inspect_operation",
      ]);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    });
    const open = () =>
      DelegationService.open({
        workspace,
        owner: manager,
        policy,
        stateDirectory: join(root, "state"),
      });
    let service = await open();
    cleanup.unshift(() => service.close());
    const request = {
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      cwd: ".",
      objective: "Test refusal.",
      operationId: "revoked",
    };
    const reserve = policy.reserveConversationProviderStart.bind(policy);
    let current = true;
    const reservation = vi
      .spyOn(policy, "reserveConversationProviderStart")
      .mockImplementationOnce(async (input) => {
        const result = await reserve(input);
        expect(result?.state).toBe("reserved");
        current = false;
        return result;
      });
    const unavailable = () =>
      new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel receipt confirmation is unavailable.",
      );
    const report = vi
      .spyOn(policy, "recordConversationProviderStart")
      .mockRejectedValueOnce(unavailable());
    const delegate = manager.delegateConversation.bind(manager);
    const send = vi.spyOn(manager, "delegateConversation");
    await expect(service.assign(request, () => current)).rejects.toMatchObject({
      code: "authority_revoked",
    });
    expect(send).not.toHaveBeenCalled();
    expect(report).toHaveBeenCalledTimes(1);
    const next = { ...request, operationId: "next" };
    const waiting = {
      status: "pending",
      error: { code: "provider_start_waiting" },
    };
    expect(await service.assign(next)).toMatchObject(waiting);
    service.close();
    service = await open();
    expect(await service.inspectOperation(request.operationId)).toMatchObject({
      status: "failed",
      error: { code: "authority_revoked" },
    });
    expect(report).toHaveBeenCalledTimes(2);
    reservation.mockImplementationOnce(async (input) => {
      expect((await reserve(input))?.state).toBe("reserved");
      throw unavailable();
    });
    await expect(service.assign(next)).rejects.toMatchObject({
      code: "policy_unavailable",
    });
    expect(send).not.toHaveBeenCalled();
    expect(
      await service.assign({ ...request, operationId: "competing" }),
    ).toMatchObject(waiting);
    service.close();
    service = await open();
    report.mockRejectedValueOnce(unavailable());
    const recovered = await service.assign(next);
    expect(recovered).toMatchObject({
      status: "completed",
      childConversationId: expect.any(String),
    });
    expect(await service.inspectOperation(next.operationId)).toEqual(recovered);
    expect(send).toHaveBeenCalledTimes(1);
    expect(await effects(profiles.work)).toEqual({
      threads: 1,
      turns: 1,
      rejected: 0,
    });
    const drift = {
      ...request,
      operationId: "drift",
      environmentId: profiles.drift.environmentId,
    };
    const payer = join(profiles.drift.native, "fixture-payer-id");
    const original = await readFile(payer, "utf8");
    send.mockImplementationOnce(async (input) => {
      await writeFile(payer, "different-payer");
      return delegate(input);
    });
    const denied = await service.assign(drift);
    expect(denied, JSON.stringify(denied)).toMatchObject({
      status: "failed",
      childConversationId: null,
    });
    expect(await effects(profiles.drift)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });
    await writeFile(payer, original);
    expect(
      await service.assign({ ...drift, operationId: "restored" }),
    ).toMatchObject({ status: "completed" });
    const db = openPrivateDatabase(root, "sentinel.sqlite3");
    try {
      expect(
        db
          .prepare(
            "SELECT state FROM conversation_provider_starts ORDER BY rowid",
          )
          .pluck()
          .all(),
      ).toEqual(["unsubmitted", "started", "unsubmitted", "started"]);
    } finally {
      db.close();
    }
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

const continuationProfiles = [
  { mode: "separate", pinned: false },
  { mode: "shared", pinned: false },
  { mode: "separate", pinned: true },
  { mode: "shared", pinned: true },
] as const;

test.for(continuationProfiles)(
  "$mode managed Codex forks share live payer windows and recover exact child receipts (pinned=$pinned)",
  {
    timeout: windows ? 180_000 : 85_000,
  },
  async ({ mode, pinned }, context) => {
    const paths = fixturePaths();
    if (!paths) return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "pf-"));
    const cleanup: (() => void | Promise<void>)[] = [];
    let service: ConversationService | undefined;
    try {
      const { marker, sentinel, workspace, profiles, manager, admin } =
        await startProviderFixture(
          root,
          paths,
          cleanup,
          ["conversation.fork", "conversation.send"],
          mode === "shared" ? ["--shared-process"] : [],
        );
      const payer = join(profiles.work.native, "fixture-payer-id");
      const original = await readFile(payer, "utf8");
      let hideRoute = true;
      let change = false;
      let lost = false;
      const dispatches: string[] = [];
      const owner = new Proxy(manager, {
        get(target, name) {
          if (name === "inspectConversationForkQuota" && hideRoute)
            return async (parent: string, age: number) => {
              const reading = await target.inspectConversationForkQuota(
                parent,
                age,
              );
              return {
                ...(reading as Record<string, unknown>),
                provider_route: undefined,
              };
            };
          if (name === "control")
            return async (...input: Parameters<ManagerHost["control"]>) => {
              const [, key, command] = input;
              if (command.action !== "fork") return target.control(...input);
              expect(command.expectedFork).toMatchObject({
                max_age_seconds: 120,
              });
              expect(command.expectedCodexAccess).toEqual(
                pinned
                  ? {
                      mode: "read-only",
                      cwd: workspace,
                      environment_id: profiles.work.environmentId,
                    }
                  : undefined,
              );
              dispatches.push(key);
              if (change) await writeFile(payer, "different-account");
              const receipt = await target.control(...input);
              if (lost) {
                lost = false;
                throw new ManagerHostError(
                  "host_unavailable",
                  "Lost fork reply.",
                  true,
                );
              }
              return receipt;
            };
          const value = Reflect.get(target, name, target);
          return typeof value === "function" ? value.bind(target) : value;
        },
      });
      const open = (quota = false) =>
        ConversationService.open({
          owner,
          workspace,
          stateDirectory: join(root, "conversation"),
          quotaMaxAge: quota ? 120 : undefined,
          policy: new SentinelPolicy({
            url: sentinel.url,
            project,
            actor: "fixture-actor",
            token: sentinel.client,
          }),
        });
      service = await open(true);
      const start = {
        operationId: "parent",
        codexServerMode: mode,
        provider: "codex" as const,
        environmentId: profiles.work.environmentId,
        cwd: workspace,
        model: "fixture-model",
        ...(pinned && { permissionMode: "read-only" as const }),
      };
      const parent = await service.start(start);
      expect(parent, JSON.stringify(parent.error)).toMatchObject({
        status: "completed",
      });
      const conversationId = parent.conversationId as string;
      const sent = await service.send({
        operationId: "settle-parent",
        conversationId,
        text: "metered:first",
      });
      expect(sent.status).toBe("accepted");
      const history = await vi.waitFor(
        async () => {
          const observed = (await manager.inspectConversationForkQuota(
            conversationId,
            120,
          )) as { last_turn_id: string; provider_route: string };
          expect(observed).toMatchObject({
            last_turn_id: expect.any(String),
            provider_route: expect.stringMatching(/^native-codex:/u),
          });
          return observed;
        },
        { timeout: 15000, interval: 100 },
      );
      service.close();
      service = await open();
      const fork = {
        action: "fork" as const,
        operationId: "fork-parent",
        conversationId,
      };
      const waiting = {
        status: "pending",
        error: { code: "provider_start_waiting" },
      };
      await expect(service.control(fork)).rejects.toMatchObject({
        code: "provider_start_unavailable",
      });
      hideRoute = false;
      expect(await service.control(fork)).toMatchObject(waiting);
      expect(dispatches).toHaveLength(0);
      await writeFile(marker, "advance");
      change = true;
      lost = true;
      expect(await service.control(fork)).toMatchObject({
        status: "uncertain",
      });
      change = false;
      await writeFile(payer, original);
      const follow = { ...fork, operationId: "second-fork" };
      expect(await service.control(follow)).toMatchObject(waiting);
      service.close();
      service = await open();
      expect(await service.inspectOperation(fork.operationId)).toMatchObject({
        status: "failed",
        error: { code: "quota_evidence_changed" },
      });
      lost = true;
      expect(await service.control(follow)).toMatchObject({
        status: "uncertain",
      });
      service.close();
      service = await open();
      const child = await service.control(follow);
      expect(child).toMatchObject({
        status: "completed",
        conversationId: expect.any(String),
      });
      expect(child.conversationId).not.toBe(conversationId);
      expect(await service.control(follow)).toEqual(child);
      expect(dispatches).toEqual([expect.any(String), child.ownerOperationId]);
      service.close();
      service = await open(true);
      expect(
        await service.start({
          ...start,
          operationId: "peer-after-fork",
          environmentId: profiles.peer.environmentId,
        }),
      ).toMatchObject(waiting);
      const lines = await readFile(
        join(profiles.work.native, "forks.jsonl"),
        "utf8",
      );
      expect(lines.trim().split("\n")).toHaveLength(1);
      expect(JSON.parse(lines)).toMatchObject({
        lastTurnId: history.last_turn_id,
        deferGoalContinuation: true,
      });
      expect((await effects(profiles.work)).turns).toBe(1);
      // Use a window that includes both the fixture's advanced clock and the CLI clock.
      await admin(
        "budget",
        "provider-starts",
        "set",
        project,
        "--window-seconds",
        "600",
        "--max-starts",
        "3",
        "--reason",
        "Check parent and child accounting.",
      );
      const usage = await admin(
        "budget",
        "provider-starts",
        "usage",
        project,
        "--route",
        history.provider_route,
      );
      expect(JSON.parse(usage.stdout).windows).toContainEqual({
        window_seconds: 600,
        max_starts: 3,
        remaining: 1,
        reserved: 0,
        started: 2,
      });
    } finally {
      service?.close();
      await cleanIntegrationFixture(root, cleanup);
    }
  },
);

test.for(continuationProfiles)(
  "$mode managed Codex replacement workers share payer windows while live attachments stay free (pinned=$pinned)",
  { timeout: windows ? 210_000 : 90_000 },
  async ({ mode, pinned }, context) => {
    const paths = fixturePaths();
    if (!paths) return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "pr-"));
    const cleanup: (() => void | Promise<void>)[] = [];
    let service: ConversationService | undefined;
    try {
      const { marker, sentinel, workspace, profiles, manager, admin } =
        await startProviderFixture(
          root,
          paths,
          cleanup,
          ["conversation.resume"],
          mode === "shared" ? ["--shared-process"] : [],
        );
      const home = profiles.work.native;
      const payer = join(home, "fixture-payer-id");
      const original = await readFile(payer, "utf8");
      const open = (quotaMaxAge?: number) =>
        ConversationService.open({
          quotaMaxAge,
          owner: manager,
          workspace,
          stateDirectory: join(root, "conversation"),
          policy: new SentinelPolicy({
            url: sentinel.url,
            project,
            actor: "fixture-actor",
            token: sentinel.client,
          }),
        });
      service = await open(120);
      const launch = {
        operationId: "initial",
        provider: "codex" as const,
        codexServerMode: mode,
        environmentId: profiles.work.environmentId,
        cwd: workspace,
        model: "fixture-model",
        ...(pinned && { permissionMode: "read-only" as const }),
      };
      const initial = await service.start(launch);
      expect(initial).toMatchObject({
        status: "completed",
        conversationId: expect.any(String),
      });
      const conversationId = initial.conversationId as string;
      const inspect = async () =>
        (
          (await manager.inspect(conversationId)) as {
            session_ref: { session_id: string; native_session_id: string };
          }
        ).session_ref;
      const prior = await inspect();
      service.close();
      service = await open();
      const request = {
        action: "resume" as const,
        conversationId,
        operationId: "restore",
      };
      if (pinned) {
        const bypass = await ConversationService.open({
          owner: manager,
          workspace,
          stateDirectory: join(root, "conversation"),
        });
        try {
          await expect(
            bypass.control({ ...request, operationId: "unverified-attach" }),
          ).rejects.toMatchObject({ code: "authority_required" });
        } finally {
          bypass.close();
        }
        const changed = await manager.control(
          conversationId,
          "altered-access",
          {
            action: "resume",
            expectedCodexAccess: {
              mode: "workspace-write",
              cwd: workspace,
              environment_id: profiles.work.environmentId,
            },
          },
        );
        expect(changed, JSON.stringify(changed)).toMatchObject({
          status: "failed",
          error: { code: "access_changed" },
        });
      }
      const attached = await service.control({
        ...request,
        operationId: "live",
      });
      expect(attached).toMatchObject({ status: "completed", conversationId });
      expect(await inspect()).toEqual(prior);
      expect(attached.ownerOperationId).not.toMatch(/^provider-resume-/);
      await execute(paths.python, [
        "-c",
        `import asyncio,json,sys
from conversation_manager import StandaloneLauncher
ref=json.loads(sys.argv[2])["recovery"]["connection_ref"]["runtime_ref"]
asyncio.run(StandaloneLauncher(sys.argv[1]).terminate(ref, operation_id="stop-for-replacement"))`,
        join(root, "orchestration", "conversations"),
        JSON.stringify(prior),
      ]);
      const waiting = {
        status: "pending",
        error: { code: "provider_start_waiting" },
      };
      const dispatch = manager.control.bind(manager);
      const spy = vi.spyOn(manager, "control");
      const probe = manager.inspectConversationResumeQuota.bind(manager);
      vi.spyOn(
        manager,
        "inspectConversationResumeQuota",
      ).mockImplementationOnce(async (...args) => {
        const observed = (await probe(...args)) as Record<string, unknown>;
        const { provider_route: _, ...unverified } = observed;
        return unverified as Awaited<ReturnType<typeof probe>>;
      });
      await expect(service.control(request)).rejects.toMatchObject({
        code: "provider_start_unavailable",
      });
      expect(await service.control(request)).toMatchObject(waiting);
      expect(spy).not.toHaveBeenCalled();
      const reading = (await probe(conversationId, 120, true)) as {
        provider_route: string;
      };
      expect(reading.provider_route).toMatch(/^native-codex:/);
      await writeFile(marker, "advance");
      spy.mockImplementationOnce(async (...args) => {
        expect(args[2]).toMatchObject({
          expectedResume: { max_age_seconds: 120 },
        });
        await writeFile(payer, "different-at-dispatch");
        try {
          await dispatch(...args);
          throw new ManagerHostError("host_unavailable", "Lost refusal.", true);
        } finally {
          await writeFile(payer, original);
        }
      });
      expect(await service.control(request)).toMatchObject({
        status: "uncertain",
      });
      const next = { ...request, operationId: "fresh-replacement" };
      expect(await service.control(next)).toMatchObject(waiting);
      service.close();
      service = await open();
      expect(await service.inspectOperation(request.operationId)).toMatchObject(
        {
          status: "failed",
          error: { code: "quota_evidence_changed" },
        },
      );
      spy.mockImplementationOnce(async (...args) => {
        await dispatch(...args);
        throw new ManagerHostError(
          "host_unavailable",
          "Lost replacement reply.",
          true,
        );
      });
      expect(await service.control(next)).toMatchObject({
        status: "uncertain",
      });
      service.close();
      service = await open();
      const recovered = await service.control(next);
      expect(recovered, JSON.stringify(recovered.error)).toMatchObject({
        status: "completed",
        conversationId,
        ownerAttemptId: expect.any(String),
      });
      expect(recovered.ownerAttemptId).not.toBe(conversationId);
      expect(await service.control(next)).toEqual(recovered);
      expect(spy).toHaveBeenCalledTimes(2);
      const current = await inspect();
      expect(current.session_id).not.toBe(prior.session_id);
      expect(current.native_session_id).toBe(prior.native_session_id);
      expect(
        await service.control({ ...request, operationId: "reattach" }),
      ).toMatchObject({ status: "completed", conversationId });
      service.close();
      service = await open(120);
      expect(
        await service.start({
          ...launch,
          operationId: "peer-blocked",
          environmentId: profiles.peer.environmentId,
        }),
      ).toMatchObject(waiting);
      expect(
        (await readFile(join(home, "resumes.jsonl"), "utf8"))
          .trim()
          .split("\n"),
      ).toHaveLength(1);
      expect(await effects(profiles.work)).toEqual({
        threads: 1,
        turns: 0,
        rejected: 0,
      });
      await admin(
        "budget",
        "provider-starts",
        "set",
        project,
        "--window-seconds",
        "600",
        "--max-starts",
        "3",
        "--reason",
        "Inspect replacement usage.",
      );
      const usage = await admin(
        "budget",
        "provider-starts",
        "usage",
        project,
        "--route",
        reading.provider_route,
      );
      expect(JSON.parse(usage.stdout).windows).toContainEqual({
        window_seconds: 600,
        max_starts: 3,
        remaining: 1,
        reserved: 0,
        started: 2,
      });
    } finally {
      service?.close();
      await cleanIntegrationFixture(root, cleanup);
    }
  },
);

test.for(["unpinned", "read-only", "workspace-write"] as const)(
  "Suite Chat replacements share the standalone window and recover a dropped resume reply (%s)",
  { timeout: windows ? 300_000 : 120_000 },
  exerciseChatRecovery,
);

async function exerciseChatRecovery(
  preset: "unpinned" | "read-only" | "workspace-write",
  context: TestContext,
) {
  const pinned = preset !== "unpinned";
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "rs-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let service: ConversationService | undefined;
  try {
    const {
      marker,
      admin,
      sentinel,
      workspace,
      profiles,
      manager,
      actor,
      peerClient,
    } = await startProviderFixture(root, paths, cleanup, [
      "conversation.resume",
    ]);
    if (pinned) await publishContinuationReview(root, paths);
    const embedded = async (
      operation: string,
      input: Record<string, unknown> = {},
      loseReply = false,
    ) => {
      const { stdout } = await execute(
        paths.python,
        [
          fileURLToPath(
            new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
          ),
          root,
          paths.suite,
          operation,
          JSON.stringify(input),
        ],
        {
          env: {
            ...process.env,
            SUITE_CONDUCTOR_CHAT_ROUTE: "1",
            SUITE_CONDUCTOR_PIN_CODEX_ACCESS:
              pinned && operation === "chat-create" ? "1" : "0",
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_STATE_DIR: join(root, "embedded-conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: project,
            CONDUCTOR_SENTINEL_ACTOR: actor,
            CONDUCTOR_SENTINEL_TOKEN: peerClient,
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
            CONDUCTOR_FIXTURE_DROP_SUITE_START_REPLY: loseReply ? "1" : "0",
          },
        },
      );
      return JSON.parse(stdout);
    };
    cleanup.unshift(async () => {
      await embedded("cleanup");
    });
    const chatId = "replacement-chat";
    const initial = await embedded("chat-create", {
      key: chatId,
      profile: "peer",
      provider: "codex",
      model: "fixture-model",
      permissionMode: pinned ? preset : "read-only",
      cwd: workspace,
    });
    expect(initial).toMatchObject({
      response: { sessionConfirmed: true },
      startup: { executionId: expect.any(String) },
    });
    const resume = (key: string, lose = false) =>
      embedded("chat-backend-resume", { chatId, key }, lose);
    const ledger = async () =>
      JSON.parse(
        (
          await execute(paths.policyPython, [
            "-c",
            `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps(db.execute(
        "SELECT operation_key,state,execution_id FROM conversation_provider_starts WHERE actor_id=? ORDER BY operation_key",
        (sys.argv[2],),
    ).fetchall()))
`,
            join(root, "sentinel.sqlite3"),
            actor,
          ])
        ).stdout,
      );
    const first = [
      `suite-create:${chatId}`,
      "started",
      initial.startup.executionId,
    ];
    const approveRestore = async (restore: () => Promise<unknown>) => {
      const pending = await restore();
      expect(pending, JSON.stringify(pending)).toMatchObject({
        error: { code: "policy_approval_required" },
        recovery: { sentinel: { approval: { id: expect.any(String) } } },
      });
      const approval = (
        pending as { recovery: { sentinel: { approval: { id: string } } } }
      ).recovery.sentinel.approval.id;
      expect(await restore()).toMatchObject({
        recovery: { sentinel: { approval: { id: approval } } },
      });
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${approval}/review`,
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
      return approval;
    };
    expect(await resume("live")).toMatchObject({
      conversationId: initial.startup.executionId,
    });
    expect(await ledger()).toEqual([first]);
    await embedded("cleanup");
    const review =
      preset === "workspace-write"
        ? await approveRestore(() => resume("replace"))
        : undefined;
    expect(await resume("replace")).toMatchObject({
      error: { code: "provider_start_waiting" },
    });
    expect(await ledger()).toEqual([first]);
    await writeFile(marker, "advance");
    expect(await resume("replace", true)).toMatchObject({
      error: { code: "host_unavailable", uncertain: true },
    });
    const key = "suite:chat-backend-resume:replace";
    expect(await ledger()).toEqual([first, [key, "reserved", null]]);
    // Reopening a now-live chat must reconcile the lost reply without dispatching again.
    expect(await embedded("chat-open", { chatId })).not.toHaveProperty("error");
    expect(await ledger()).toEqual([
      first,
      [key, "started", expect.any(String)],
    ]);
    const recovered = await resume("replace");
    expect(recovered).toMatchObject({
      conversationId: initial.startup.executionId,
      attempt: expect.any(String),
    });
    expect(recovered.attempt).not.toBe(initial.startup.executionId);
    expect(await resume("replace")).toEqual(recovered);
    expect(await ledger()).toEqual([
      first,
      [key, "started", recovered.attempt],
    ]);
    service = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "standalone"),
      quotaMaxAge: 180,
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    });
    expect(
      await service.start({
        operationId: "standalone-peer",
        provider: "codex",
        environmentId: profiles.work.environmentId,
        cwd: workspace,
        model: "fixture-model",
      }),
    ).toMatchObject({
      status: "pending",
      error: { code: "provider_start_waiting" },
    });
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    expect(
      (await readFile(join(profiles.peer.native, "resumes.jsonl"), "utf8"))
        .trim()
        .split("\n"),
    ).toHaveLength(1);
    await embedded("cleanup");
    if (review) {
      const automatic = await approveRestore(() =>
        embedded("chat-open", { chatId }),
      );
      expect(automatic).not.toBe(review);
    }
    expect(await embedded("chat-open", { chatId })).toMatchObject({
      error: { code: "provider_start_waiting" },
    });
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "2",
      "--reason",
      "Permit a new automatic replacement.",
    );
    expect(await embedded("chat-open", { chatId }, true)).toMatchObject({
      error: { code: "host_unavailable", uncertain: true },
    });
    const openKey = expect.stringMatching(/^suite:chat-open-resume:/);
    expect(await ledger()).toEqual([
      first,
      [key, "started", recovered.attempt],
      [openKey, "reserved", null],
    ]);
    expect(await embedded("chat-open", { chatId })).not.toHaveProperty("error");
    const final = await ledger();
    expect(final).toEqual([
      first,
      [key, "started", recovered.attempt],
      [openKey, "started", expect.any(String)],
    ]);
    expect(final[2][2]).not.toBe(recovered.attempt);
    expect(
      (await readFile(join(profiles.peer.native, "resumes.jsonl"), "utf8"))
        .trim()
        .split("\n"),
    ).toHaveLength(2);
  } finally {
    service?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
}

test("uses one verified payer window for standalone and delegated Codex starts", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "ps-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let standalone: ConversationService | undefined;
  let delegated: DelegationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
      admin,
    } = await startProviderFixture(root, paths, cleanup);
    const starts: string[] = [];
    const assignments: string[] = [];
    const routes = new Map<string, string>();
    let loseReply = true;
    let hiddenOperation: string | undefined;
    let changePayer = false;
    let interruptSchedule = false;
    let scheduledOwnerKey: string | undefined;
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "start")
          return async (input: Parameters<ManagerHost["start"]>[0]) => {
            if (interruptSchedule) {
              interruptSchedule = false;
              expect(input.expectedStartRoute).toBeUndefined();
              scheduledOwnerKey = input.operationId;
              throw new ManagerHostError(
                "host_unavailable",
                "The scheduled launch lost its owner connection before dispatch.",
                true,
              );
            }
            expect(input.expectedStartRoute).toMatchObject({
              operation_id: input.operationId,
              environment_id: input.environmentId,
            });
            if (input.expectedStartRoute)
              routes.set(
                input.environmentId,
                input.expectedStartRoute.route_key,
              );
            starts.push(input.operationId);
            if (
              changePayer &&
              input.environmentId === profiles.drift.environmentId
            ) {
              changePayer = false;
              await writeFile(
                join(profiles.drift.native, "fixture-payer-id"),
                "fixture-replaced-payer",
              );
            }
            const receipt = await target.start(input);
            if (loseReply) {
              loseReply = false;
              expect(receipt.status).toBe("completed");
              hiddenOperation = input.operationId;
              throw new ManagerHostError(
                "host_unavailable",
                "The accepted standalone start reply was lost.",
                true,
              );
            }
            return receipt;
          };
        if (name === "lookup")
          return (...input: Parameters<ManagerHost["lookup"]>) => {
            if (input[0] === hiddenOperation)
              throw new ManagerHostError(
                "host_unavailable",
                "The standalone receipt lookup is unavailable.",
                true,
              );
            return target.lookup(...input);
          };
        if (name === "delegateConversation")
          return (
            input: Parameters<ManagerHost["delegateConversation"]>[0],
          ) => {
            if (input.expectedStartRoute)
              routes.set(
                input.environmentId,
                input.expectedStartRoute.route_key,
              );
            assignments.push(input.operationId);
            return target.delegateConversation(input);
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const openStandalone = (
      identity = "fixture-actor",
      token = sentinel.client,
      journal = "standalone",
    ) =>
      ConversationService.open({
        owner,
        workspace,
        stateDirectory: join(root, journal),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: identity,
          token,
        }),
        quotaMaxAge: 180,
      });
    standalone = await openStandalone();
    delegated = await DelegationService.open({
      owner,
      workspace,
      stateDirectory: join(root, "delegated"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor,
        token: peerClient,
      }),
      quotaMaxAge: 180,
    });
    const first = {
      operationId: "standalone-first",
      provider: "codex" as const,
      model: "fixture-model",
      cwd: workspace,
      environmentId: profiles.work.environmentId,
    };
    const firstNative = { threads: 1, turns: 0, rejected: 0 };
    const delegatedNative = { threads: 1, turns: 1, rejected: 0 };
    const empty = { threads: 0, turns: 0, rejected: 0 };
    const unknown = await standalone.start(first);
    expect(unknown).toMatchObject({
      status: "uncertain",
      conversationId: null,
    });
    expect(hiddenOperation).toEqual(expect.any(String));
    expect(await effects(profiles.work)).toEqual(firstNative);

    const samePayer = group(
      "same-payer-delegation",
      profiles.peer.environmentId,
    );
    const waiting = (await delegated.assignGroup(samePayer)).members[0];
    expect(waiting).toMatchObject({ status: "queued", assignmentId: null });
    expect(await effects(profiles.peer)).toEqual(empty);
    expect(assignments).toHaveLength(0);
    expect(await standalone.start(first)).toMatchObject({
      status: "uncertain",
    });
    expect(starts).toHaveLength(1);
    const anotherPayer = group(
      "different-payer-delegation",
      profiles.alternate.environmentId,
    );
    expect(
      (await delegated.assignGroup(anotherPayer)).members[0],
    ).toMatchObject({
      status: "completed",
      assignmentId: expect.any(String),
    });
    expect(await effects(profiles.alternate)).toEqual(delegatedNative);
    const sharedRoute = routes.get(profiles.work.environmentId);
    expect(sharedRoute).toMatch(/^native-codex:[a-f0-9]{64}$/u);
    expect(routes.get(profiles.alternate.environmentId)).not.toBe(sharedRoute);

    hiddenOperation = undefined;
    standalone.close();
    standalone = await openStandalone();
    const recovered = await standalone.start(first);
    expect(recovered).toMatchObject({
      operationId: first.operationId,
      status: "completed",
      conversationId: expect.any(String),
    });
    expect(await standalone.start(first)).toEqual(recovered);
    expect(starts).toHaveLength(1);
    expect(await effects(profiles.work)).toEqual(firstNative);
    expect((await delegated.assignGroup(samePayer)).members[0]).toMatchObject({
      operationId: waiting?.operationId,
      status: "queued",
      assignmentId: null,
    });
    expect(assignments).toHaveLength(1);

    await writeFile(marker, "");
    const started = (await delegated.assignGroup(samePayer)).members[0];
    expect(started).toMatchObject({
      operationId: waiting?.operationId,
      status: "completed",
      assignmentId: expect.any(String),
    });
    expect((await delegated.assignGroup(samePayer)).members[0]).toEqual(
      started,
    );
    expect(await effects(profiles.peer)).toEqual(delegatedNative);
    expect(routes.get(profiles.peer.environmentId)).toBe(sharedRoute);
    const next = { ...first, operationId: "standalone-after-delegated" };
    const pending = {
      operationId: next.operationId,
      status: "pending",
      conversationId: null,
      error: { code: "provider_start_waiting" },
    };
    expect(await standalone.start(next)).toMatchObject(pending);
    expect(await standalone.start(next)).toMatchObject(pending);
    expect(await effects(profiles.work)).toEqual(firstNative);
    expect(starts).toHaveLength(1);
    expect(assignments).toHaveLength(2);
    expect(new Set(assignments).size).toBe(2);

    changePayer = true;
    const drift = await standalone.start({
      ...first,
      operationId: "standalone-payer-changed-during-dispatch",
      environmentId: profiles.drift.environmentId,
    });
    expect(changePayer).toBe(false);
    expect(drift).toMatchObject({ conversationId: null });
    expect(drift.status).not.toBe("completed");
    expect(await effects(profiles.drift)).toEqual(empty);
    expect(starts).toHaveLength(2);

    const outsider = await openStandalone(actor, peerClient);
    try {
      await expect(outsider.start(next)).rejects.toMatchObject({
        code: "policy_denied",
      });
    } finally {
      outsider.close();
    }

    await admin(
      "budget",
      "provider-starts",
      "remove",
      project,
      "--window-seconds",
      "60",
      "--reason",
      "Simulate a schedule pending before provider limits are installed.",
    );
    let scheduleTime = Date.now();
    const openAutomation = (service: ConversationService) =>
      new AutomationService({
        directory: join(root, "automation"),
        scope: "automation:provider-start-fixture",
        targets: { conversation: scheduledConversation(service) },
        now: () => scheduleTime,
        pollMs: 1,
      });
    const scheduler = openAutomation(standalone);
    cleanup.unshift(() => scheduler.close());
    const schedule = scheduler.create({
      key: "scheduled-manager-start",
      timing: { at: scheduleTime },
      target: {
        kind: "conversation",
        reference: first.environmentId,
        input: {
          cwd: first.cwd,
          model: first.model,
          provider: first.provider,
          environmentId: first.environmentId,
        },
      },
    });
    interruptSchedule = true;
    expect(await scheduler.tick()).toBe(1);
    expect(scheduledOwnerKey).toEqual(expect.any(String));
    const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
    if (!occurrence) throw new Error("Expected a retained scheduled launch.");
    expect(occurrence).toMatchObject({ state: "uncertain" });
    expect(await effects(profiles.work)).toEqual(firstNative);

    const configureWindow = (limit: number) =>
      admin(
        "budget",
        "provider-starts",
        "set",
        project,
        "--window-seconds",
        "60",
        "--max-starts",
        String(limit),
        "--reason",
        "Update the fixture payer allowance.",
      );
    await configureWindow(1);
    scheduleTime += 1;
    expect(await scheduler.tick()).toBe(1);
    expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
      state: "uncertain",
      detail: "provider_start_waiting",
    });
    expect(await effects(profiles.work)).toEqual(firstNative);
    await configureWindow(2);
    scheduleTime += 1;
    expect(await scheduler.tick()).toBe(1);
    expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
      state: "admitted",
      ownerState: "settled",
      receipt: {
        ownerOperationId: scheduledOwnerKey,
        conversationId: expect.any(String),
      },
    });
    scheduleTime += 1;
    await scheduler.tick();
    expect(await effects(profiles.work)).toEqual({
      ...firstNative,
      threads: 2,
    });
    expect(starts).toHaveLength(3);

    await configureWindow(3);
    const separateJournal = await openStandalone(
      actor,
      peerClient,
      "peer-starts",
    );
    try {
      await expect(separateJournal.start(first)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      expect(starts).toHaveLength(3);
      expect(await standalone.start(first)).toEqual(recovered);
      expect(await standalone.start(next)).toMatchObject({
        status: "completed",
      });
      expect(await effects(profiles.work)).toEqual({
        ...firstNative,
        threads: 3,
      });
      expect(starts).toHaveLength(4);
    } finally {
      separateJournal.close();
    }
  } finally {
    standalone?.close();
    delegated?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("rechecks scheduled Work budgets before native assignment and monitor creation", {
  timeout: windows ? 400_000 : 95_000,
}, async (context) => {
  const paths = fixturePaths();
  const workPython = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
  if (!paths || !workPython) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "bw-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, manager } =
      await startProviderFixture(root, paths, cleanup, [
        "automation.create",
        "automation.dispatch",
        "delegation.inspect_operation",
        "work.run",
        "supervision.create",
      ]);
    const database = join(root, "work-manager.sqlite3");
    const { stdout } = await execute(workPython, [
      "-B",
      fileURLToPath(new URL("./fixtures/work-manager.py", import.meta.url)),
      database,
      "seed",
    ]);
    const seed = JSON.parse(stdout);
    const workManager = localWorkManager({
      python: workPython,
      database,
      workspaceId: seed.workspace,
      actorId: seed.actor,
    });
    const { stdout: meterRun } = await execute(paths.policyPython, [
      "-c",
      `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
s.set_daily_token_budget("fixture-project", 100)
run = s.evaluate({"schema_version": 1, "operation": "job.run", "project_id": "fixture-project",
    "actor_id": "fixture-actor", "resource_id": "meter-fixture",
    "context": {"conductor_operation": "workflow.submit"}})
assert run["effect"] == "ALLOW", run
decision = run["decision_id"]
s.ingest_event({"schema_version": 1, "decision_id": decision,
                "event_id": "budget-source", "sequence": 1, "kind": "started"})
print(decision)`,
      join(root, "sentinel.sqlite3"),
    ]);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    });
    const authorize = policy.authorize.bind(policy);
    const charges: Record<string, number> = {
      "delegation.assign": 60,
      "supervision.create": 20,
    };
    const meter = vi
      .spyOn(policy, "authorize")
      .mockImplementation(async (...args) => {
        const decision = await authorize(...args);
        const operation = args[0].operation;
        const tokens = charges[operation];
        if (tokens) {
          expect(decision).toEqual(expect.any(String));
          delete charges[operation];
          const response = await fetch(`${sentinel.url}/v1/token-usage`, {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.meter}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              schema_version: 1,
              decision_id: meterRun.trim(),
              receipt_id: operation,
              input_tokens: tokens,
              output_tokens: 0,
            }),
          });
          expect(response.status).toBe(200);
        }
        return decision;
      });
    const assigned = vi.spyOn(manager, "delegateConversation");
    cleanup.unshift(() => {
      assigned.mockRestore();
      meter.mockRestore();
    });
    const directory = join(root, "controller");
    const scope = "work:guarded-native-executions";
    const local = {
      owner: manager,
      workspace,
      stateDirectory: directory,
      policy,
    };
    const conversation = await ConversationService.open(local);
    cleanup.unshift(() => conversation.close());
    const delegation = await DelegationService.open(local);
    cleanup.unshift(() => delegation.close());
    const supervision = new SupervisionService({
      directory,
      scope,
      conversations: conversation,
      policy,
    });
    cleanup.unshift(() => supervision.close());
    const work = new WorkService({
      directory,
      scope,
      workManager,
      policy,
      agent: { id: delegation.scheduledRoute, service: delegation },
      supervisor: { id: "local:work-supervisor", service: supervision },
    });
    cleanup.unshift(() => work.close());
    let now = Date.now();
    const dispatcher = new WorkDispatcher({
      directory,
      scope,
      workManager,
      work,
      policy,
      now: () => now,
    });
    cleanup.unshift(() => dispatcher.close());
    const scheduler = new AutomationService({
      directory,
      scope,
      policy,
      now: () => now,
      pollMs: 1,
      targets: { work: scheduledWork(dispatcher) },
    });
    cleanup.unshift(() => scheduler.close());
    const launch = {
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      cwd: workspace,
    };
    for (const kind of ["agent", "supervisor"] as const) {
      await dispatcher.createAuthorized({
        key: `guarded-${kind}`,
        concurrency: 1,
        onAutomation: true,
        routes: [
          {
            workItemId: seed[kind].id,
            assignment: seed[kind].assignment,
            target:
              kind === "agent"
                ? { kind, actorId: seed.assignedActor, launch }
                : {
                    kind,
                    actorId: seed.assignedActor,
                    mandate: {
                      title: "Verify Work",
                      instruction: "Check the outcome.",
                      supervisor: { launch },
                      evaluateOnCreate: false,
                      watches: [],
                      followUpTargets: [],
                    },
                  },
          },
        ],
      });
    }
    const schedule = (kind: string, percent: number) =>
      scheduler.createAuthorized({
        key: `wake-${kind}-${percent}`,
        timing: { at: now },
        target: { kind: "work", reference: `guarded-${kind}` },
        suspendOnBudget: { metric: "tokens", period: "day", percent },
      });
    for (const [kind, percent] of [
      ["agent", 60],
      ["supervisor", 80],
    ] as const) {
      const guarded = await schedule(kind, percent);
      await scheduler.tick(1);
      expect(scheduler.inspect(guarded.id)?.schedule).toMatchObject({
        enabled: false,
        lastSuspension: { budget: { used: String(percent) } },
      });
      await scheduler.tick(1);
      expect(scheduler.inspect(guarded.id)?.occurrences[0]).toMatchObject({
        state: "skipped",
        detail: "automation_budget_handoff_closed",
      });
      const rejected = dispatcher.inspect(`guarded-${kind}`)?.runs[0];
      expect(rejected).toMatchObject({
        state: "rejected",
        detail: "automation_project_budget_reached",
      });
      if (!rejected)
        throw new Error("Expected the retained rejected Work execution.");
      const view = await work.inspect(rejected.key);
      expect(view?.attempt.reference).toBeNull();
      if (kind === "supervisor" && view)
        expect(supervision.lookup(view.attempt.workflowKey)).toBeNull();
      now++;
      expect(await scheduler.tick(1)).toBe(0);
      expect(scheduler.inspect(guarded.id)?.occurrences[0]).toMatchObject({
        state: "skipped",
        detail: "automation_budget_handoff_closed",
      });
    }
    expect(assigned).not.toHaveBeenCalled();
    const ledger = openPrivateDatabase(root, "sentinel.sqlite3");
    try {
      expect(
        ledger.prepare("SELECT state FROM conversation_provider_starts").all(),
      ).toEqual([{ state: "unsubmitted" }]);
    } finally {
      ledger.close();
    }
    expect(await effects(profiles.work)).toMatchObject({ threads: 0 });
    // The two rejected schedules can outlive the initial allowance sample.
    // Have the owner obtain fresh evidence before attempting a real launch.
    await execute(paths.python, [
      "-B",
      "-c",
      `import sys
from pathlib import Path
from agent_manager import Manager
root = Path(sys.argv[1])
manager = Manager("codex", config=root / "provider.toml", root=root / "agent-manager")
budget = manager.budget("work", refresh=True, cwd=root / "workspace")
assert budget["status"] in ("ok", "partial"), budget["status"]`,
      root,
    ]);
    for (const kind of ["agent", "supervisor"] as const) {
      const allowed = await schedule(kind, 95);
      await scheduler.tick(1);
      const admitted = scheduler.inspect(allowed.id)?.occurrences[0];
      const detail = dispatcher.inspect(`guarded-${kind}`)?.runs[0]?.detail;
      expect(
        admitted,
        JSON.stringify({ kind, detail, admitted }),
      ).toMatchObject({
        state: "admitted",
      });
      now++;
    }
    expect(assigned).toHaveBeenCalledTimes(1);
    expect(await effects(profiles.work)).toMatchObject({ threads: 1 });
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("preserves ancestry from a conversation receipt through a delegated Work report", {
  timeout: windows ? 230_000 : 90_000,
}, async (context) => {
  const paths = fixturePaths();
  const workPython = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
  if (!paths || !workPython) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "lineage-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, manager, admin } =
      await startProviderFixture(root, paths, cleanup, [
        "automation.create",
        "automation.dispatch",
        "conversation.inspect_operation",
        "delegation.inspect_operation",
        "operations.events",
        "operations.list",
        "work.run",
      ]);
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "3",
      "--reason",
      "Allow three independently qualified fixture executions.",
    );
    const options = {
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    };
    const policy = new SentinelPolicy(options);
    let startCalls = 0;
    let assignmentCalls = 0;
    let assignmentFailure: string | undefined;
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "start")
          return async (input: Parameters<ManagerHost["start"]>[0]) => {
            const receipt = await target.start(input);
            if (++startCalls === 1)
              throw new ManagerHostError(
                "host_unavailable",
                "The accepted start reply was lost.",
                true,
              );
            return receipt;
          };
        if (name === "delegateConversation")
          return async (
            input: Parameters<ManagerHost["delegateConversation"]>[0],
          ) => {
            const first = ++assignmentCalls === 1;
            const receipt = await target
              .delegateConversation(input)
              .catch((error) => {
                assignmentFailure =
                  error instanceof ManagerHostError
                    ? error.code
                    : "unexpected_error";
                throw error;
              });
            if (first)
              throw new ManagerHostError(
                "host_unavailable",
                "The accepted assignment reply was lost.",
                true,
              );
            return receipt;
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const database = join(root, "work-manager.sqlite3");
    const { stdout } = await execute(workPython, [
      "-B",
      fileURLToPath(new URL("./fixtures/work-manager.py", import.meta.url)),
      database,
      "seed",
    ]);
    const seed = JSON.parse(stdout);
    const workManager = localWorkManager({
      python: workPython,
      database,
      workspaceId: seed.workspace,
      actorId: seed.actor,
    });
    const stateDirectory = join(root, "controller");
    const scope = "automation:managed-receipt-lineage";
    let now = Date.now();
    const controllers: (() => void)[] = [];
    const closeControllers = () => {
      while (controllers.length) controllers.pop()?.();
    };
    cleanup.unshift(closeControllers);
    const openControllers = async (legacyStart = false) => {
      const local = {
        owner,
        workspace,
        stateDirectory,
        policy,
        accessPolicy: policy,
      };
      const conversation = await ConversationService.open({
        ...local,
        quotaMaxAge: 180,
      });
      controllers.push(() => conversation.close());
      const delegation = await DelegationService.open(local);
      controllers.push(() => delegation.close());
      const work = new WorkService({
        directory: stateDirectory,
        scope,
        workManager,
        policy,
        agent: { id: delegation.scheduledRoute, service: delegation },
      });
      controllers.push(() => work.close());
      const dispatcher = new WorkDispatcher({
        directory: stateDirectory,
        scope,
        workManager,
        work,
        policy,
        now: () => now,
      });
      controllers.push(() => dispatcher.close());
      const operations = new OperationManagement({
        directory: stateDirectory,
        scope,
        accessPolicy: policy,
        sources: [
          conversationOperations(conversation),
          delegationOperations(delegation),
        ],
      });
      controllers.push(() => operations.close());
      const conversationTarget = scheduledConversation({
        scheduledRoute: conversation.scheduledRoute,
        inspectScheduledStart:
          conversation.inspectScheduledStart.bind(conversation),
        revokeScheduledStart:
          conversation.revokeScheduledStart.bind(conversation),
        startScheduled: legacyStart
          ? (input, canDispatch) =>
              conversation.startScheduled(input, canDispatch)
          : conversation.startScheduled.bind(conversation),
      });
      const openScheduler = (authority = policy) =>
        new AutomationService({
          directory: stateDirectory,
          scope,
          now: () => now,
          pollMs: 1,
          policy: authority,
          sources: {
            "conversation-receipt": conversationReceiptSource(conversation),
            "delegation-report": delegationReportSource(delegation),
          },
          targets: {
            conversation: conversationTarget,
            work: scheduledWork(dispatcher),
          },
        });
      const scheduler = openScheduler();
      controllers.push(() => scheduler.close());
      return {
        conversation,
        delegation,
        work,
        dispatcher,
        operations,
        scheduler,
        openScheduler,
      };
    };
    let services = await openControllers(true);
    const profile = profiles.work;
    const launch = {
      provider: "codex" as const,
      environmentId: profile.environmentId,
      model: "fixture-model",
      cwd: workspace,
    };
    const target = {
      kind: "conversation",
      reference: profile.environmentId,
      input: launch,
    };
    const first = await services.scheduler.createAuthorized({
      key: "lineage-parent",
      timing: { at: now },
      target,
    });
    await services.scheduler.tick();
    const [startup] = services.scheduler.inspect(first.id)?.occurrences ?? [];
    assert(startup);
    expect(startup).toMatchObject({ state: "uncertain" });
    const startupKey = `automation:${startup.id}`;
    expect(services.conversation.operationOrigin(startupKey)).toBeUndefined();
    closeControllers();
    services = await openControllers();
    now++;
    await services.scheduler.tick();
    expect(
      await services.conversation.inspectOperation(startupKey),
    ).toMatchObject({
      status: "completed",
      automationOrigin: {
        scope,
        occurrenceId: startup.id,
        lineage: [first.id],
      },
    });
    expect(startCalls).toBe(1);

    await services.dispatcher.createAuthorized({
      key: "approved",
      concurrency: 1,
      onAutomation: true,
      routes: [
        {
          workItemId: seed.agent.id,
          assignment: seed.agent.assignment,
          target: {
            kind: "agent",
            actorId: seed.assignedActor,
            launch: {
              provider: launch.provider,
              environmentId: launch.environmentId,
              cwd: launch.cwd,
            },
          },
        },
      ],
    });
    const second = await services.scheduler.createAuthorized({
      key: "lineage-work",
      event: {
        source: { kind: "conversation-receipt", reference: startupKey },
      },
      target: { kind: "work", reference: "approved" },
    });
    now++;
    await services.scheduler.tick();
    const [wake] = services.scheduler.inspect(second.id)?.occurrences ?? [];
    expect(wake).toMatchObject({
      state: "admitted",
      event: { lineage: [first.id] },
    });
    const [run] = services.dispatcher.inspect("approved")?.runs ?? [];
    assert(run);
    expect(services.work.hasAcceptedAdmission(run.key)).toBe(false);
    expect({ assignmentCalls, assignmentFailure, detail: run.detail }).toEqual({
      assignmentCalls: 1,
      assignmentFailure: undefined,
      detail: null,
    });

    closeControllers();
    services = await openControllers();
    now++;
    await services.scheduler.tick();
    const reference = (await services.work.inspect(run.key))?.attempt.reference;
    if (reference?.schema !== "conductor.work-delegation-ref/v1")
      throw new Error("Work did not recover its original delegation.");
    const { assignmentId, attemptId } = reference;
    expect(assignmentCalls).toBe(1);

    await execute(paths.python, [
      "-c",
      "import runpy, sys; sys.path.insert(0, sys.argv.pop(1)); runpy.run_module('orchestration_mcp', run_name='__main__')",
      join(paths.suite, "mcps", "orchestration", "src"),
      "submit-task-result",
      "--context-file",
      join(
        root,
        "orchestration",
        "task-reports",
        assignmentId,
        attemptId,
        "submit.json",
      ),
      "--arguments",
      JSON.stringify({
        outcome: "completed",
        report: "The fixture Work assignment completed.",
        operation_id: "lineage-carrier-report",
      }),
    ]);
    await expect(
      services.delegation.resultForAttempt(assignmentId, attemptId),
    ).rejects.toMatchObject({ code: "policy_approval_required" });
    await execute(paths.policyPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = {
    "schema_version": 1,
    "id": "delegation-report-access",
    "scope": {"type": "project", "id": "fixture-project"},
    "operation": "delegation.read_report",
    "rules": [{"id": "lineage-report", "effect": "ALLOW", "reason": "Allow repeated reads of the exact fixture report.",
               "when": {"all": [
                   {"field": "resource_id", "op": "eq", "value": sys.argv[2]},
                   {"field": "context.attempt_id", "op": "eq", "value": sys.argv[3]},
               ]}}],
}
current = sentinel.get_policy(policy["id"])
draft = sentinel.save_draft(policy, expected_generation=current["draft_generation"])
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      assignmentId,
      attemptId,
    ]);
    const report = await vi.waitFor(
      async () => {
        const result = await services.delegation.resultForAttempt(
          assignmentId,
          attemptId,
        );
        if (!result.result)
          throw new Error("Waiting for the accepted Carrier report.");
        return { ...result, result: result.result };
      },
      { timeout: 12_000 },
    );
    expect(report.automationOrigin).toMatchObject({
      lineage: [first.id, second.id],
    });
    await expect(
      services.delegation.resultForAttempt(assignmentId, randomUUID()),
    ).rejects.toMatchObject({ code: "receipt_mismatch" });
    const projected = operationEventSource(services.operations);
    for (const [key, lineage] of [
      [startupKey, [first.id]],
      [reference.key, [first.id, second.id]],
    ] as const) {
      const view = (
        await services.operations.readList({
          kind: key === startupKey ? "conversation" : "delegation",
        })
      ).operations.find((candidate) => candidate.key === key);
      if (!view)
        throw new Error("Expected the retained receipt in operation history.");
      const page = await projected.observe(
        projected.validate({
          kind: "conductor-operation",
          reference: view.id,
        }),
        null,
      );
      expect(page.events.length).toBeGreaterThan(0);
      expect(page.events.map((event) => event.lineage)).toEqual(
        page.events.map(() => lineage),
      );
    }

    const event = {
      source: {
        kind: "delegation-report",
        reference: assignmentId,
        input: { attemptId },
      },
    };
    const revision = {
      id: first.id,
      expectedRevision: first.revision,
      timing: null,
      event,
    };
    const pending = await services.scheduler
      .reviseAuthorized(revision)
      .catch((error) => error);
    expect(pending).toMatchObject({ code: "policy_approval_required" });
    const approvalUrl = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
    const headers = { authorization: `Bearer ${sentinel.operator}` };
    const pendingResponse = await fetch(approvalUrl, { headers });
    expect(pendingResponse.status).toBe(200);
    const approval = reviewedOperation(await pendingResponse.json());
    expect(
      (
        await fetch(`${approvalUrl}/review`, {
          method: "POST",
          headers: { ...headers, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    const operator = services.openScheduler(
      new SentinelPolicy({
        ...options,
        approval: {
          operationKey: approval.operationKey,
          approvalId: approval.approvalId,
        },
      }),
    );
    try {
      await operator.reviseAuthorized(revision);
    } finally {
      operator.close();
    }
    const independent = await services.scheduler.createAuthorized({
      key: "lineage-unrelated",
      event,
      target,
    });
    now++;
    await services.scheduler.tick();
    const feedback = services.scheduler
      .inspect(first.id)
      ?.occurrences.find(({ event }) => event);
    if (!feedback) throw new Error("Expected a retained feedback event.");
    expect(feedback).toMatchObject({
      state: "skipped",
      receipt: { reason: "event_feedback_loop" },
      event: {
        id: String(report.result.carrierMessageId),
        lineage: [first.id, second.id],
      },
    });
    expect(
      services.scheduler.inspectOccurrence(feedback.id)?.policyDecisionId,
    ).toBeUndefined();
    const started =
      services.scheduler.inspect(independent.id)?.occurrences ?? [];
    assert(started[0]);
    expect(started).toMatchObject([
      { state: "admitted", ownerState: "settled" },
    ]);
    expect(
      services.conversation.operationOrigin(`automation:${started[0].id}`),
    ).toMatchObject({ lineage: [first.id, second.id, independent.id] });
    expect(await effects(profile)).toMatchObject({ threads: 3 });
    expect(startCalls).toBe(2);
    expect(assignmentCalls).toBe(1);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("rechecks the source conversation receipt before starting a scheduled conversation", {
  timeout: windows ? 120_000 : 65_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "cr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, manager, admin } =
      await startProviderFixture(root, paths, cleanup, [
        "automation.create",
        "automation.dispatch",
      ]);
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "2",
      "--reason",
      "Allow the source chat and one scheduled fixture chat.",
    );
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    });
    const service = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "conversation"),
      policy,
      accessPolicy: policy,
      quotaMaxAge: 180,
    });
    cleanup.unshift(() => service.close());
    const profile = profiles.work;
    const input = {
      provider: "codex" as const,
      environmentId: profile.environmentId,
      cwd: workspace,
      model: "fixture-model",
    };
    const parent = await service.start({
      operationId: "receipt-parent",
      ...input,
    });
    expect(parent).toMatchObject({ status: "completed" });
    const configure = (effect: "ALLOW" | "DENY", generation: number) =>
      execute(paths.policyPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = {
    "schema_version": 1, "id": "fixture-conversation-receipt", "operation": "conversation.inspect_operation",
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{"id": "receipt-source", "effect": sys.argv[2], "reason": "Set the source receipt grant.",
               "when": {"field": "resource_id", "op": "eq", "value": sys.argv[4]}}],
}
draft = sentinel.save_draft(policy, expected_generation=int(sys.argv[3]))
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        effect,
        String(generation),
        parent.operationId,
      ]);
    await configure("DENY", 0);
    let now = Date.now();
    let revoke = true;
    const scheduler = new AutomationService({
      directory: join(root, "automation"),
      scope: "automation:conversation-receipts",
      now: () => now,
      pollMs: 1,
      sources: { "conversation-receipt": conversationReceiptSource(service) },
      targets: { conversation: scheduledConversation(service) },
      policy: {
        async authorize(request) {
          const decision = await policy.authorize(request);
          if (revoke && request.operation === "automation.dispatch") {
            revoke = false;
            await configure("DENY", 2);
          }
          return decision;
        },
      },
    });
    cleanup.unshift(() => scheduler.close());
    const schedule = (key: string) =>
      scheduler.createAuthorized({
        key,
        event: {
          source: {
            kind: "conversation-receipt",
            reference: parent.operationId,
          },
        },
        target: { kind: "conversation", reference: input.environmentId, input },
      });
    const initial = await schedule("via-conversation-receipt");
    expect(await scheduler.tick()).toBe(0);
    expect(scheduler.inspect(initial.id)).toMatchObject({
      sourceDetail: "policy_denied",
      occurrences: [],
    });
    await configure("ALLOW", 1);
    now++;
    await scheduler.tick();
    expect(scheduler.inspect(initial.id)?.occurrences).toMatchObject([
      {
        state: "skipped",
        detail: "event_source_revoked",
        event: { data: { operationId: parent.operationId } },
      },
    ]);
    expect(await effects(profile)).toMatchObject({ threads: 1 });

    await configure("ALLOW", 3);
    const restored = await schedule("via-restored-receipt");
    now++;
    await scheduler.tick();
    expect(scheduler.inspect(restored.id)?.occurrences).toMatchObject([
      {
        state: "admitted",
        ownerState: "settled",
        receipt: {
          operationId: expect.stringMatching(/^automation:/),
          conversationId: expect.any(String),
        },
      },
    ]);
    expect(scheduler.inspect(initial.id)?.occurrences).toMatchObject([
      { state: "skipped", detail: "event_source_revoked" },
    ]);
    expect(await effects(profile)).toMatchObject({ threads: 2 });
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("blocks a scheduled Codex launch when project spend reaches its guard during provider reservation", {
  timeout: windows ? 120_000 : 65_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "bp-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, manager, admin } =
      await startProviderFixture(root, paths, cleanup, [
        "automation.create",
        "automation.dispatch",
      ]);
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "1",
      "--reason",
      "Require release of the unused provider slot before the next launch.",
    );
    const { stdout } = await execute(paths.policyPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
s.set_daily_token_budget("fixture-project", 100)
run = s.evaluate({"schema_version": 1, "operation": "job.run",
    "project_id": "fixture-project", "actor_id": "fixture-actor", "resource_id": "meter-fixture",
    "context": {"conductor_operation": "workflow.submit"}})
assert run["effect"] == "ALLOW", run
decision = run["decision_id"]
s.ingest_event({"schema_version": 1, "decision_id": decision,
                "event_id": "budget-source", "sequence": 1, "kind": "started"})
print(decision)
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    });
    const sealOwner = manager.cancelPendingConversationStart.bind(manager);
    const seal = vi
      .spyOn(manager, "cancelPendingConversationStart")
      .mockImplementationOnce(async (input) => {
        await sealOwner(input);
        throw new ManagerHostError(
          "host_unavailable",
          "The owner seal reply was lost.",
          true,
        );
      });
    const starts = vi.spyOn(manager, "start");
    cleanup.unshift(() => {
      starts.mockRestore();
      seal.mockRestore();
    });
    const service = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "conversation"),
      policy,
      quotaMaxAge: 180,
    });
    cleanup.unshift(() => service.close());
    let now = Date.now();
    const open = () =>
      new AutomationService({
        directory: join(root, "automation"),
        scope: "automation:conversation-budget-handoff",
        now: () => now,
        pollMs: 1,
        policy,
        targets: { conversation: scheduledConversation(service) },
      });
    let scheduler = open();
    cleanup.unshift(() => scheduler.close());
    const target = {
      kind: "conversation",
      reference: profiles.work.environmentId,
      input: {
        provider: "codex",
        environmentId: profiles.work.environmentId,
        cwd: workspace,
        model: "fixture-model",
      },
    };
    const schedule = await scheduler.createAuthorized({
      key: "guarded-scheduled-codex",
      timing: { at: now },
      target,
      suspendOnBudget: { metric: "tokens", period: "day", percent: 60 },
    });
    const reserve = policy.reserveConversationProviderStart.bind(policy);
    const metered = vi
      .spyOn(policy, "reserveConversationProviderStart")
      .mockImplementationOnce(async (request) => {
        const result = await reserve(request);
        expect(result?.state).toBe("reserved");
        const metering = await fetch(`${sentinel.url}/v1/token-usage`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.meter}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            schema_version: 1,
            decision_id: stdout.trim(),
            receipt_id: "provider-reserved-then-project-spend",
            input_tokens: 60,
            output_tokens: 0,
          }),
        });
        expect(metering.status).toBe(200);
        return result;
      });
    cleanup.unshift(() => metered.mockRestore());
    await scheduler.tick(1);
    const reservation = metered.mock.calls[0]?.[0];
    if (!reservation)
      throw new Error("Expected a staged provider reservation.");
    const { scope, route, key } = reservation;
    const state = () =>
      policy.conversationProviderRequirement({ scope, route, key });
    const blocked = () => scheduler.inspect(schedule.id);
    expect(blocked()).toMatchObject({
      schedule: {
        enabled: false,
        lastSuspension: {
          budget: { state: "reached", used: "60", limit: "100" },
        },
      },
      occurrences: [
        {
          state: "skipped",
          detail: "automation_budget_handoff_cleanup",
          receipt: { reason: "automation_project_budget_reached" },
        },
      ],
    });
    expect(starts).not.toHaveBeenCalled();
    expect(await state()).toMatchObject({ reservation_state: "reserved" });
    await scheduler.tick(1);
    expect(seal).toHaveBeenCalledTimes(1);
    expect(blocked()?.occurrences[0]?.detail).toBe(
      "automation_budget_handoff_cleanup",
    );
    scheduler.close();
    scheduler = open();
    now++;
    await scheduler.tick(1);
    expect(blocked()?.occurrences[0]).toMatchObject({
      state: "skipped",
      detail: "automation_budget_handoff_closed",
      receipt: { reason: "automation_project_budget_reached" },
    });
    expect(await state()).toMatchObject({ reservation_state: "unsubmitted" });
    expect(starts).not.toHaveBeenCalled();
    expect(await effects(profiles.work)).toMatchObject({ threads: 0 });

    const replacement = await scheduler.createAuthorized({
      key: "unguarded-scheduled-codex",
      timing: { at: now },
      target,
    });
    await scheduler.tick(1);
    expect(scheduler.inspect(replacement.id)?.occurrences[0]).toMatchObject({
      state: "admitted",
      ownerState: "settled",
      receipt: { conversationId: expect.any(String) },
    });
    expect(starts).toHaveBeenCalledTimes(1);
    expect(await effects(profiles.work)).toMatchObject({ threads: 1 });
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test.for(["webhook", "deadline", "source grant"] as const)(
  "revokes exact webhook-scheduled Codex starts and recovers their payer receipts (%s)",
  {
    timeout: windows ? 180_000 : 85_000,
  },
  exerciseScheduledStartRevocation,
);

async function exerciseScheduledStartRevocation(
  mode: "webhook" | "deadline" | "source grant",
  context: TestContext,
) {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "wr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, manager, admin } =
      await startProviderFixture(root, paths, cleanup, [
        "automation.create",
        "automation.dispatch",
      ]);
    await admin(
      "budget",
      "automation-capacity",
      "set",
      project,
      "--maximum",
      "1",
      "--reason",
      "Use one shared automation claim.",
    );
    const capacity = async () => {
      const response = await fetch(`${sentinel.url}/v1/automation-capacity`, {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      });
      expect(response.status).toBe(200);
      return response.json();
    };
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    });
    const scope = "automation:revoked-webhook";
    let secret = randomBytes(32);
    let now = Date.now();
    const reason =
      mode === "deadline" ? "admission_expired" : "event_source_revoked";
    const revoke = () => {
      if (mode === "deadline") now += 1_000;
      else secret = randomBytes(32);
    };
    let loseSealReply = true;
    let loseStartReply = true;
    const seals: string[] = [];
    const starts: string[] = [];
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "cancelPendingConversationStart")
          return async (
            input: Parameters<ManagerHost["cancelPendingConversationStart"]>[0],
          ) => {
            seals.push(input.operationId);
            const receipt = await target.cancelPendingConversationStart(input);
            if (loseSealReply) {
              loseSealReply = false;
              throw new ManagerHostError(
                "host_unavailable",
                "The owner seal reply was lost.",
                true,
              );
            }
            return receipt;
          };
        if (name === "start")
          return async (input: Parameters<ManagerHost["start"]>[0]) => {
            expect(input.expectedStartRoute?.operation_id).toBe(
              input.operationId,
            );
            starts.push(input.operationId);
            const receipt = await target.start(input);
            if (loseStartReply) {
              loseStartReply = false;
              throw new ManagerHostError(
                "host_unavailable",
                "The successful start reply was lost.",
                true,
              );
            }
            return receipt;
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const service = await ConversationService.open({
      owner,
      workspace,
      stateDirectory: join(root, "conversation"),
      policy,
      quotaMaxAge: 180,
    });
    cleanup.unshift(() => service.close());
    const directory = join(root, "automation");
    const inbox = new WebhookInbox({
      directory,
      scope,
      now: () => now,
      channels: () => ({ events: secret.toString("hex") }),
    });
    cleanup.unshift(() => inbox.close());
    const webhook = inbox.source();
    const openAutomation = () =>
      new AutomationService({
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        policy,
        sources: {
          webhook:
            mode === "source grant"
              ? {
                  validate: webhook.validate,
                  observe: webhook.observe,
                  async authorizeDispatch(source, eventId) {
                    return webhook.dispatchAllowed?.(source, eventId) === true;
                  },
                }
              : webhook,
        },
        targets: { conversation: scheduledConversation(service) },
      });
    let scheduler = openAutomation();
    cleanup.unshift(() => scheduler.close());
    const schedule = await scheduler.createAuthorized({
      key: "start-from-webhook",
      ...(mode === "deadline" && { admissionTimeoutSeconds: 1 }),
      event: { source: { kind: "webhook", reference: "events" } },
      target: {
        kind: "conversation",
        reference: profiles.work.environmentId,
        input: {
          provider: "codex",
          environmentId: profiles.work.environmentId,
          cwd: workspace,
          model: "fixture-model",
        },
      },
    });
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "1",
      "--reason",
      "Allow one start on the webhook's verified payer.",
    );
    const post = (eventId: string) => {
      const body = Buffer.from(
        JSON.stringify({
          version: 1,
          id: eventId,
          type: "start",
          payload: null,
        }),
      );
      const timestamp = String(Math.floor(now / 1000));
      const signature = createHmac("sha256", secret)
        .update(`conductor.webhook.v1\nevents\n${timestamp}\n`)
        .update(body)
        .digest("hex");
      inbox.accept("events", timestamp, `v1=${signature}`, body);
    };
    const tick = async (eventId: string) => {
      now++;
      await scheduler.tick();
      return scheduler
        .inspect(schedule.id)
        ?.occurrences.find(({ event }) => event?.id === eventId);
    };
    const reserve = policy.reserveConversationProviderStart.bind(policy);
    const authorization = vi.spyOn(policy, "authorize");
    cleanup.unshift(() => authorization.mockRestore());
    const recordStart = policy.recordConversationProviderStart.bind(policy);
    let delayRelease = true;
    const settlement = vi
      .spyOn(policy, "recordConversationProviderStart")
      .mockImplementation(async (...args) => {
        if (!args[1] && delayRelease) {
          throw new SentinelPolicyError(
            "policy_unavailable",
            "Sentinel release was unavailable.",
          );
        }
        return recordStart(...args);
      });
    cleanup.unshift(() => settlement.mockRestore());
    type Address = Omit<
      Parameters<typeof reserve>[0],
      "decision_id" | "provider_start"
    >;
    const reservations: Address[] = [];
    let interrupt: "reserve-reply" | "before-start" | undefined =
      "reserve-reply";
    const spy = vi
      .spyOn(policy, "reserveConversationProviderStart")
      .mockImplementation(async (request) => {
        const result = await reserve(request);
        if (result?.state === "reserved") {
          const {
            decision_id: _decision,
            provider_start: _proof,
            ...address
          } = request;
          reservations.push(address);
          if (interrupt === "reserve-reply") {
            interrupt = undefined;
            throw new SentinelPolicyError(
              "policy_unavailable",
              "The payer reservation response was lost.",
            );
          }
          if (interrupt === "before-start") {
            interrupt = undefined;
            revoke();
          }
        }
        return result;
      });
    cleanup.unshift(() => spy.mockRestore());

    post("lost-reservation");
    const lost = await tick("lost-reservation");
    assert(reservations[0]);
    expect(lost).toMatchObject({ state: "uncertain" });
    expect(await capacity()).toMatchObject({
      active: [{ operation_key: `automation:${lost?.id}` }],
    });
    expect(
      await policy.conversationProviderRequirement(reservations[0]),
    ).toMatchObject({
      reservation_state: "reserved",
    });
    revoke();
    scheduler.close();
    scheduler = openAutomation();
    expect(await tick("lost-reservation")).toMatchObject({
      id: lost?.id,
      state: "uncertain",
    });
    expect(await tick("lost-reservation")).toMatchObject({
      id: lost?.id,
      state: "uncertain",
      detail: "provider_start_settlement_pending",
    });
    expect(await capacity()).toMatchObject({
      active: [{ operation_key: `automation:${lost?.id}` }],
    });
    expect(
      await policy.conversationProviderRequirement(reservations[0]),
    ).toMatchObject({
      reservation_state: "reserved",
    });
    delayRelease = false;
    expect(await tick("lost-reservation")).toMatchObject({
      id: lost?.id,
      state: "skipped",
      receipt: { reason },
    });
    expect(await capacity()).toMatchObject({ maximum: 1, active: [] });
    expect(
      await policy.conversationProviderRequirement(reservations[0]),
    ).toMatchObject({
      reservation_state: "unsubmitted",
    });

    interrupt = "before-start";
    post("revoked-at-handoff");
    expect(await tick("revoked-at-handoff")).toMatchObject({
      state: "skipped",
      receipt: { reason },
    });
    assert(reservations[1]);
    expect(
      await policy.conversationProviderRequirement(reservations[1]),
    ).toMatchObject({
      reservation_state: "unsubmitted",
    });
    expect(seals).toEqual(reservations.map(({ key }) => key));
    expect(starts).toEqual([]);
    expect(await effects(profiles.work)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });

    post("accepted-before-revocation");
    const accepted = await tick("accepted-before-revocation");
    assert(reservations[2]);
    expect(accepted).toMatchObject({ state: "uncertain" });
    revoke();
    expect(await tick("accepted-before-revocation")).toMatchObject({
      id: accepted?.id,
      state: "admitted",
      receipt: {
        ownerOperationId: reservations[2].key,
        conversationId: expect.any(String),
      },
    });
    expect(await capacity()).toMatchObject({ active: [] });
    expect(
      await policy.conversationProviderRequirement(reservations[2]),
    ).toMatchObject({
      reservation_state: "started",
    });
    expect(starts).toEqual([reservations[2].key]);
    expect(await effects(profiles.work)).toEqual({
      threads: 1,
      turns: 0,
      rejected: 0,
    });
    const startupDecisions = authorization.mock.calls
      .map(([request]) => request)
      .filter(({ operation }) => operation === "conversation.start");
    expect(startupDecisions).toHaveLength(3);
    expect(startupDecisions).toEqual(
      Array.from({ length: 3 }, () =>
        expect.objectContaining({
          context: expect.objectContaining({ source: "scheduled" }),
        }),
      ),
    );
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
}

test.for(["conversation", "assignment"] as const)(
  "recovers exact independent approval for a guarded Codex start waiting on its payer (%s)",
  {
    timeout: windows ? 180_000 : 85_000,
  },
  exerciseReviewedStart,
);

async function exerciseReviewedStart(
  kind: "conversation" | "assignment",
  context: TestContext,
) {
  const delegated = kind === "assignment";
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "ap-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  const services: (ConversationService | DelegationService)[] = [];
  try {
    const { marker, sentinel, workspace, profiles, manager, admin } =
      await startProviderFixture(root, paths, cleanup);
    const publishReviewRule = (reason: string) =>
      execute(paths.policyPython, [
        "-c",
        `
from pathlib import Path
import sys
from sentinel import Sentinel

sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
policy_id = "fixture-provider-start-" + sys.argv[4]
current = sentinel.get_policy(policy_id)
document = current["draft"]
document["rules"] = [document["rules"][0], {
    "id": "independent-start", "effect": "REQUIRE_APPROVAL",
    "reason": sys.argv[3], "independent_reviewer": True,
    "when": {"field": "context.environment_id", "op": "eq", "value": sys.argv[2]},
}]
draft = sentinel.save_draft(document, expected_generation=current["draft_generation"])
sentinel.publish(policy_id, expected_generation=draft["draft_generation"])
`,
        root,
        profiles.peer.environmentId,
        reason,
        delegated ? "delegation-assign" : "conversation-start",
      ]);
    await publishReviewRule("Review this managed start independently.");

    const launch = (operationId: string, environmentId: string) => ({
      operationId,
      environmentId,
      provider: "codex" as const,
      cwd: workspace,
      model: "fixture-model",
    });
    const open = async (approval?: {
      operationKey: string;
      approvalId: string;
    }) => {
      const options = {
        owner: manager,
        workspace,
        stateDirectory: join(root, "approval-starts"),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: "fixture-actor",
          token: sentinel.client,
          approval,
        }),
        quotaMaxAge: 180,
      };
      if (delegated) {
        const service = await DelegationService.open(options);
        services.push(service);
        return {
          start: (input: ReturnType<typeof launch> & { title?: string }) =>
            service.assign({
              ...input,
              objective: "Deliver one reviewed turn.",
            }),
        };
      }
      const service = await ConversationService.open(options);
      services.push(service);
      return service;
    };
    const ordinary = await open();
    expect(
      await ordinary.start(
        launch("existing-payer-start", profiles.work.environmentId),
      ),
    ).toMatchObject({ status: "completed" });
    const first = launch("reviewed-start", profiles.peer.environmentId);
    const second = launch(
      "reviewed-before-change",
      profiles.peer.environmentId,
    );
    const review = async (request: typeof first) => {
      const needed = await ordinary.start(request).catch((error) => error);
      expect(needed).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      const approvalId = needed.decision.approval_id as string;
      const reply = await fetch(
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
      expect(reply.status).toBe(200);
      return { operationKey: request.operationId, approvalId };
    };
    const firstReview = await review(first);
    const firstAttempt = await open(firstReview);
    await expect(
      firstAttempt.start({ ...first, title: "A different request" }),
    ).rejects.toMatchObject(
      delegated
        ? { code: "conflict" }
        : {
            code: "policy_denied",
            decision: { reason: "approval_request_mismatch" },
          },
    );
    const waiting = {
      status: "pending",
      [delegated ? "childConversationId" : "conversationId"]: null,
      error: { code: "provider_start_waiting" },
    };
    expect(await firstAttempt.start(first)).toMatchObject(waiting);
    const secondAttempt = await open(await review(second));
    expect(await secondAttempt.start(second)).toMatchObject(waiting);
    const recovered = await open(firstReview);
    expect(await recovered.start(first)).toMatchObject(waiting);
    expect(await effects(profiles.peer)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });

    await writeFile(marker, "");
    const completed = await recovered.start(first);
    expect(completed).toMatchObject({
      status: "completed",
      [delegated ? "childConversationId" : "conversationId"]:
        expect.any(String),
    });
    expect(await recovered.start(first)).toEqual(completed);
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: delegated ? 1 : 0,
      rejected: 0,
    });

    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "2",
      "--reason",
      "Leave capacity for policy revalidation.",
    );
    await publishReviewRule("Apply the revised independent startup review.");
    await expect(secondAttempt.start(second)).rejects.toMatchObject({
      code: "policy_denied",
      decision: { reason: "approval_policy_changed" },
    });
    expect(await recovered.start(first)).toEqual(completed);
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: delegated ? 1 : 0,
      rejected: 0,
    });
  } finally {
    for (const service of services.reverse()) service.close();
    await cleanIntegrationFixture(root, cleanup);
  }
}

const supervisionQueueCases = [
  "receipt recovery",
  "manual CLI",
  "standalone tick",
  "classified release",
  "paused monitor",
] as const;
test.for(supervisionQueueCases)(
  "preserves supervision ancestry through native queue delivery and %s",
  {
    timeout: windows ? 180_000 : 65_000,
  },
  exerciseSupervisionQueue,
);

async function exerciseSupervisionQueue(
  route: (typeof supervisionQueueCases)[number],
  context: TestContext,
) {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "sq-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  const controllers: (() => void)[] = [];
  const closeControllers = () => {
    while (controllers.length) controllers.pop()?.();
  };
  const releaseTarget = () => writeFile(join(root, "release-first-turn"), "");
  const releaseSupervisor = () =>
    writeFile(join(root, "release-supervision-turn"), "");
  try {
    const { sentinel, workspace, profiles, manager, admin, descriptor } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        [
          "conversation.send",
          "conversation.queue",
          "conversation.queue_dispatch",
          "supervision.create",
          "supervision.wake",
          "supervision.evaluate",
          "supervision.queue",
          "supervision.follow_up",
          "supervision.steer",
          "conversation.steer",
          "supervision.pause",
        ],
        ["--hold-first-turn", "--hold-supervision-evaluation"],
      );
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "3",
      "--reason",
      "Allow the target, supervisor, and observer to use the same fixture payer.",
    );
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    });
    let dispatches = 0;
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "dispatchQueue")
          return async (input: Parameters<ManagerHost["dispatchQueue"]>[0]) => {
            dispatches++;
            await target.dispatchQueue(input);
            throw new ManagerHostError(
              "host_unavailable",
              "Drop the accepted queue dispatch reply.",
              true,
            );
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const directory = join(root, "supervision");
    const scope = `supervision:${hash((await openWorkspaceScope(workspace)).scope)}`;
    const cli = (name: string, input: object, env: NodeJS.ProcessEnv = {}) =>
      spawnSync(
        process.execPath,
        [
          fileURLToPath(
            new URL(
              "../packages/orchestration/supervision/dist/cli.js",
              import.meta.url,
            ),
          ),
          name,
        ],
        {
          env: {
            ...process.env,
            CONDUCTOR_STATE_DIR: directory,
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_AUTHORITY: "standalone",
            CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_PROJECT: project,
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
            ...env,
          },
          input: JSON.stringify(input),
          encoding: "utf8",
          timeout: windows ? 25_000 : 8_000,
        },
      );
    let now = 100;
    const open = async () => {
      let supervision: SupervisionService;
      const conversations = await ConversationService.open({
        owner,
        workspace,
        stateDirectory: directory,
        policy,
        quotaMaxAge: 180,
        supervisedQueueAuthority: (id) =>
          supervision.authorizeQueuedFollowup(id),
      });
      controllers.push(() => conversations.close());
      supervision = new SupervisionService({
        directory,
        scope,
        policy,
        conversations,
      });
      controllers.push(() => supervision.close());
      const scheduler = new AutomationService({
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        targets: {
          supervision: scheduledSupervision(supervision, "monitor-fixture"),
        },
        sources: {
          "conversation-receipt": conversationReceiptSource(conversations),
        },
      });
      controllers.push(() => scheduler.close());
      return { conversations, supervision, scheduler };
    };
    let services = await open();
    const classified = route === "classified release";
    const source = classified ? join(workspace, "reviewer") : workspace;
    if (classified) {
      await mkdir(source);
      await writeFile(join(source, ".fixture-model"), "fixture-model");
    }
    const routes = join(root, "routes.json");
    const grant = (includeSender: boolean) =>
      writeFile(
        routes,
        JSON.stringify({
          workspaces: (includeSender ? [workspace, source] : [workspace]).map(
            (cwd) => ({
              projectId: project,
              workingDirectory: hash(cwd),
              classification: "internal",
              destinations: [
                {
                  ownerRoute: manager.routeId,
                  provider: "codex",
                  environmentId: profiles.work.environmentId,
                },
              ],
            }),
          ),
        }),
      );
    const start = (operationId: string, cwd = workspace) =>
      services.conversations.start({
        operationId,
        provider: "codex",
        environmentId: profiles.work.environmentId,
        cwd,
        ...(classified && { model: "fixture-model" }),
      });
    const target = (await start("target")).conversationId;
    const supervisor = (await start("supervisor", source)).conversationId;
    const observer = (await start("observer")).conversationId;
    if (!target || !supervisor || !observer)
      throw new Error("Expected the native conversations.");
    const firstTurn = await services.conversations.send({
      operationId: "preceding-turn",
      conversationId: target,
      text: "metered:first",
    });
    if (!firstTurn.turnId) throw new Error("Expected the target turn.");
    const mandate = {
      title: "Review the native turn",
      instruction: "Review the target and queue a follow-up.",
      allowSteering: classified,
      supervisor: { conversationId: supervisor },
      followUpTargets: [target],
      evaluateOnCreate: false,
    };
    const { monitor } = await services.supervision.create({
      key: "queue-monitor",
      mandate,
    });
    const wake = (reference: string, expectedRevision: number) => ({
      kind: "supervision",
      reference,
      input: { expectedRevision },
    });
    const schedule = services.scheduler.create({
      key: "begin-queue-review",
      target: wake(monitor.id, monitor.revision),
      timing: { at: now },
    });
    await services.scheduler.tick();
    const active = await vi.waitFor(
      async () => {
        await services.supervision.tick();
        const { evaluation } = services.supervision.inspect(monitor.id);
        if (!evaluation?.turnId)
          throw new Error("Waiting for the active supervisor turn.");
        return { evaluationId: evaluation.id, turnId: evaluation.turnId };
      },
      { timeout: windows ? 25_000 : 8_000, interval: 100 },
    );
    const actor = {
      monitorId: monitor.id,
      conversationId: supervisor,
      ...active,
    };
    const queued = {
      kind: "queue" as const,
      key: "enqueue",
      conversationId: target,
      turnId: firstTurn.turnId,
      text: "Review the result.",
      mode: "after_turn" as const,
    };
    if (classified) {
      await grant(false);
      vi.stubEnv("CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE", routes);
      const message = {
        key: "direct",
        conversationId: target,
        text: "Check the result.",
      };
      await expect(
        services.supervision.followUp(actor, message),
      ).rejects.toMatchObject({ code: "data_classification_denied" });
      await expect(
        services.supervision.steer(actor, {
          ...message,
          key: "steer",
          kind: "steer",
          turnId: firstTurn.turnId,
        }),
      ).rejects.toMatchObject({ code: "data_classification_denied" });
      await expect(
        services.supervision.queueFollowUp(actor, queued),
      ).rejects.toMatchObject({ code: "data_classification_denied" });
      await grant(true);
    }
    const action = await services.supervision.queueFollowUp(actor, queued);
    if (
      !action.receipt ||
      !("queueId" in action.receipt) ||
      !action.receipt.queueId
    )
      throw new Error("Expected an accepted supervised enqueue.");
    const queueId = action.receipt.queueId;
    const origin = { scheduleId: schedule.id, lineage: [schedule.id] };
    expect(services.conversations.operationOrigin(action.id)).toMatchObject(
      origin,
    );
    expect(
      services.conversations.queueDeliveryOrigin(supervisor, queueId),
    ).toBeUndefined();

    await releaseTarget();
    await vi.waitFor(
      async () =>
        expect(
          await manager.inspectQueueAdmission(target, queueId),
        ).toMatchObject({ ready: true }),
      { timeout: windows ? 25_000 : 8_000, interval: 100 },
    );
    if (route !== "receipt recovery") {
      const request = {
        conversationId: target,
        queueOperationId: action.id,
        operationId: "supervised-cli-dispatch",
      };
      const approval: NodeJS.ProcessEnv = {};
      if (classified) {
        await grant(false);
        const denied = cli("queue-dispatch", request);
        expect(denied.status, denied.stderr).toBe(1);
        expect(JSON.parse(denied.stderr)).toMatchObject({
          code: "data_classification_denied",
        });
        expect(
          await manager.inspectQueueAdmission(target, queueId),
        ).toMatchObject({ ready: true });
        await grant(true);
      }
      if (route === "manual CLI" || route === "paused monitor" || classified) {
        await execute(paths.policyPython, [
          "-c",
          `
from importlib.resources import files
from pathlib import Path
import json, sys
from sentinel import Sentinel
sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
rule = json.loads(files("sentinel").joinpath("examples", "supervised-queue-review.json").read_text())
rule["scope"]["id"] = sys.argv[2]
draft = sentinel.save_draft(rule)
sentinel.publish(rule["id"], expected_generation=draft["draft_generation"])
`,
          root,
          project,
        ]);
        const pending = cli("queue-dispatch", request);
        expect(pending.status, pending.stderr).toBe(1);
        const decision = JSON.parse(pending.stderr);
        expect(decision).toMatchObject({
          code: "policy_approval_required",
          approvalId: expect.any(String),
          decisionId: expect.any(String),
        });
        expect(
          await manager.inspectQueueAdmission(target, queueId),
        ).toMatchObject({ ready: true });
        const endpoint = `${sentinel.url}/v1/approvals/${decision.approvalId}`;
        const headers = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        const review = await fetch(endpoint, { headers });
        expect(review.status).toBe(200);
        const shown = await review.json();
        expect(shown).toMatchObject({
          status: "pending",
          request: {
            operation: "conversation.queue_dispatch",
            resource_id: queueId,
            context: {
              followup_kind: "supervision",
              monitor_id: monitor.id,
              evaluation_id: active.evaluationId,
              revision: monitor.revision,
              generation: monitor.generation,
              supervisor_conversation_id: supervisor,
              supervisor_turn_id: active.turnId,
              target_turn_id: firstTurn.turnId,
              queue_id: queueId,
              queue_revision: expect.any(Number),
              queue_text_digest: `sha256:${hash("Review the result.")}`,
            },
          },
        });
        expect(JSON.stringify(shown)).not.toContain("Review the result.");
        if (classified) {
          expect(shown).toMatchObject({
            request: {
              context: {
                working_directory: hash(workspace),
                conversation_data: {
                  classification: "internal",
                  sender_directory: hash(source),
                },
              },
            },
          });
          expect(JSON.stringify(shown)).not.toContain(source);
        }
        const approved = await fetch(`${endpoint}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
        expect(approved.status).toBe(200);
        approval.CONDUCTOR_SENTINEL_APPROVAL_OPERATION = request.operationId;
        approval.CONDUCTOR_SENTINEL_APPROVAL_ID = decision.approvalId;
      }
      if (route === "paused monitor") {
        await services.supervision.applyOperatorControl({
          name: "pause",
          monitorId: monitor.id,
          key: "pause-before-dispatch",
        });
        const blocked = cli("queue-dispatch", request, approval);
        expect(blocked.status, blocked.stderr).toBe(1);
        expect(JSON.parse(blocked.stderr)).toMatchObject({
          code: "authority_revoked",
        });
      }
      let dispatchKey = request.operationId;
      if (route === "manual CLI" || classified) {
        for (const [env, code] of [
          [{ CONDUCTOR_AUTHORITY: "other" }, "not_found"],
          [{ CONDUCTOR_CONNECT_FD: "5" }, "unsupported"],
        ] as const) {
          const denied = cli("queue-dispatch", request, env);
          expect(denied.status, denied.stderr).toBe(1);
          expect(JSON.parse(denied.stderr)).toMatchObject({ code });
        }
        const first = cli("queue-dispatch", request, approval);
        expect(first.status, first.stderr).toBe(0);
        expect(JSON.parse(first.stdout)).toMatchObject({
          status: "accepted",
          automationOrigin: origin,
        });
        await services.supervision.applyOperatorControl({
          name: "pause",
          monitorId: monitor.id,
          key: "pause-after-dispatch",
        });
        const replay = cli("queue-dispatch", request);
        expect(replay.status, replay.stderr).toBe(0);
        expect(JSON.parse(replay.stdout)).toEqual(JSON.parse(first.stdout));
        const wrongTarget = cli("queue-dispatch", {
          ...request,
          conversationId: observer,
        });
        expect(wrongTarget.status, wrongTarget.stderr).toBe(1);
        expect(JSON.parse(wrongTarget.stderr)).toMatchObject({
          code: "not_found",
        });
      } else {
        const tick = cli("tick", {});
        expect(tick.status, tick.stderr).toBe(0);
        const release = (
          await services.conversations.inspectOperation(action.id)
        ).queueRelease;
        if (route === "paused monitor") {
          expect(release).toMatchObject({
            state: "settled",
            detail: "authority_revoked",
          });
          expect(
            await manager.inspectQueueAdmission(target, queueId),
          ).toMatchObject({ ready: true });
          return;
        }
        expect(release).toMatchObject({ state: "dispatched" });
        if (!release) throw new Error("Missing automatic release");
        dispatchKey = release.dispatchKey;
      }
      expect(services.conversations.operationOrigin(dispatchKey)).toMatchObject(
        origin,
      );
      await vi.waitFor(
        async () =>
          expect(await manager.delivery(target, queueId)).toMatchObject({
            outcome: "completed",
          }),
        { timeout: windows ? 25_000 : 8_000, interval: 100 },
      );
      return;
    }
    await services.conversations.reconcileQueue();
    const enqueue = await services.conversations.inspectOperation(action.id);
    const release = enqueue.queueRelease;
    if (!release) throw new Error("Expected the automatic dispatch receipt.");
    expect(release).toMatchObject({ state: "checking_receipt" });
    expect(dispatches).toBe(1);
    expect(
      services.conversations.operationOrigin(release.dispatchKey),
    ).toMatchObject(origin);

    closeControllers();
    // Model an older dispatch row whose accepted enqueue retained the origin.
    const db = openPrivateDatabase(directory, "conversations.sqlite3");
    db.prepare(
      "UPDATE conversation_operations SET automation_origin = NULL WHERE operation_id = ?",
    ).run(release.dispatchKey);
    db.close();
    services = await open();
    await services.supervision.applyOperatorControl({
      name: "pause",
      monitorId: monitor.id,
      key: "pause-after-owner-acceptance",
    });
    await expect(
      services.supervision.authorizeQueuedFollowup(action.id),
    ).rejects.toMatchObject({
      code: "authority_revoked",
    });
    expect(
      services.conversations.operationOrigin(release.dispatchKey),
    ).toMatchObject(origin);
    const delivery = await services.conversations.inspectOperation(
      release.dispatchKey,
    );
    expect(delivery).toMatchObject({
      status: "accepted",
      automationOrigin: origin,
    });
    expect(dispatches).toBe(1);
    await vi.waitFor(
      async () =>
        expect(await manager.delivery(target, queueId)).toMatchObject({
          outcome: "completed",
        }),
      { timeout: windows ? 25_000 : 8_000, interval: 100 },
    );

    await releaseSupervisor();
    await vi.waitFor(
      async () =>
        expect(
          await services.conversations.result(supervisor, active.turnId),
        ).toMatchObject({ status: "completed" }),
      { timeout: windows ? 25_000 : 8_000, interval: 100 },
    );
    const { monitor: watcher } = await services.supervision.create({
      key: "independent-delivery-observer",
      mandate: {
        ...mandate,
        supervisor: { conversationId: observer },
        watches: [
          {
            kind: "conversation_queue",
            conversationId: target,
            queueId,
            targetTurnId: firstTurn.turnId,
            mode: "after_turn",
          },
        ],
      },
    });
    await services.supervision.tick();
    expect(
      services.supervision.inspect(watcher.id).monitor.evaluationOrigin,
    ).toMatchObject(origin);
    const { monitor: receiver } = await services.supervision.create({
      key: "independent-wake-receiver",
      mandate: {
        ...mandate,
        supervisor: {
          launch: {
            provider: "codex",
            environmentId: profiles.work.environmentId,
            cwd: workspace,
          },
        },
      },
    });
    const event = {
      source: { kind: "conversation-receipt", reference: release.dispatchKey },
    };
    services.scheduler.revise({
      id: schedule.id,
      expectedRevision: schedule.revision,
      timing: null,
      event,
    });
    const independent = services.scheduler.create({
      key: "consume-delivery",
      target: wake(receiver.id, receiver.revision),
      event,
    });
    now++;
    await services.scheduler.tick();
    expect(
      services.scheduler
        .inspect(schedule.id)
        ?.occurrences.find((entry) => entry.event),
    ).toMatchObject({
      state: "skipped",
      receipt: { reason: "event_feedback_loop" },
      event: { lineage: [schedule.id] },
    });
    expect(
      services.scheduler.inspect(independent.id)?.occurrences[0],
    ).toMatchObject({ state: "admitted" });
  } finally {
    vi.unstubAllEnvs();
    closeControllers();
    await Promise.all([releaseTarget(), releaseSupervisor()]);
    await cleanIntegrationFixture(root, cleanup);
  }
}

const supervisedDelegationScenarios = [
  "reassignment and Carrier report",
  "cancellation and terminal observation",
] as const;
test.for(supervisedDelegationScenarios)(
  "preserves supervision ancestry through a native %s",
  { timeout: windows ? 215_000 : 80_000 },
  exerciseSupervisedDelegation,
);

async function exerciseSupervisedDelegation(
  scenario: (typeof supervisedDelegationScenarios)[number],
  context: TestContext,
) {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const cancelling = scenario === "cancellation and terminal observation";
  const root = await mkdtemp(join(await realpath(tmpdir()), "sd-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  const controllers: (() => void)[] = [];
  const closeControllers = () => {
    while (controllers.length) controllers.pop()?.();
  };
  try {
    const { sentinel, workspace, profiles, manager, descriptor, admin } =
      await startProviderFixture(root, paths, cleanup, [
        "supervision.create",
        "supervision.wake",
        "supervision.evaluate",
        "supervision.delegate",
        "supervision.reassign_delegation",
        "delegation.reassign",
        "supervision.cancel_delegation",
        "delegation.cancel",
      ]);
    if (cancelling)
      await execute(paths.policyPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
name = "fixture-provider-start-supervision-cancel_delegation"
previous = sentinel.get_policy(name)
document = previous["draft"]
document["rules"] = [{
    "id": "review-the-supervisor-action", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
    "reason": "Review the exact supervisory cancellation.",
    "when": {"field": "resource_id", "op": "exists"},
}]
saved = sentinel.save_draft(document, expected_generation=previous["draft_generation"])
sentinel.publish(name, expected_generation=saved["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
      ]);
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "4",
      "--reason",
      "Allow the supervisor and two delegated fixture attempts.",
    );
    const policyOptions = {
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    };
    let attempts = 0;
    let cancellations = 0;
    const owner = new Proxy(manager, {
      get(target, name) {
        if (name === "delegateConversation")
          return async (
            input: Parameters<ManagerHost["delegateConversation"]>[0],
          ) => {
            const first = ++attempts === 1;
            const receipt = await target.delegateConversation(input);
            if (first)
              throw new ManagerHostError(
                "host_unavailable",
                "Drop the first accepted native receipt.",
                true,
              );
            return receipt;
          };
        if (name === "cancelDelegation" && cancelling)
          return async (
            input: Parameters<ManagerHost["cancelDelegation"]>[0],
          ) => {
            const first = ++cancellations === 1;
            const receipt = await target.cancelDelegation(input);
            if (first)
              throw new ManagerHostError(
                "host_unavailable",
                "Drop the accepted cancellation reply.",
                true,
              );
            return receipt;
          };
        const value = Reflect.get(target, name, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const directory = join(root, "supervision");
    const authority = "supervised-delegation-fixture";
    const workspaceScope = await openWorkspaceScope(workspace, authority);
    const scope = `supervision:${hash(workspaceScope.scope)}`;
    const sent = new Map<string, ConversationOperation>();
    const ended = new Set<string>();
    let now = 100;
    const open = async (policy = new SentinelPolicy(policyOptions)) => {
      const local = {
        owner,
        workspace,
        stateDirectory: directory,
        authority,
        policy,
        quotaMaxAge: 180,
      };
      const conversations = await ConversationService.open(local);
      controllers.push(() => conversations.close());
      const delegations = await DelegationService.open(local);
      controllers.push(() => delegations.close());
      const adapter = localSupervisionDelegation(delegations, conversations);
      const supervision = new SupervisionService({
        directory,
        scope,
        policy,
        delegation: adapter.owner,
        observationOwners: { delegations: adapter.observations },
        // Keep each fixture evaluation open while its helpers use the native owner.
        conversations: {
          inspect: conversations.inspect.bind(conversations),
          start: conversations.start.bind(conversations),
          control: conversations.control.bind(conversations),
          inspectOperation: async (id) => {
            const receipt = sent.get(id);
            if (!receipt)
              throw new SupervisionError("not_found", "No evaluation turn.");
            return receipt;
          },
          send: async (
            { operationId, conversationId },
            _admit,
            automationOrigin,
          ) => {
            const receipt: ConversationOperation = {
              operationId,
              conversationId,
              automationOrigin,
              ownerOperationId: operationId,
              ownerAttemptId: null,
              turnId: `turn-${sent.size + 1}`,
              status: "accepted",
              kind: "send",
              launch: null,
              parentConversationId: null,
              executionId: null,
              resourceSnapshotRef: null,
              memberOperationIds: null,
              error: null,
            };
            sent.set(operationId, receipt);
            return receipt;
          },
          result: async (_id, turnId) => {
            if (ended.has(turnId))
              return { turn_id: turnId, status: "completed" };
            throw new SupervisionError(
              "not_found",
              "The evaluation is still open.",
            );
          },
        },
      });
      controllers.push(() => supervision.close());
      const operations = new OperationManagement({
        directory,
        scope,
        sources: [delegationOperations(delegations)],
      });
      controllers.push(() => operations.close());
      const scheduler = new AutomationService({
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        targets: {
          supervision: scheduledSupervision(supervision, "monitor-fixture"),
        },
        sources: {
          "delegation-report": delegationReportSource(delegations),
          "conductor-operation": operationEventSource(operations),
        },
      });
      controllers.push(() => scheduler.close());
      return {
        conversations,
        delegations,
        supervision,
        scheduler,
        operations,
      };
    };
    let services = await open();
    const parent = await services.conversations.start({
      operationId: "native-supervisor",
      provider: "codex",
      environmentId: profiles.work.environmentId,
      cwd: workspace,
    });
    if (!parent.conversationId)
      throw new Error("Expected the native supervisor start.");
    const { monitor } = await services.supervision.create({
      key: "observe-supervised-delegation",
      mandate: {
        title: "Review the delegated report",
        instruction: "Assess the exact helper results.",
        supervisor: { conversationId: parent.conversationId },
        evaluateOnCreate: false,
        delegationActions: ["assign", cancelling ? "cancel" : "reassign"],
      },
    });
    const target = {
      kind: "supervision",
      reference: monitor.id,
      input: { expectedRevision: monitor.revision },
    };
    const first = services.scheduler.create({
      key: "launch-helper",
      target,
      timing: { at: now },
    });
    await services.scheduler.tick();
    const actor = async () => {
      await services.supervision.tick();
      const { evaluation } = services.supervision.inspect(monitor.id);
      if (!evaluation?.conversationId || !evaluation.turnId)
        throw new Error("Expected an active fixture evaluation.");
      return {
        monitorId: monitor.id,
        evaluationId: evaluation.id,
        conversationId: evaluation.conversationId,
        turnId: evaluation.turnId,
      };
    };
    const firstActor = await actor();
    const request = {
      kind: "delegate" as const,
      key: "helper",
      objective: "Return a fixture report.",
    };
    const uncertain = await services.supervision.delegate(firstActor, request);
    expect(uncertain.receipt).toMatchObject({ status: "uncertain" });
    closeControllers();
    services = await open();
    const cli = spawnSync(
      process.execPath,
      [
        fileURLToPath(
          new URL(
            "../packages/orchestration/supervision/dist/cli.js",
            import.meta.url,
          ),
        ),
        "delegation-action",
      ],
      {
        env: {
          ...process.env,
          CONDUCTOR_STATE_DIR: directory,
          CONDUCTOR_WORKSPACE: workspace,
          CONDUCTOR_AUTHORITY: authority,
          CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
          CONDUCTOR_SENTINEL_URL: sentinel.url,
          CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
          CONDUCTOR_SENTINEL_PROJECT: project,
          CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
          CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
        },
        input: JSON.stringify({ actor: firstActor, request }),
        encoding: "utf8",
        timeout: windows ? 25_000 : 8_000,
      },
    );
    expect(cli.status, cli.stderr).toBe(0);
    const recovered = services.supervision.action(monitor.id, uncertain.id);
    expect(JSON.parse(cli.stdout)).toEqual(recovered);
    expect(recovered.receipt).toMatchObject({ status: "completed" });
    expect(attempts).toBe(1);

    const report = async (action: typeof recovered) => {
      const receipt = action.receipt;
      if (
        !receipt ||
        !("attemptId" in receipt) ||
        !receipt.assignmentId ||
        !receipt.attemptId
      )
        throw new Error("Expected the retained delegated attempt.");
      const { assignmentId, attemptId } = receipt;
      await execute(paths.python, [
        "-c",
        "import runpy, sys; sys.path.insert(0, sys.argv.pop(1)); runpy.run_module('orchestration_mcp', run_name='__main__')",
        join(paths.suite, "mcps", "orchestration", "src"),
        "submit-task-result",
        "--context-file",
        join(
          root,
          "orchestration",
          "task-reports",
          assignmentId,
          attemptId,
          "submit.json",
        ),
        "--arguments",
        JSON.stringify({
          outcome: "completed",
          report: "The native fixture report.",
          operation_id: `report-${attemptId}`,
        }),
      ]);
      const result = await vi.waitFor(
        async () => {
          const result = await services.delegations.resultForAttempt(
            assignmentId,
            attemptId,
          );
          expect(result).toMatchObject({
            status: "completed",
            result: { outcome: "completed" },
          });
          return result;
        },
        { timeout: windows ? 25_000 : 6_000, interval: 100 },
      );
      return { ...result, assignmentId, attemptId };
    };
    const original = cancelling
      ? await vi.waitFor(
          async () => {
            const receipt = recovered.receipt;
            if (
              !receipt ||
              !("attemptId" in receipt) ||
              !receipt.assignmentId ||
              !receipt.attemptId
            )
              throw new Error("Expected the retained delegated attempt.");
            const result = await services.delegations.resultForAttempt(
              receipt.assignmentId,
              receipt.attemptId,
            );
            expect(result).toMatchObject({
              status: "awaiting_report",
              result: null,
            });
            return result;
          },
          { timeout: windows ? 25_000 : 6_000, interval: 100 },
        )
      : await report(recovered);
    expect(original.automationOrigin?.lineage).toEqual([first.id]);
    services.supervision.checkpoint(firstActor, {
      state: "waiting",
      progress: "Await the helper report.",
      memory: "",
      evidence: [],
    });
    ended.add(firstActor.turnId);
    await services.supervision.tick();
    now++;
    const second = services.scheduler.create({
      key: "review-helper",
      target,
      timing: { at: now },
    });
    await services.scheduler.tick();
    const secondActor = await actor();
    if (cancelling) {
      const approveReview = async (
        request: () => Promise<unknown>,
        operation: "supervision.cancel_delegation" | "delegation.cancel",
      ) => {
        const pending = await request().catch((error: unknown) => error);
        expect(pending).toMatchObject({ code: "policy_approval_required" });
        if (
          !(pending instanceof SentinelPolicyError) ||
          !pending.decision?.approval_id
        )
          throw new Error("Expected exact cancellation review.");
        const headers = { authorization: `Bearer ${sentinel.operator}` };
        const endpoint = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
        const response = await fetch(endpoint, { headers });
        expect(response.status).toBe(200);
        const saved = reviewedOperation(await response.json());
        expect(saved.operation).toBe(operation);
        const reviewed = await fetch(`${endpoint}/review`, {
          method: "POST",
          headers: { ...headers, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        });
        expect(reviewed.status).toBe(200);
        return {
          operationKey: saved.operationKey,
          approvalId: saved.approvalId,
        };
      };
      const targetAttempt = {
        assignmentId: original.assignmentId,
        attemptId: original.attemptId,
      };
      const cancel = () =>
        services.supervision.delegate(secondActor, {
          kind: "cancel_delegation",
          key: "cancel",
          ...targetAttempt,
        });
      closeControllers();
      const supervisionStore = openPrivateDatabase(
        directory,
        "supervision.sqlite3",
      );
      try {
        supervisionStore.exec("DROP TABLE action_approvals");
      } finally {
        supervisionStore.close();
      }
      services = await open();
      const supervisionReview = await approveReview(
        cancel,
        "supervision.cancel_delegation",
      );
      closeControllers();
      services = await open();
      const ownerReview = await approveReview(cancel, "delegation.cancel");
      closeControllers();
      services = await open();
      expect(ownerReview.approvalId).not.toBe(supervisionReview.approvalId);
      expect(ownerReview.operationKey).not.toBe(supervisionReview.operationKey);
      expect(cancellations).toBe(0);
      const legacy = openPrivateDatabase(directory, "conversations.sqlite3");
      try {
        expect(
          legacy
            .prepare(`UPDATE conversation_operations
          SET delegation_handoff = NULL, automation_origin = NULL
          WHERE kind = 'delegate-cancel'`)
            .run().changes,
        ).toBe(1);
      } finally {
        legacy.close();
      }
      const cancellation = await cancel();
      expect(cancellation.receipt).toMatchObject({ status: "uncertain" });
      const db = openPrivateDatabase(directory, "conversations.sqlite3");
      const unconfirmed = db
        .prepare(
          "SELECT owner_attempt_id, delegation_handoff FROM conversation_operations WHERE operation_id = ?",
        )
        .get(cancellation.id);
      const retainedOwnerReview = db
        .prepare(
          "SELECT approval_id FROM delegation_action_approvals WHERE operation_id = ?",
        )
        .get(cancellation.id);
      db.close();
      expect(unconfirmed).toMatchObject({
        owner_attempt_id: null,
        delegation_handoff: "started",
      });
      expect(retainedOwnerReview).toMatchObject({
        approval_id: ownerReview.approvalId,
      });

      closeControllers();
      services = await open();
      const cancelled = await services.delegations.resultForAttempt(
        original.assignmentId,
        original.attemptId,
      );
      expect(cancelled).toMatchObject({ status: "cancelled", result: null });
      expect(new Set(cancelled.automationOrigin?.lineage)).toEqual(
        new Set([first.id, second.id]),
      );
      expect(cancellations).toBe(1);
      expect(
        await services.delegations.inspectCancellation(cancellation.id),
      ).toMatchObject({
        status: "completed",
        automationOrigin: { scheduleId: second.id, lineage: [second.id] },
      });
      expect(
        services.delegations.operationOrigin(recovered.id)?.lineage,
      ).toEqual([first.id]);

      const lateSchedule = randomUUID();
      const lateOccurrence = randomUUID();
      const cancelLate = () =>
        services.delegations.cancelAssignment(
          { operationId: "cancel-after-settlement", ...targetAttempt },
          undefined,
          {
            scope,
            scheduleId: lateSchedule,
            occurrenceId: lateOccurrence,
            revision: 1,
            lineage: [lateSchedule],
          },
        );
      const lateReview = await approveReview(cancelLate, "delegation.cancel");
      closeControllers();
      services = await open(
        new SentinelPolicy({ ...policyOptions, approval: lateReview }),
      );
      await cancelLate();
      expect(
        await services.delegations.resultForAttempt(
          original.assignmentId,
          original.attemptId,
        ),
      ).toEqual(cancelled);

      services.supervision.checkpoint(secondActor, {
        state: "waiting",
        progress: "Observe the settled cancellation.",
        memory: "",
        evidence: [],
      });
      ended.add(secondActor.turnId);
      await services.supervision.tick();
      await services.supervision.tick();
      expect(
        new Set(
          services.supervision.inspect(monitor.id).evaluation?.automationOrigin
            ?.lineage,
        ),
      ).toEqual(new Set([first.id, second.id]));

      const view = services.operations
        .list({ kind: "delegation" })
        .operations.find(({ key }) => key === recovered.id);
      if (!view) throw new Error("Expected the projected original delegation.");
      expect(await services.operations.inspect(view.id)).toMatchObject({
        phase: "cancelled",
        automationOrigin: { lineage: [first.id] },
        eventLineage: cancelled.automationOrigin?.lineage,
      });
      closeControllers();
      services = await open();
      const event = {
        source: { kind: "conductor-operation", reference: view.id },
        where: [{ op: "equals" as const, path: ["phase"], value: "cancelled" }],
      };
      for (const schedule of [first, second])
        services.scheduler.revise({
          id: schedule.id,
          expectedRevision: schedule.revision,
          timing: null,
          event,
        });
      const independent = services.scheduler.create({
        key: "independent-cancellation-review",
        target,
        event,
      });
      now++;
      await services.scheduler.tick();
      for (const { id } of [first, second]) {
        const feedback = services.scheduler
          .inspect(id)
          ?.occurrences.find(
            (item) =>
              item.eventDecision?.state === "skipped" &&
              item.eventDecision.reason === "event_feedback_loop" &&
              item.event?.lineage.length === 2,
          );
        expect(feedback).toMatchObject({
          state: "skipped",
          receipt: { reason: "event_feedback_loop" },
          event: { lineage: cancelled.automationOrigin?.lineage },
        });
      }
      expect(services.scheduler.inspect(independent.id)?.occurrences).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ state: "admitted" }),
        ]),
      );
      return;
    }
    const replacement = await services.supervision.delegate(secondActor, {
      kind: "reassign_delegation",
      key: "replacement",
      objective: "Verify the first report.",
      assignmentId: original.assignmentId,
      attemptId: original.attemptId,
    });
    expect(replacement.receipt).toMatchObject({ status: "completed" });
    const later = await report(replacement);
    expect(later.assignmentId).not.toBe(original.assignmentId);
    expect(attempts).toBe(2);
    expect(new Set(later.automationOrigin?.lineage)).toEqual(
      new Set([first.id, second.id]),
    );

    closeControllers();
    services = await open();
    const event = {
      source: {
        kind: "delegation-report",
        reference: later.assignmentId,
        input: { attemptId: later.attemptId },
      },
    };
    for (const schedule of [first, second])
      services.scheduler.revise({
        id: schedule.id,
        expectedRevision: schedule.revision,
        timing: null,
        event,
      });
    const independent = services.scheduler.create({
      key: "independent-review",
      target,
      event,
    });
    now++;
    await services.scheduler.tick();
    for (const { id } of [first, second])
      expect(
        services.scheduler.inspect(id)?.occurrences.find((item) => item.event),
      ).toMatchObject({
        state: "skipped",
        receipt: { reason: "event_feedback_loop" },
        event: { lineage: later.automationOrigin?.lineage },
      });
    expect(
      services.scheduler.inspect(independent.id)?.occurrences[0],
    ).toMatchObject({ state: "admitted" });
  } finally {
    closeControllers();
    await cleanIntegrationFixture(root, cleanup);
  }
}

test("retains a scheduled wake in the managed supervisor start and evaluation turn", {
  timeout: windows ? 150_000 : 65_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "sw-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let supervisory: SupervisionService | undefined;
  let conversations: ConversationService | undefined;
  let scheduler: AutomationService | undefined;
  try {
    const { sentinel, workspace, profiles, manager } =
      await startProviderFixture(root, paths, cleanup, [
        "automation.dispatch",
        "supervision.create",
        "supervision.wake",
        "supervision.launch",
        "supervision.evaluate",
        "conversation.send",
      ]);
    const directory = join(root, "monitor");
    const scope = "managed-scheduled-monitor";
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    });
    const open = async () => {
      const owner = await ConversationService.open({
        owner: manager,
        workspace,
        stateDirectory: directory,
        policy,
        quotaMaxAge: 180,
      });
      conversations = owner;
      const monitor = new SupervisionService({
        directory,
        scope,
        conversations: owner,
        policy,
      });
      supervisory = monitor;
      return { owner, monitor };
    };
    let runtime = await open();
    const { monitor } = await runtime.monitor.create({
      key: "scheduled-managed-monitor",
      mandate: {
        title: "Evaluate after a scheduled wake",
        instruction: "Review the scheduled observation.",
        supervisor: {
          launch: {
            provider: "codex",
            environmentId: profiles.work.environmentId,
            cwd: workspace,
            model: "fixture-model",
          },
        },
        evaluateOnCreate: false,
      },
    });
    scheduler = new AutomationService({
      directory,
      scope,
      now: () => 100,
      policy,
      targets: {
        supervision: scheduledSupervision(runtime.monitor, "fixture:monitor"),
      },
    });
    const schedule = await scheduler.createAuthorized({
      key: "wake-managed-monitor",
      timing: { at: 100 },
      target: {
        kind: "supervision",
        reference: monitor.id,
        input: { expectedRevision: monitor.revision },
      },
    });
    await scheduler.tick();
    const [wake] = scheduler.inspect(schedule.id)?.occurrences ?? [];
    expect(wake).toMatchObject({ state: "admitted" });
    scheduler.close();
    scheduler = undefined;
    supervisory?.close();
    conversations?.close();
    runtime = await open();
    const launchKey =
      SUPERVISION_OPERATION_PREFIX +
      hash([monitor.id, "launch", String(monitor.generation)]);
    const { launch, turn } = await vi.waitFor(
      async () => {
        await runtime.monitor.tick();
        const events = runtime.monitor.activity(monitor.id).items;
        const evaluationId = events.find(
          ({ kind }) => kind === "evaluation_admitted",
        )?.data.evaluationId;
        expect(
          evaluationId,
          JSON.stringify(
            events.map(({ kind, data }) => ({
              kind,
              outcome: data.outcome,
              code: data.code,
              state: data.state,
            })),
          ),
        ).toEqual(expect.any(String));
        const launch = await runtime.owner.inspectOperation(launchKey);
        expect(launch).toMatchObject({
          status: "completed",
          conversationId: expect.any(String),
        });
        const turn = await runtime.owner.inspectOperation(
          SUPERVISION_OPERATION_PREFIX + hash([evaluationId, "turn"]),
        );
        expect(turn).toMatchObject({ turnId: expect.any(String) });
        return { launch, turn };
      },
      { timeout: windows ? 65_000 : 16_000, interval: 100 },
    );
    const automationOrigin = {
      scheduleId: schedule.id,
      occurrenceId: wake?.id,
      lineage: [schedule.id],
    };
    expect(launch).toMatchObject({ kind: "start", automationOrigin });
    expect(turn).toMatchObject({
      kind: "send",
      conversationId: launch.conversationId,
      automationOrigin,
    });
    for (const { operationId } of [launch, turn])
      expect(runtime.owner.operationOrigin(operationId)).toMatchObject(
        automationOrigin,
      );
  } finally {
    scheduler?.close();
    supervisory?.close();
    conversations?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("revalidates the independent supervisor launch review across payer wait and restart", {
  timeout: windows ? 180_000 : 85_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "sr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let supervisory: SupervisionService | undefined;
  let conversations: ConversationService | undefined;
  let direct: ConversationService | undefined;
  try {
    const { marker, sentinel, workspace, profiles, manager, admin } =
      await startProviderFixture(root, paths, cleanup, [
        "conversation.send",
        "supervision.create",
        "supervision.launch",
        "supervision.evaluate",
      ]);
    const publishReview = (
      operation: "supervision.launch" | "conversation.start",
      reason: string,
    ) =>
      execute(paths.policyPython, [
        "-c",
        `
from pathlib import Path
import sys
from sentinel import Sentinel

sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
operation, reason = sys.argv[2:]
policy_id = "fixture-provider-start-" + operation.replace(".", "-")
current = sentinel.get_policy(policy_id)
document = current["draft"]
document["rules"] = [document["rules"][0], {
    "id": "independent-worker-start",
    "effect": "REQUIRE_APPROVAL",
    "reason": reason,
    "independent_reviewer": True,
    "when": (
        {"field": "context.source", "op": "eq", "value": "supervision"}
        if operation == "conversation.start"
        else {"field": "resource_id", "op": "exists"}
    ),
}]
draft = sentinel.save_draft(document, expected_generation=current["draft_generation"])
sentinel.publish(policy_id, expected_generation=draft["draft_generation"])
`,
        root,
        operation,
        reason,
      ]);
    await publishReview(
      "supervision.launch",
      "An independent reviewer must authorize the supervisor launch.",
    );
    await publishReview(
      "conversation.start",
      "Review this separate conversation startup.",
    );

    const directory = join(root, "reviewed-supervision");
    const baseEnvironment = {
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: project,
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
    };
    const restart = async (approval?: SentinelApproval) => {
      supervisory?.close();
      conversations?.close();
      const policy = openSentinelPolicy({
        ...baseEnvironment,
        CONDUCTOR_SENTINEL_APPROVAL_OPERATION: approval?.operationKey,
        CONDUCTOR_SENTINEL_APPROVAL_ID: approval?.approvalId,
      });
      conversations = await ConversationService.open({
        owner: manager,
        workspace,
        stateDirectory: directory,
        policy,
        quotaMaxAge: 180,
      });
      supervisory = new SupervisionService({
        directory,
        scope: "reviewed-supervision",
        conversations,
        policy,
      });
      return supervisory;
    };
    let service = await restart();
    const launch = (profile: Environment) => ({
      provider: "codex" as const,
      environmentId: profile.environmentId,
      cwd: workspace,
      model: "fixture-model",
    });
    direct = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "direct"),
      policy: openSentinelPolicy(baseEnvironment),
      quotaMaxAge: 180,
    });
    expect(
      await direct.start({
        ...launch(profiles.work),
        operationId: "outside-uses-the-payer",
      }),
    ).toMatchObject({
      status: "completed",
    });
    const create = (name: string) =>
      service.create({
        key: name,
        mandate: {
          title: name,
          instruction: "Evaluate the retained offline observations.",
          evaluateOnCreate: true,
          supervisor: { launch: launch(profiles.peer) },
        },
      });
    const approvalInfo = async (approvalId: string) => {
      const reply = await fetch(`${sentinel.url}/v1/approvals/${approvalId}`, {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      });
      expect(reply.status).toBe(200);
      return (await reply.json()) as {
        status: string;
        request: { operation: string; parameters: { operation_key: string } };
      };
    };
    const review = async (
      monitorId: string,
      operation: string,
      expectedKey: string,
    ) => {
      const blocked = service
        .activity(monitorId)
        .items.filter((item) => item.kind === "policy_blocked")
        .at(-1);
      const approvalId = blocked?.data.approvalId as string;
      expect(approvalId).toEqual(expect.any(String));
      const { request, status } = await approvalInfo(approvalId);
      expect(status).toBe("pending");
      expect(request).toMatchObject({
        operation,
        parameters: { operation_key: expectedKey },
      });
      const reply = await fetch(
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
      expect(reply.status).toBe(200);
      return { operationKey: request.parameters.operation_key, approvalId };
    };
    const prepare = async (name: string) => {
      const { monitor } = await create(name);
      const key = (layer: string) =>
        `supervision:${hash([monitor.id, layer, String(monitor.generation)])}`;
      const launchKey = key("launch");
      await service.tick();
      const outer = await review(monitor.id, "supervision.launch", launchKey);
      service = await restart(outer);
      await service.tick();
      expect((await approvalInfo(outer.approvalId)).status).toBe("redeemed");
      const inner = await review(
        monitor.id,
        "conversation.start",
        key("conversation-start"),
      );
      expect(inner.approvalId).not.toBe(outer.approvalId);
      expect(inner.operationKey).not.toBe(outer.operationKey);
      service = await restart(inner);
      await service.tick();
      expect((await approvalInfo(inner.approvalId)).status).toBe("redeemed");
      expect(service.inspect(monitor.id)).toMatchObject({
        monitor: { supervisorId: null },
        evaluation: { phase: "launching" },
      });
      return { monitor, outer, inner, launchKey };
    };

    const first = await prepare("revalidate-after-payer-wait");
    expect(await effects(profiles.peer)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });
    // The worker review is retained independently of the outer launch review.
    service = await restart();
    await service.tick();
    expect(await effects(profiles.peer)).toEqual({
      threads: 0,
      turns: 0,
      rejected: 0,
    });
    await writeFile(marker, "advance", { mode: 0o600 });
    await service.tick();
    expect(
      await conversations?.inspectOperation(first.launchKey),
    ).toMatchObject({
      status: "completed",
      conversationId: expect.any(String),
    });
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 1,
      rejected: 0,
    });

    const second = await prepare("outer-rule-changed-during-wait");
    await admin(
      "budget",
      "provider-starts",
      "set",
      project,
      "--window-seconds",
      "60",
      "--max-starts",
      "2",
      "--reason",
      "Make payer capacity available before checking the revised launch rule.",
    );
    await publishReview(
      "supervision.launch",
      "A changed rule requires a different supervisor launch review.",
    );
    service = await restart();
    await service.tick();
    const refused = service
      .activity(second.monitor.id)
      .items.filter((item) => item.kind === "policy_blocked")
      .at(-1);
    expect(refused?.data).toMatchObject({
      approvalId: second.outer.approvalId,
      reason: "approval_policy_changed",
    });
    expect(service.inspect(second.monitor.id)).toMatchObject({
      monitor: { supervisorId: null },
      evaluation: { phase: "launching" },
    });
    expect(await effects(profiles.peer)).toEqual({
      threads: 1,
      turns: 1,
      rejected: 0,
    });
  } finally {
    supervisory?.close();
    conversations?.close();
    direct?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
});

test.for([false, true] as const)(
  "recovers a reviewed captured Codex start, fork and replacement on the same payer (pinned=%s)",
  {
    timeout: windows ? 400_000 : 150_000,
  },
  exerciseCapturedContinuation,
);
test(
  "restores an unpinned captured worker without a background agent limit",
  {
    timeout: windows ? 400_000 : 150_000,
  },
  (context) => exerciseCapturedContinuation(false, context, false),
);

test(
  "preserves reviewed MCP settings through a captured worker fork and replacement",
  {
    timeout: windows ? 400_000 : 150_000,
  },
  (context) => exerciseCapturedContinuation(false, context, true, true),
);

async function exerciseCapturedContinuation(
  pinned: boolean,
  context: TestContext,
  withLimit = true,
  withMcp = false,
) {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "cp-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  let standalone: ConversationService | undefined;
  try {
    const {
      marker,
      sentinel,
      actor,
      peerClient,
      workspace,
      profiles,
      manager,
      admin,
    } = await startProviderFixture(
      root,
      paths,
      cleanup,
      [
        "conversation.fork",
        "conversation.send",
        "conversation.resume",
        "conversation.queue",
        "conversation.steer",
      ],
      [],
      2,
    );
    await execute(paths.policyPython, [
      "-c",
      `
from pathlib import Path
import sys
from sentinel import Sentinel

sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
policy_id = "fixture-provider-start-conversation-start"
current = sentinel.get_policy(policy_id)
document = current["draft"]
document["rules"].append({
    "id": "review-captured-start", "effect": "REQUIRE_APPROVAL",
    "reason": "Review the captured child independently.", "independent_reviewer": True,
    "when": {"field": "context.source", "op": "eq", "value": "suite_chat_tool"},
})
draft = sentinel.save_draft(document, expected_generation=current["draft_generation"])
sentinel.publish(policy_id, expected_generation=draft["draft_generation"])
`,
      root,
    ]);
    let substituteReceipt = false;
    const embedded = (
      operation: "chat-create" | "captured-tool" | "cleanup",
      arguments_: Record<string, unknown> = {},
      loseReply = false,
    ) =>
      execute(
        paths.python,
        [
          fileURLToPath(
            new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
          ),
          root,
          paths.suite,
          operation,
          JSON.stringify(arguments_),
        ],
        {
          env: {
            ...process.env,
            SUITE_CONDUCTOR_CAPTURED_TOOLS: "1",
            SUITE_CONDUCTOR_CHAT_ROUTE: "1",
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_STATE_DIR: join(root, "embedded-conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: project,
            CONDUCTOR_SENTINEL_ACTOR: actor,
            CONDUCTOR_SENTINEL_TOKEN: peerClient,
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
            SUITE_CONDUCTOR_PIN_CODEX_ACCESS: pinned ? "1" : "0",
            CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY:
              pinned && arguments_.name === "fork_conversation" ? "1" : "0",
            SUITE_CONDUCTOR_CODEX_MAX_BACKGROUND_AGENTS: withLimit
              ? "1"
              : undefined,
            CONDUCTOR_FIXTURE_SUBSTITUTE_CONTINUATION_RECEIPT: substituteReceipt
              ? "1"
              : "0",
            CONDUCTOR_FIXTURE_DROP_SUITE_START_REPLY: loseReply ? "1" : "0",
          },
        },
      ).then(
        ({ stdout }) =>
          JSON.parse(stdout) as {
            error?: { code: string; message: string; uncertain: boolean };
            response?: {
              child_operation_id?: string;
              operation?: { child_operation_id: string };
              result?: { result?: { turn_id?: string } };
            };
          },
      );
    cleanup.unshift(async () => {
      await embedded("cleanup");
    });
    if (pinned) {
      await publishContinuationReview(root, paths);
      await publishContinuationReview(root, paths, "codex-fork-review.json");
    }
    const parent = "captured-parent";
    expect(
      await embedded("chat-create", {
        ...(withMcp && {
          resources: (await managedWorkerMcp(root, paths)).resources,
        }),
        key: parent,
        profile: "peer",
        provider: "codex",
        model: "fixture-model",
        permissionMode: "read-only",
        cwd: workspace,
        suiteTools: true,
      }),
    ).toMatchObject({
      response: { sessionConfirmed: true },
    });
    const native = { threads: 1, turns: 0, rejected: 0 };
    expect(await effects(profiles.peer)).toEqual(native);
    standalone = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "standalone"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
      quotaMaxAge: 180,
    });
    expect(
      await standalone.start({
        operationId: "occupies-captured-payer",
        provider: "codex",
        model: "fixture-model",
        cwd: workspace,
        environmentId: profiles.work.environmentId,
      }),
    ).toMatchObject({ status: "completed" });

    const operationId = "captured-child";
    const start = {
      operation_id: operationId,
      provider: "codex",
      environment_id: profiles.peer.environmentId,
      cwd: workspace,
      settings: { model: "fixture-model" },
    };
    const startChild = (args = start, loseReply = false) =>
      embedded(
        "captured-tool",
        { parent, name: "start_conversation", arguments: args },
        loseReply,
      );
    const inspect = () =>
      embedded("captured-tool", {
        parent,
        name: "inspect_execution_operation",
        arguments: { operation_id: operationId },
      });
    const needed = await startChild();
    expect(needed.error?.code).toBe("policy_approval_required");
    const approval = needed.error?.message.match(
      /Approval ID ([\w:-]+)\./,
    )?.[1];
    expect(approval).toBeTruthy();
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
    const waiting = {
      error: { code: "provider_start_waiting", uncertain: true },
    };
    expect(await startChild()).toMatchObject(waiting);
    expect(await inspect()).toMatchObject(waiting);
    expect(await startChild()).toMatchObject(waiting);
    expect(
      await startChild({ ...start, settings: { model: "other-model" } }),
    ).toMatchObject({ error: { code: "conflict" } });
    expect(await effects(profiles.peer)).toEqual(native);

    const ledger = async () => {
      const { stdout } = await execute(paths.policyPython, [
        "-c",
        `
import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps(db.execute(
        "SELECT operation_key, state, execution_id, started_at FROM conversation_provider_starts WHERE actor_id=? ORDER BY operation_key",
        (sys.argv[2],),
    ).fetchall()))
`,
        join(root, "sentinel.sqlite3"),
        actor,
      ]);
      return JSON.parse(stdout) as [
        string,
        string,
        string | null,
        string | null,
      ][];
    };
    const controller = [
      `suite-create:${parent}`,
      "started",
      expect.any(String),
      expect.any(String),
    ];
    expect(await ledger()).toEqual([controller]);
    await writeFile(marker, "");
    expect(await startChild(start, true)).toMatchObject({
      error: { code: "host_unavailable", uncertain: true },
    });
    expect(await effects(profiles.peer)).toEqual({ ...native, threads: 2 });
    expect(await ledger()).toEqual([
      controller,
      [expect.stringMatching(/^suite-tool:/), "reserved", null, null],
    ]);
    const recovered = await inspect();
    expect(recovered).toMatchObject({
      response: {
        operation: {
          operation_id: operationId,
          status: "completed",
          child_operation_id: expect.any(String),
        },
      },
    });
    const child = recovered.response?.operation?.child_operation_id;
    expect(recovered.response?.operation).not.toHaveProperty(
      "provider_start_report_pending",
    );
    const settled = await ledger();
    expect(settled).toEqual([
      controller,
      [
        expect.stringMatching(/^suite-tool:/),
        "started",
        child,
        expect.any(String),
      ],
    ]);
    expect((await startChild()).response).toEqual(
      recovered.response?.operation,
    );
    expect(await ledger()).toEqual(settled);
    expect(await effects(profiles.peer)).toEqual({ ...native, threads: 2 });

    const tool = (
      name: string,
      args: Record<string, unknown>,
      loseReply = false,
    ) =>
      embedded("captured-tool", { parent, name, arguments: args }, loseReply);
    if (withMcp) {
      const refused = await embedded("captured-tool", {
        parent,
        name: "send_conversation_message",
        fixtureChangeSavedMcp: true,
        arguments: {
          operation_id: "changed-server",
          conversation_id: child,
          text: "never delivered",
        },
      });
      expect(refused, JSON.stringify(refused)).toMatchObject({
        response: { status: "failed", error: { code: "access_changed" } },
      });
      expect(await effects(profiles.peer)).toEqual({ ...native, threads: 2 });
    }
    expect(
      await tool("send_conversation_message", {
        operation_id: "settle-child",
        conversation_id: child,
        text: "metered:first",
      }),
    ).toMatchObject({
      response: { status: "completed" },
    });
    const limit = (maximum: number) =>
      admin(
        "budget",
        "provider-starts",
        "set",
        project,
        "--window-seconds",
        "60",
        "--max-starts",
        String(maximum),
        "--reason",
        "Verify captured forks and replacements against the same payer.",
      );
    await limit(1);
    const fork = { operation_id: "captured-fork", conversation_id: child };
    if (pinned) {
      await writeFile(join(profiles.peer.native, "fixture-catalog.json"), "[]");
      for (const field of [
        "expected_mcp_inventory",
        "expected_resource_snapshot",
      ]) {
        expect(
          await tool("fork_conversation", {
            ...fork,
            operation_id: `forged-${field}`,
            [field]: `sha256:${"1".repeat(64)}`,
          }),
        ).toMatchObject({ error: { code: "unauthorized" } });
      }
      for (const name of ["fork_conversation", "resume_conversation"])
        expect(
          await tool(name, {
            conversation_id: child,
            operation_id: `forged-${name}`,
            expected_codex_access: {
              mode: "full-access",
              environment_id: profiles.peer.environmentId,
              cwd: workspace,
            },
          }),
        ).toMatchObject({ error: { code: "unauthorized" } });
    }
    expect(await tool("fork_conversation", fork)).toMatchObject(waiting);
    expect(await ledger()).toEqual(settled);
    await limit(2);
    const rejectChangedMcp = async (name: string) => {
      const refused = await embedded("captured-tool", {
        parent,
        name,
        fixtureChangeSavedMcp: true,
        arguments: {
          operation_id: `changed-mcp-${name}`,
          conversation_id: child,
        },
      });
      expect(refused, JSON.stringify(refused)).toMatchObject({
        response: { status: "failed", error: { code: "access_changed" } },
      });
    };
    if (withMcp) await rejectChangedMcp("fork_conversation");
    expect(await tool("fork_conversation", fork, true)).toMatchObject({
      error: { code: "host_unavailable", uncertain: true },
    });
    expect(
      (await ledger()).filter(([, state]) => state === "reserved"),
    ).toHaveLength(1);
    const inspectFork = () =>
      tool("inspect_execution_operation", {
        operation_id: fork.operation_id,
      });
    const reserved = await ledger();
    substituteReceipt = true;
    expect(await inspectFork()).toMatchObject({
      error: { code: "receipt_mismatch" },
    });
    expect(await ledger()).toEqual(reserved);
    substituteReceipt = false;
    const restored = await inspectFork();
    expect(restored).toMatchObject({
      response: {
        operation: {
          status: "completed",
          child_operation_id: expect.any(String),
        },
      },
    });
    const forkId = restored.response?.operation?.child_operation_id;
    expect(forkId).not.toBe(child);
    expect((await tool("fork_conversation", fork)).response).toEqual(
      restored.response?.operation,
    );
    {
      const attachment = await tool("resume_conversation", {
        operation_id: "attach-captured-fork",
        conversation_id: forkId,
      });
      expect(attachment, JSON.stringify(attachment)).toMatchObject({
        response: { status: "completed", result: { conversation_id: forkId } },
      });
    }
    const charged = await ledger();
    expect(charged.filter(([, state]) => state === "unsubmitted")).toHaveLength(
      withMcp ? 1 : 0,
    );
    expect(charged).toHaveLength(withMcp ? 4 : 3);
    expect(charged).toContainEqual([
      expect.stringMatching(/^suite-tool:/),
      "started",
      forkId,
      expect.any(String),
    ]);
    expect(
      await tool("fork_conversation", {
        ...fork,
        operation_id: "one-more-fork",
      }),
    ).toMatchObject(waiting);
    expect(
      (await readFile(join(profiles.peer.native, "forks.jsonl"), "utf8"))
        .trim()
        .split("\n"),
    ).toHaveLength(1);
    expect((await effects(profiles.peer)).turns).toBe(1);

    const resume = {
      operation_id: "captured-replacement",
      conversation_id: child,
    };
    expect(
      await tool("resume_conversation", {
        ...resume,
        operation_id: "attach-child",
      }),
    ).toMatchObject({
      response: { status: "completed" },
    });
    expect(await ledger()).toEqual(charged);
    await embedded("cleanup");
    expect(await tool("resume_conversation", resume)).toMatchObject(waiting);
    expect(await ledger()).toEqual(charged);
    await limit(3);
    if (withMcp) await rejectChangedMcp("resume_conversation");
    expect(await tool("resume_conversation", resume, true)).toMatchObject({
      error: { code: "host_unavailable", uncertain: true },
    });
    const inspectResume = () =>
      tool("inspect_execution_operation", {
        operation_id: resume.operation_id,
      });
    const pending = await ledger();
    expect(pending.filter(([, state]) => state === "reserved")).toHaveLength(1);
    substituteReceipt = true;
    expect(await inspectResume()).toMatchObject({
      error: { code: "receipt_mismatch" },
    });
    expect(await ledger()).toEqual(pending);
    substituteReceipt = false;
    const resumed = await inspectResume();
    expect(resumed).toMatchObject({
      response: {
        operation: {
          status: "completed",
          target_id: child,
          result: { conversation_id: child },
        },
      },
    });
    const attempt = resumed.response?.operation?.child_operation_id;
    expect(attempt).not.toBe(child);
    expect((await tool("resume_conversation", resume)).response).toEqual(
      resumed.response?.operation,
    );
    const replacements = await ledger();
    expect(
      replacements.filter(([, state]) => state === "unsubmitted"),
    ).toHaveLength(withMcp ? 2 : 0);
    expect(replacements).toHaveLength(withMcp ? 6 : 4);
    expect(replacements).toContainEqual([
      expect.stringMatching(/^suite-tool:/),
      "started",
      attempt,
      expect.any(String),
    ]);
    expect(
      (await readFile(join(profiles.peer.native, "resumes.jsonl"), "utf8"))
        .trim()
        .split("\n"),
    ).toHaveLength(1);
    expect((await effects(profiles.peer)).turns).toBe(1);
    if (!pinned && !withLimit) {
      const active = await tool("send_conversation_message", {
        operation_id: "captured-active",
        conversation_id: child,
        text: "metered:wait-for-queue",
      });
      const turnId = active.response?.result?.result?.turn_id;
      expect(turnId, JSON.stringify(active)).toEqual(expect.any(String));
      const guidance = {
        conversation_id: child,
        expected_turn_id: turnId,
        text: "Confirm the receipt.",
      };
      const accepted = await tool("steer_conversation", {
        ...guidance,
        operation_id: "before-revocation",
      });
      expect(accepted, JSON.stringify(accepted)).toMatchObject({
        response: { status: "completed" },
      });
      const review = await fetch(`${sentinel.url}/v1/approvals/${approval}`, {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      });
      const launch = (await review.json()) as { redeemed_decision_id: string };
      expect(launch.redeemed_decision_id).toEqual(expect.any(String));
      await admin(
        "decision-grant",
        "revoke",
        project,
        launch.redeemed_decision_id,
        "--operator",
        "fixture-admin",
        "--reason",
        "End the reviewed captured launch.",
      );
      const before = await effects(profiles.peer);
      await limit(8);
      for (const name of ["steer_conversation", "queue_conversation_message"]) {
        const reply = await tool(name, {
          ...guidance,
          operation_id: `revoked-${name}`,
          ...(name === "queue_conversation_message" && { mode: "after_turn" }),
        });
        expect(reply, JSON.stringify(reply)).toMatchObject({
          error: {
            code: "policy_denied",
            message: expect.stringContaining("worker_grant_inactive"),
          },
        });
      }
      await writeFile(join(profiles.peer.native, "release-turn"), "");
      for (const name of [
        "resume_conversation",
        "fork_conversation",
        "send_conversation_message",
      ]) {
        const reply = await tool(name, {
          conversation_id: child,
          ...(name === "send_conversation_message" && {
            text: "metered:must-not-run",
          }),
          operation_id: `revoked-${name}`,
        });
        expect(reply, JSON.stringify(reply)).toMatchObject({
          error: {
            code: "policy_denied",
            message: expect.stringContaining("worker_grant_inactive"),
          },
        });
      }
      expect(await ledger()).toEqual(replacements);
      expect(await effects(profiles.peer)).toEqual(before);
      expect((await tool("resume_conversation", resume)).response).toEqual(
        resumed.response?.operation,
      );
    }
  } finally {
    standalone?.close();
    await cleanIntegrationFixture(root, cleanup);
  }
}

test("tree limits follow a live delegation across group, individual and restarted dispatch", {
  timeout: windows ? 240_000 : 115_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "dt-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { admin, sentinel, workspace, profiles, manager } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        [],
        ["--hold-delegation-first-turns"],
        10,
      );
    const configure = (depth: number, descendants: number, children: number) =>
      admin(
        "budget",
        "delegation-tree",
        "set",
        project,
        "--max-depth",
        String(depth),
        "--max-descendants",
        String(descendants),
        "--max-children",
        String(children),
        "--reason",
        "Exercise the entire task tree.",
      );
    await configure(2, 2, 1);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      actor: "fixture-actor",
      token: sentinel.client,
    });
    const open = (policy?: SentinelPolicy) =>
      DelegationService.open({
        owner: manager,
        workspace,
        stateDirectory: join(root, "tasks"),
        policy,
        quotaMaxAge: 180,
      });
    let service = await open(policy);
    cleanup.unshift(() => service.close());
    const member = {
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      cwd: ".",
      objective: "metered:assignment-branch",
    };
    const first = await service.assignGroup({
      operationId: "root-team",
      concurrency: 1,
      assignments: [member],
    });
    const parentConversationId = first.members[0]?.childConversationId;
    if (!parentConversationId) throw new Error("Missing governed parent.");
    const child = { ...member, operationId: "nested", parentConversationId };
    service.close();
    service = await open();
    await expect(service.assign(child)).rejects.toMatchObject({
      code: "not_found",
    });
    service.close();
    service = await open(policy);
    const second = await service.assign(child);
    expect(second.status).toBe("completed");
    if (!second.childConversationId) throw new Error("Missing governed child.");
    expect(await service.assign(child)).toEqual(second);
    const tooDeep = {
      ...member,
      operationId: "third",
      parentConversationId: second.childConversationId,
    };
    const denied = (reason: string) => ({
      code: "policy_denied",
      decision: { reason: `delegation_tree_${reason}` },
    });
    await expect(service.assign(tooDeep)).rejects.toMatchObject(
      denied("depth_exhausted"),
    );
    const sibling = {
      operationId: "other-team",
      parentConversationId,
      concurrency: 1,
      assignments: [member],
    };
    await expect(service.assignGroup(sibling)).rejects.toMatchObject(
      denied("children_exhausted"),
    );
    await configure(3, 2, 2);
    await expect(service.assignGroup(sibling)).rejects.toMatchObject(
      denied("descendants_exhausted"),
    );
    expect(await effects(profiles.work)).toMatchObject({ threads: 2 });
    await configure(3, 3, 2);
    const allowed = await service.assignGroup(sibling);
    expect(allowed.members[0]?.status).toBe("completed");
    expect(await service.assignGroup(sibling)).toEqual(allowed);
    expect(await effects(profiles.work)).toMatchObject({ threads: 3 });
    await admin(
      "budget",
      "delegation-tree",
      "disable",
      project,
      "--reason",
      "Stop nested work.",
    );
    await expect(service.assign(tooDeep)).rejects.toMatchObject(
      denied("disabled"),
    );
    const parentId = first.members[0]?.assignmentId;
    if (!parentId) throw new Error("Missing parent assignment.");
    await configure(3, 5, 4);
    const authorize = policy.authorize.bind(policy);
    const review = vi
      .spyOn(policy, "authorize")
      .mockImplementationOnce(async (operation, options) => {
        const decision = await authorize(operation, options);
        expect(decision).toEqual(expect.any(String));
        await writeFile(join(root, "release-delegated-turns"), "");
        await expect
          .poll(async () => (await service.inspect(parentId)).status, {
            timeout: 15000,
          })
          .toBe("awaiting_report");
        return decision;
      });
    await expect(
      service.assign({ ...child, operationId: "settled-during-authorization" }),
    ).rejects.toMatchObject({ code: "assignment_not_ready" });
    expect(review).toHaveBeenCalledOnce();
    review.mockRestore();
    service.close();
    const prepare = vi.spyOn(manager, "prepareDelegatedStartRoute");
    service = await open(policy);
    await expect(
      service.assign({ ...child, operationId: "late-child" }),
    ).rejects.toMatchObject({
      code: "assignment_not_ready",
    });
    expect(prepare).not.toHaveBeenCalled();
    prepare.mockRestore();
    expect(await effects(profiles.work)).toMatchObject({ threads: 3 });
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

async function requireReplacementTarget(
  python: string,
  root: string,
  kind: "target" | "runtime" = "target",
) {
  await execute(python, [
    "-c",
    `
import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
doc = json.loads(files("sentinel").joinpath("examples", "delegation-replacement-" + sys.argv[3] + ".json").read_text())
doc["scope"]["id"] = sys.argv[2]
draft = s.save_draft(doc)
s.publish(doc["id"], expected_generation=draft["draft_generation"])
`,
    join(root, "sentinel.sqlite3"),
    project,
    kind,
  ]);
}

test("replacement target rule keeps parentless workers on the exact admitted destination", {
  timeout: windows ? 300_000 : 120_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "rpt-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, manager } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        ["delegation.reassign"],
        [],
        12,
      );
    await requireReplacementTarget(paths.policyPython, root);
    const options = {
      owner: manager,
      workspace,
      stateDirectory: join(root, "journal"),
      quotaMaxAge: 180,
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    };
    await mkdir(join(workspace, "child"));
    await writeFile(
      join(workspace, "child", ".fixture-model"),
      "fixture-model",
    );
    let service = await DelegationService.open(options);
    cleanup.unshift(() => service.close());
    const target = {
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      cwd: "child",
      objective: "metered:assignment-child",
    };
    for (const [index, change] of [
      { cwd: "." },
      { environmentId: profiles.peer.environmentId },
      {},
    ].entries()) {
      await writeFile(join(profiles.work.native, "reject-first-turn"), "");
      const failed = await service.assign({
        ...target,
        operationId: `worker-${index}`,
      });
      if (!failed.assignmentId || !failed.attemptId)
        throw new Error(JSON.stringify(failed));
      expect(await service.inspect(failed.assignmentId)).toMatchObject({
        status: "failed",
      });
      service.close();
      service = await DelegationService.open(options);
      const replacement = {
        ...target,
        ...change,
        assignmentId: failed.assignmentId,
        attemptId: failed.attemptId,
        operationId: `retry-${index}`,
      };
      const before = await effects(profiles.work);
      if (index < 2) {
        await expect(service.reassign(replacement)).rejects.toMatchObject({
          code: "policy_denied",
          decision: { reason: "deny_rule_matched" },
        });
        expect(await effects(profiles.work)).toEqual(before);
        expect(await effects(profiles.peer)).toMatchObject({ threads: 0 });
      } else {
        const accepted = await service.reassign(replacement);
        expect(accepted).toMatchObject({ status: "completed" });
        expect(await service.reassign(replacement)).toEqual(accepted);
        expect(await effects(profiles.work)).toMatchObject({
          threads: before.threads + 1,
        });
      }
    }
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

async function publishParentTargetRules(python: string, root: string) {
  await execute(python, [
    "-c",
    `
import json, sys
from importlib.resources import files
import sentinel
service = sentinel.Sentinel(sys.argv[1])
example = files("sentinel").joinpath("examples", "delegation-parent-target.json")
for verb in ("assign", "reassign"):
    doc = json.loads(example.read_text())
    doc["scope"]["id"] = sys.argv[2]
    doc["id"] += "-" + verb
    doc["operation"] = "delegation." + verb
    draft = service.save_draft(doc)
    service.publish(doc["id"], expected_generation=draft["draft_generation"])
`,
    join(root, "sentinel.sqlite3"),
    project,
  ]);
}

test("unpinned Suite parent targets govern direct and captured delegation", {
  timeout: windows ? 240_000 : 115_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "upt-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, carrier, actor, peerClient } =
      await startProviderFixture(root, paths, cleanup, [], [], 10);
    await publishParentTargetRules(paths.policyPython, root);
    const suite = pinChatFixture(
      paths,
      root,
      sentinel.url,
      workspace,
      carrier,
      actor,
      peerClient,
    );
    cleanup.unshift(async () => {
      await suite("cleanup");
    });
    const create = async (key: string, worker: Environment) => {
      const result = await suite(
        "chat-create",
        {
          key,
          profile: "work",
          provider: "codex",
          model: "fixture-model",
          cwd: workspace,
          permissionMode: "read-only",
          suiteTools: true,
          toolWorkerEnvironmentId: worker.environmentId,
          toolWorkerPermissionMode: "read-only",
        },
        "retry",
      );
      expect(result, JSON.stringify(result)).toMatchObject({
        response: { sessionConfirmed: true },
      });
    };
    const capture = (parent: string, worker: Environment, swapParent = false) =>
      suite(
        "captured-tool",
        {
          parent,
          fixtureSwapParentAtHandoff: swapParent,
          name: "delegate_conversation_task",
          arguments: {
            provider: "codex",
            environment_id: worker.environmentId,
            cwd: workspace,
            operation_id: swapParent ? "changed-parent" : "target-worker",
            settings: { model: "fixture-model" },
            instruction: "Check the parent workspace.",
          },
        },
        "retry",
      );
    const chatId = "target-chat";
    await create(chatId, profiles.work);
    const direct = () =>
      suite(
        "chat-delegation",
        {
          chatId,
          command: {
            name: "assign",
            operationId: "direct",
            objective: "Check the parent workspace.",
          },
        },
        "retry",
      );
    const assigned = await direct();
    expect(assigned, JSON.stringify(assigned)).toMatchObject({
      response: { status: "completed" },
    });
    expect(await direct()).toEqual(assigned);
    const captured = await capture(chatId, profiles.work);
    expect(captured, JSON.stringify(captured)).toMatchObject({
      response: { status: "completed" },
    });
    expect(await capture(chatId, profiles.work)).toEqual(captured);
    const original = await effects(profiles.work);
    const swapped = await capture(chatId, profiles.work, true);
    expect(swapped, JSON.stringify(swapped)).toMatchObject({
      response: {
        status: "failed",
        result: null,
        policy_decision_id: expect.any(String),
        error: { code: "receipt_mismatch" },
      },
    });
    expect(await effects(profiles.work)).toEqual(original);
    await create("other-target", profiles.peer);
    const before = await effects(profiles.peer);
    const denied = await capture("other-target", profiles.peer);
    expect(denied, JSON.stringify(denied)).toMatchObject({
      error: {
        code: "policy_denied",
        message: expect.stringContaining("deny_rule_matched"),
      },
    });
    expect(await effects(profiles.peer)).toEqual(before);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("disabled goals follow an individual assignment through nesting and replacement after restart", {
  timeout: windows ? 300_000 : 120_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "gwr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { admin, sentinel, workspace, profiles, manager } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        ["delegation.reassign"],
        ["--hold-delegation-first-turns"],
        12,
      );
    await admin(
      "budget",
      "delegation-tree",
      "set",
      project,
      "--max-depth",
      "3",
      "--max-children",
      "4",
      "--max-descendants",
      "5",
      "--reason",
      "Bind each nested task to the original owner.",
    );
    await execute(paths.policyPython, [
      "-c",
      `
import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
doc = json.loads(files("sentinel").joinpath("examples", "codex-worker-goals.json").read_text())
doc["scope"]["id"] = sys.argv[2]
draft = s.save_draft(doc)
s.publish(doc["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      project,
    ]);
    const options = {
      owner: manager,
      workspace,
      stateDirectory: join(root, "journal"),
      quotaMaxAge: 180,
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    };
    let service = await DelegationService.open(options);
    cleanup.unshift(() => service.close());
    const target = {
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      cwd: ".",
      objective: "metered:assignment-child",
    };
    await expect(
      service.assign({ ...target, operationId: "missing" }),
    ).rejects.toMatchObject({ code: "policy_denied" });
    expect(await effects(profiles.work)).toMatchObject({
      threads: 0,
      turns: 0,
    });
    const first = await service.assign({
      ...target,
      operationId: "restricted",
      disableGoals: true,
    });
    if (!first.childConversationId) throw new Error(JSON.stringify(first));
    service.close();
    service = await DelegationService.open(options);
    await writeFile(join(profiles.work.native, "reject-first-turn"), "");
    const failed = await service.assign({
      ...target,
      operationId: "child",
      parentConversationId: first.childConversationId,
    });
    if (!failed.assignmentId || !failed.attemptId)
      throw new Error(JSON.stringify(failed));
    expect(await service.inspect(failed.assignmentId)).toMatchObject({
      status: "failed",
    });
    service.close();
    service = await DelegationService.open(options);
    const replacement = {
      ...target,
      operationId: "replacement",
      assignmentId: failed.assignmentId,
      attemptId: failed.attemptId,
    };
    const accepted = await service.reassign(replacement);
    expect(accepted, JSON.stringify(accepted)).toMatchObject({
      status: "completed",
    });
    expect(await service.reassign(replacement)).toEqual(accepted);
    for (const receipt of [first, failed, accepted]) {
      if (!receipt.policyDecisionId)
        throw new Error("Missing worker decision.");
      const events = JSON.parse(
        (await admin("audit", "--reference", receipt.policyDecisionId)).stdout,
      );
      expect(events).toContainEqual(
        expect.objectContaining({
          kind: "decision",
          payload: expect.objectContaining({
            decision: expect.objectContaining({
              disable_goals: true,
              codex_worker_restriction: "read-only",
            }),
          }),
        }),
      );
    }
    const before = await effects(profiles.work);
    await writeFile(join(profiles.work.native, "ignore-goal-pin"), "");
    const ignored = await service.assign({
      ...target,
      operationId: "ignored",
      disableGoals: true,
    });
    expect(ignored.status).not.toBe("completed");
    expect(await effects(profiles.work)).toEqual(before);
    await writeFile(join(root, "release-delegated-turns"), "");
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("a general allow cannot confirm a read-only worker restriction", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1",
    token: "fixture",
    project,
    actor: "fixture-actor",
  });
  const request = {
    operation: "delegation.assign",
    operationKey: "assign",
    target: "fixture",
    route: "a".repeat(64),
    scope: "scope",
    intentDigest: "b".repeat(64),
    context: {
      provider: "codex",
      permission_mode: "read-only",
      codex_worker_restriction: "read-only",
    },
  };
  const allow = {
    schema_version: 1,
    decision_id: "decision",
    effect: "ALLOW",
    reason: "allowed",
  };
  const send = vi.spyOn(globalThis, "fetch");
  try {
    const turn = {
      ...request,
      operation: "conversation.send",
      context: { turn_launch_decision_id: "original" },
    };
    for (const evidence of [{}, { turn_launch_decision_id: "unrelated" }]) {
      send.mockResolvedValueOnce(Response.json({ ...allow, ...evidence }));
      await expect(policy.authorize(turn)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    }
    send.mockResolvedValueOnce(Response.json({ ...allow, ...turn.context }));
    await expect(policy.authorize(turn)).resolves.toBe("decision");
    for (const evidence of [{}, { codex_permission_mode: "read-only" }]) {
      send.mockResolvedValueOnce(Response.json({ ...allow, ...evidence }));
      await expect(policy.authorize(request)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    }
    send.mockResolvedValueOnce(
      Response.json({ ...allow, codex_worker_restriction: "read-only" }),
    );
    expect(await policy.authorize(request)).toBe("decision");
    const restricted = {
      ...request,
      context: { ...request.context, disable_goals: true },
    };
    for (const operation of ["delegation.assign", "delegation.reassign"]) {
      const worker = { ...restricted, operation };
      for (const evidence of [
        {},
        { disable_goals: false },
        { disable_goals: 1 },
      ]) {
        send.mockResolvedValueOnce(
          Response.json({
            ...allow,
            codex_worker_restriction: "read-only",
            ...evidence,
          }),
        );
        await expect(policy.authorize(worker)).rejects.toMatchObject({
          code: "policy_unavailable",
        });
      }
      send.mockResolvedValueOnce(
        Response.json({
          ...allow,
          codex_worker_restriction: "read-only",
          disable_goals: true,
        }),
      );
      expect(await policy.authorize(worker)).toBe("decision");
    }
    const captured = {
      ...request,
      context: {
        provider: "codex",
        permission_mode: "read-only",
        suite_worker_mode: "read-only",
      },
    };
    for (const evidence of [
      {},
      { codex_permission_mode: "read-only" },
      { suite_worker_mode: "full-access" },
    ]) {
      send.mockResolvedValueOnce(Response.json({ ...allow, ...evidence }));
      await expect(policy.authorize(captured)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    }
    send.mockResolvedValueOnce(
      Response.json({ ...allow, suite_worker_mode: "read-only" }),
    );
    expect(await policy.authorize(captured)).toBe("decision");
    const selection = `sha256:${"1".repeat(64)}`;
    const worker = {
      ...captured,
      context: {
        ...captured.context,
        suite_worker_mcp: {
          selection_digest: selection,
          resource_digest: `sha256:${"2".repeat(64)}`,
          suite_tool_capture_digest: `sha256:${"3".repeat(64)}`,
          required_count: 0,
          server_count: 1,
        },
      },
    };
    const preset = { ...allow, suite_worker_mode: "read-only" };
    for (const evidence of [
      {},
      {
        suite_worker_mcp_digest:
          worker.context.suite_worker_mcp.resource_digest,
      },
    ]) {
      send.mockResolvedValueOnce(Response.json({ ...preset, ...evidence }));
      await expect(policy.authorize(worker)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    }
    send.mockResolvedValueOnce(
      Response.json({ ...preset, suite_worker_mcp_digest: selection }),
    );
    expect(await policy.authorize(worker)).toBe("decision");
    const task = {
      task_id: randomUUID(),
      worker_id: randomUUID(),
      capture_digest: selection,
    };
    const enrolled = {
      ...captured,
      context: { ...captured.context, suite_task_tools: task },
    };
    send.mockResolvedValueOnce(Response.json(preset));
    await expect(policy.authorize(enrolled)).rejects.toMatchObject({
      code: "policy_unavailable",
    });
    send.mockResolvedValueOnce(
      Response.json({ ...preset, suite_task_tool_review: true }),
    );
    expect(await policy.authorize(enrolled)).toBe("decision");
    const live = {
      ...request,
      operation: "delegation.worker_tools",
      target: task.worker_id,
      context: { suite_task_tools: task, mcp_inventory_digest: selection },
    };
    for (const reply of [
      {},
      { suite_task_tool_review: true },
      { suite_task_inventory_digest: `sha256:${"2".repeat(64)}` },
    ]) {
      send.mockResolvedValueOnce(Response.json({ ...allow, ...reply }));
      await expect(policy.authorize(live)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    }
    send.mockResolvedValueOnce(
      Response.json({ ...allow, suite_task_inventory_digest: selection }),
    );
    expect(await policy.authorize(live)).toBe("decision");
  } finally {
    send.mockRestore();
  }
});

test("verified parent target rules constrain nested launches and replacements after restart", {
  timeout: windows ? 240_000 : 115_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "dpt-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { admin, sentinel, workspace, profiles, manager } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        ["delegation.reassign", "conversation.send", "conversation.fork"],
        ["--hold-delegation-first-turns"],
        10,
      );
    await admin(
      "budget",
      "delegation-tree",
      "set",
      project,
      "--max-depth",
      "3",
      "--max-children",
      "4",
      "--max-descendants",
      "5",
      "--reason",
      "Protect the delegated subtree.",
    );
    await publishParentTargetRules(paths.policyPython, root);
    const options = {
      owner: manager,
      workspace,
      stateDirectory: join(root, "journal"),
      quotaMaxAge: 180,
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    };
    await mkdir(join(workspace, "team", "child", "leaf"), { recursive: true });
    await mkdir(join(workspace, "team-sibling"));
    for (const dir of ["team", "team-sibling", "team/child", "team/child/leaf"])
      await writeFile(join(workspace, dir, ".fixture-model"), "fixture-model");
    const conversations = await ConversationService.open(options);
    cleanup.unshift(() => conversations.close());
    const parent = await conversations.start({
      operationId: "parent-start",
      provider: "codex",
      environmentId: profiles.work.environmentId,
      cwd: "team",
      model: "fixture-model",
    });
    if (!parent.conversationId) throw new Error("Missing parent start");
    let service = await DelegationService.open(options);
    cleanup.unshift(() => service.close());
    const first = {
      operationId: "first",
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      parentConversationId: parent.conversationId,
      cwd: "team/child",
      objective: "metered:assignment-child",
    };
    const refused = {
      code: "policy_denied",
      decision: { reason: "deny_rule_matched" },
    };
    await expect(
      service.assign({ ...first, operationId: "sibling", cwd: "team-sibling" }),
    ).rejects.toMatchObject(refused);
    await expect(
      service.assign({
        ...first,
        operationId: "other",
        environmentId: profiles.peer.environmentId,
      }),
    ).rejects.toMatchObject(refused);
    const conversationId = parent.conversationId;
    const sent = await conversations.send({
      operationId: "settle-parent",
      conversationId,
      text: "metered:first",
    });
    expect(sent.status).toBe("accepted");
    await vi.waitFor(
      async () => {
        expect(
          await manager.inspectConversationForkQuota(conversationId, 120),
        ).toMatchObject({ last_turn_id: expect.any(String) });
      },
      { timeout: 15000, interval: 100 },
    );
    const fork = await conversations.control({
      action: "fork",
      operationId: "unpinned-fork",
      conversationId,
    });
    if (!fork.conversationId) throw new Error(JSON.stringify(fork));
    service.close();
    service = await DelegationService.open(options);
    const child = {
      ...first,
      operationId: "fork-child",
      parentConversationId: fork.conversationId,
    };
    await expect(
      service.assign({
        ...child,
        operationId: "fork-escape",
        cwd: "team-sibling",
      }),
    ).rejects.toMatchObject(refused);
    await symlink(
      join(workspace, "team-sibling"),
      join(workspace, "team", "link"),
      windows ? "junction" : "dir",
    );
    await expect(
      service.assign({ ...child, operationId: "fork-link", cwd: "team/link" }),
    ).rejects.toMatchObject(refused);
    await expect(
      service.assign({
        ...child,
        operationId: "fork-alias",
        environmentId: profiles.peer.environmentId,
      }),
    ).rejects.toMatchObject(refused);
    await expect(
      service.assign({
        ...child,
        operationId: "fork-permission",
        permissionMode: "read-only",
      }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    const read = vi.spyOn(manager, "inspectDelegationParentTarget");
    const admitted = await service.assign(child);
    expect(admitted, JSON.stringify(admitted)).toMatchObject({
      status: "completed",
      childConversationId: expect.any(String),
    });
    expect(read).toHaveBeenCalledTimes(1);
    const proof = read.mock.calls[0]?.[0];
    if (!proof) throw new Error("Missing fork target request");
    expect(proof).toMatchObject({
      conversationId: fork.conversationId,
      forkParentId: conversationId,
    });
    await expect(
      manager.inspectDelegationParentTarget({
        ...proof,
        forkParentId: "other",
      }),
    ).rejects.toMatchObject({ code: "receipt_mismatch" });
    await expect(
      manager.inspectDelegationParentTarget({ ...proof, operationId: "other" }),
    ).rejects.toMatchObject({ code: "receipt_mismatch" });
    await expect(
      manager.inspectDelegationParentTarget({ ...proof, conversationId }),
    ).rejects.toMatchObject({ code: "receipt_mismatch" });
    read.mockRestore();
    expect(await service.assign(child)).toEqual(admitted);
    const assigned = await service.assign(first);
    if (!assigned.childConversationId)
      throw new Error("Missing assigned child.");
    service.close();
    service = await DelegationService.open(options);
    const nested = {
      ...first,
      operationId: "nested",
      parentConversationId: assigned.childConversationId,
    };
    await expect(
      service.assign({ ...nested, operationId: "escape", cwd: "team" }),
    ).rejects.toMatchObject(refused);
    await writeFile(join(profiles.work.native, "reject-first-turn"), "");
    const failed = await service.assign({ ...nested, cwd: "team/child/leaf" });
    if (!failed.assignmentId || !failed.attemptId)
      throw new Error("Missing rejected attempt.");
    expect(await service.inspect(failed.assignmentId)).toMatchObject({
      status: "failed",
    });
    const retry = {
      operationId: "replace",
      assignmentId: failed.assignmentId,
      attemptId: failed.attemptId,
      provider: first.provider,
      environmentId: first.environmentId,
      cwd: "team",
      objective: first.objective,
    };
    await expect(service.reassign(retry)).rejects.toMatchObject(refused);
    expect(await effects(profiles.work)).toMatchObject({
      threads: 4,
      rejected: 1,
    });
    // The denied replacement above has already claimed its operation key.
    await writeFile(join(profiles.work.native, "reject-first-turn"), "");
    const waiting = await service.assign({
      ...nested,
      operationId: "awaiting-replacement",
      cwd: "team/child/leaf",
    });
    if (!waiting.assignmentId || !waiting.attemptId)
      throw new Error("Missing independent failed attempt.");
    expect(await service.inspect(waiting.assignmentId)).toMatchObject({
      status: "failed",
    });
    if (!assigned.policyDecisionId || !failed.policyDecisionId)
      throw new Error("Expected both restricted worker decisions.");
    await admin(
      "decision-grant",
      "revoke",
      project,
      assigned.policyDecisionId,
      "--operator",
      "fixture-admin",
      "--reason",
      "End this worker branch.",
    );
    const view = await admin(
      "decision-grant",
      "show",
      project,
      failed.policyDecisionId,
    );
    expect(JSON.parse(view.stdout)).toMatchObject({
      kind: "worker_access",
      state: "ancestor_inactive",
    });
    service.close();
    service = await DelegationService.open(options);
    const inactive = {
      code: "policy_denied",
      decision: { reason: "worker_grant_inactive" },
    };
    await expect(
      service.assign({
        ...nested,
        operationId: "after-revocation",
        cwd: "team/child/leaf",
      }),
    ).rejects.toMatchObject(inactive);
    await expect(
      service.reassign({
        ...retry,
        assignmentId: waiting.assignmentId,
        attemptId: waiting.attemptId,
        operationId: "retry-after-revocation",
        cwd: "team/child/leaf",
      }),
    ).rejects.toMatchObject(inactive);
    // Retained receipts are still available without a second native launch.
    expect(await service.assign(first)).toEqual(assigned);
    expect(await effects(profiles.work)).toMatchObject({
      threads: 5,
      rejected: 2,
    });
    // A parentless worker still needs a native restriction.
    await writeFile(join(profiles.work.native, "reject-first-turn"), "");
    const rootAttempt = await service.assign({
      ...first,
      operationId: "unbound",
      parentConversationId: undefined,
    });
    if (!rootAttempt.assignmentId || !rootAttempt.attemptId)
      throw new Error("Missing unbound attempt.");
    const replace = {
      ...retry,
      assignmentId: rootAttempt.assignmentId,
      attemptId: rootAttempt.attemptId,
      operationId: "retry-unbound",
    };
    service.close();
    service = await DelegationService.open(options);
    for (const change of [
      { permissionMode: "workspace-write" as const },
      { permissionMode: "read-only" as const },
      { provider: "opencode" as const },
    ])
      await expect(
        service.reassign({ ...replace, ...change }),
      ).rejects.toMatchObject({
        code: "authority_changed",
      });
    const replaced = await service.reassign(replace);
    expect(replaced).toMatchObject({ status: "completed" });
    expect(await service.reassign(replace)).toEqual(replaced);
    const readOnly = { sandbox: "read-only", approvalPolicy: "on-request" };
    expect(
      (await readFile(join(profiles.work.native, "access.jsonl"), "utf8"))
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line)),
    ).toEqual(Array(6).fill(readOnly));
    const beforeMismatch = await effects(profiles.work);
    await writeFile(join(profiles.work.native, "unexpected-access"), "");
    const mismatch = await service.assign({
      ...first,
      operationId: "bad-receipt",
    });
    expect(mismatch.status).not.toBe("completed");
    expect(await effects(profiles.work)).toEqual({
      ...beforeMismatch,
      threads: beforeMismatch.threads + 1,
    });
    expect(await effects(profiles.peer)).toMatchObject({ threads: 0 });
    await writeFile(join(root, "release-delegated-turns"), "");
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("revoked Codex launches block fresh sends and queued delivery after restart", {
  timeout: windows ? 240_000 : 100_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "tgr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { admin, sentinel, workspace, profiles, manager } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        [
          "conversation.send",
          "conversation.queue",
          "conversation.queue_dispatch",
          "conversation.steer",
          "conversation.fork",
        ],
        ["--hold-first-turn"],
        8,
      );
    const options = {
      owner: manager,
      workspace,
      stateDirectory: join(root, "turns"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    };
    let service = await ConversationService.open({
      ...options,
      quotaMaxAge: 180,
    });
    cleanup.unshift(() => service.close());
    const target = {
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      cwd: ".",
      model: "fixture-model",
    };
    const launch = await service.start({
      ...target,
      operationId: "pinned",
      permissionMode: "read-only",
    });
    const { conversationId, policyDecisionId } = launch;
    if (!conversationId || !policyDecisionId)
      throw new Error(JSON.stringify(launch));
    service.close();
    service = await ConversationService.open(options);
    const first = {
      conversationId,
      operationId: "active",
      text: "metered:first",
    };
    const accepted = await service.send(first);
    if (!accepted.turnId) throw new Error(JSON.stringify(accepted));
    const queued = await service.control({
      action: "queue",
      mode: "after_turn",
      operationId: "held",
      text: "metered:queued",
      conversationId,
      turnId: accepted.turnId,
    });
    if (!queued.queueId) throw new Error(JSON.stringify(queued));
    const revoke = (id: string) =>
      admin(
        "decision-grant",
        "revoke",
        project,
        id,
        "--operator",
        "fixture-admin",
        "--reason",
        "Stop new inference on this launch.",
      );
    await revoke(policyDecisionId);
    const inactive = {
      code: "policy_denied",
      decision: { reason: "worker_grant_inactive" },
    };
    await expect(
      service.control({
        action: "steer",
        operationId: "withdrawn-steer",
        text: "withdrawn",
        conversationId,
        turnId: accepted.turnId,
      }),
    ).rejects.toMatchObject(inactive);
    await writeFile(join(root, "release-first-turn"), "");
    const id = queued.queueId;
    await vi.waitFor(
      async () => {
        expect(
          await manager.inspectQueueAdmission(conversationId, id),
        ).toMatchObject({ ready: true });
      },
      { timeout: 15000, interval: 100 },
    );
    const before = await effects(profiles.work);
    expect(before.turns).toBe(1);
    service.close();
    service = await ConversationService.open(options);
    await expect(
      service.dispatchQueue({
        conversationId,
        queueOperationId: "held",
        operationId: "release-held",
      }),
    ).rejects.toMatchObject(inactive);
    await expect(
      service.send({ ...first, operationId: "fresh" }),
    ).rejects.toMatchObject(inactive);
    expect(await service.send(first)).toEqual(accepted);
    expect(
      await manager.inspectQueueAdmission(conversationId, id),
    ).toMatchObject({ ready: true });
    expect(await effects(profiles.work)).toEqual(before);
    service.close();
    service = await ConversationService.open({ ...options, quotaMaxAge: 180 });
    const separate = await service.start({
      ...target,
      operationId: "limited",
      maxBackgroundAgents: 0,
    });
    if (!separate.conversationId || !separate.policyDecisionId)
      throw new Error(JSON.stringify(separate));
    const second = {
      conversationId: separate.conversationId,
      operationId: "permitted",
      text: "metered:second",
    };
    expect(await service.send(second)).toMatchObject({ status: "accepted" });
    await revoke(separate.policyDecisionId);
    await expect(
      service.send({ ...second, operationId: "after-limit-ended" }),
    ).rejects.toMatchObject(inactive);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("pinned Codex permissions follow delegation, narrowing, recovery and native confirmation", {
  timeout: windows ? 240_000 : 110_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "dpm-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { admin, sentinel, workspace, profiles, manager } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        ["delegation.reassign", "conversation.send", "conversation.fork"],
        ["--hold-delegation-first-turns"],
        12,
      );
    await admin(
      "budget",
      "delegation-tree",
      "set",
      project,
      "--max-depth",
      "3",
      "--max-children",
      "8",
      "--max-descendants",
      "10",
      "--reason",
      "Exercise inherited permissions.",
    );
    const options = {
      owner: manager,
      workspace,
      stateDirectory: join(root, "tasks"),
      quotaMaxAge: 180,
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    };
    const target = {
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      cwd: ".",
      model: "fixture-model",
    };
    const start = {
      ...target,
      operationId: "controller",
      maxBackgroundAgents: 2,
      permissionMode: "workspace-write" as const,
    };
    const conversations = await ConversationService.open(options);
    cleanup.unshift(() => conversations.close());
    const parent = await conversations.start(start);
    expect(parent, JSON.stringify(parent)).toMatchObject({
      status: "completed",
      launch: { permissionMode: "workspace-write" },
    });
    if (!parent.conversationId) throw new Error("Missing pinned controller.");
    await expect(
      conversations.start({ ...start, permissionMode: "read-only" }),
    ).rejects.toMatchObject({ code: "conflict" });
    let service = await DelegationService.open(options);
    cleanup.unshift(() => service.close());
    const member = { ...target, objective: "metered:assignment-review" };
    const child = {
      ...member,
      parentConversationId: parent.conversationId,
      operationId: "child",
    };
    const refused = (reason: string) => ({
      code: "policy_denied",
      decision: { reason },
    });
    await expect(
      service.assign({
        ...child,
        operationId: "elevated",
        permissionMode: "full-access",
      }),
    ).rejects.toMatchObject(refused("codex_access_escalation"));
    await expect(
      service.assign({
        ...child,
        operationId: "other-env",
        environmentId: profiles.peer.environmentId,
      }),
    ).rejects.toMatchObject(refused("codex_access_target_changed"));
    const conversationId = parent.conversationId;
    const sent = await conversations.send({
      operationId: "settle-controller",
      conversationId,
      text: "metered:first",
    });
    expect(sent.status).toBe("accepted");
    await vi.waitFor(
      async () => {
        expect(
          await manager.inspectConversationForkQuota(conversationId, 120),
        ).toMatchObject({ last_turn_id: expect.any(String) });
      },
      { timeout: 15000, interval: 100 },
    );
    const fork = await conversations.control({
      action: "fork",
      conversationId,
      operationId: "pinned-fork",
    });
    if (!fork.conversationId) throw new Error(JSON.stringify(fork));
    await expect(
      service.assign({
        ...child,
        parentConversationId: fork.conversationId,
        operationId: "fork-escalation",
        permissionMode: "workspace-auto",
      }),
    ).rejects.toMatchObject(refused("codex_access_escalation"));
    await expect(
      service.assign({
        ...child,
        parentConversationId: fork.conversationId,
        operationId: "fork-capacity",
        maxBackgroundAgents: 3,
      }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    const delegated = vi.spyOn(manager, "delegateConversation");
    const worker = await service.assign(child);
    expect(delegated.mock.calls.at(-1)?.[0].maxBackgroundAgents).toBe(2);
    expect(worker, JSON.stringify(worker)).toMatchObject({
      status: "completed",
    });
    if (!worker.childConversationId) throw new Error("Missing first worker.");
    service.close();
    service = await DelegationService.open(options);
    expect(await service.assign(child)).toEqual(worker);
    const review = {
      ...member,
      permissionMode: "read-only" as const,
      maxBackgroundAgents: 0,
    };
    const group = await service.assignGroup({
      operationId: "review-team",
      parentConversationId: worker.childConversationId,
      concurrency: 1,
      assignments: [review],
    });
    expect(delegated.mock.calls.at(-1)?.[0].maxBackgroundAgents).toBe(0);
    const reader = group.members[0]?.childConversationId;
    if (!reader) throw new Error(JSON.stringify(group));
    await expect(
      service.assign({
        ...child,
        parentConversationId: reader,
        operationId: "wider",
        permissionMode: "workspace-write",
      }),
    ).rejects.toMatchObject(refused("codex_access_escalation"));
    await writeFile(join(profiles.work.native, "reject-first-turn"), "");
    const failed = await service.assign({
      ...child,
      operationId: "needs-replacement",
      maxBackgroundAgents: 1,
      permissionMode: "read-only",
    });
    if (!failed.assignmentId || !failed.attemptId)
      throw new Error("Missing failed attempt.");
    expect(await service.inspect(failed.assignmentId)).toMatchObject({
      status: "failed",
    });
    const retry = {
      ...member,
      operationId: "replace",
      assignmentId: failed.assignmentId,
      attemptId: failed.attemptId,
    };
    const replaced = await service.reassign(retry);
    expect(delegated.mock.calls.at(-1)?.[0].maxBackgroundAgents).toBe(1);
    expect(replaced).toMatchObject({ status: "completed" });
    expect(await service.reassign(retry)).toEqual(replaced);
    const access = async () =>
      (await readFile(join(profiles.work.native, "access.jsonl"), "utf8"))
        .trim()
        .split("\n")
        .map((row) => JSON.parse(row));
    const write = { sandbox: "workspace-write", approvalPolicy: "on-request" };
    const read = { sandbox: "read-only", approvalPolicy: "on-request" };
    expect(await access()).toEqual([write, write, write, read, read, read]);
    const before = await effects(profiles.work);
    await writeFile(join(profiles.work.native, "unexpected-access"), "");
    const changed = await service.assign({
      ...child,
      operationId: "changed",
      permissionMode: "read-only",
    });
    expect(changed.status).not.toBe("completed");
    expect(await effects(profiles.work)).toEqual({
      ...before,
      threads: before.threads + 1,
    });
    expect(await access()).toEqual([
      write,
      write,
      write,
      read,
      read,
      read,
      read,
    ]);
    expect(await effects(profiles.peer)).toMatchObject({ threads: 0 });
    if (!parent.policyDecisionId) throw new Error("Missing original launch.");
    await admin(
      "decision-grant",
      "revoke",
      project,
      parent.policyDecisionId,
      "--operator",
      "fixture-admin",
      "--reason",
      "End the original controller.",
    );
    const originalEffects = await effects(profiles.work);
    await expect(
      conversations.send({
        operationId: "revoked-fork-send",
        conversationId: fork.conversationId,
        text: "metered:after-end",
      }),
    ).rejects.toMatchObject(refused("worker_grant_inactive"));
    expect(await effects(profiles.work)).toEqual(originalEffects);
    await writeFile(join(root, "release-delegated-turns"), "");
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test.for([
  "standalone",
  "suite",
  "paired",
  "paired-cap",
  "suite-cap",
  "supervisor-cap",
  "project-cap",
  "project",
  "supervisor",
] as const)(
  "%s real Codex access receipts enforce the reviewed workspace policy",
  {
    timeout: windows ? 240_000 : 120_000,
  },
  async (scenario, context) => {
    const capOnly = scenario.endsWith("-cap");
    const route = scenario.replace("-cap", "");
    const paths = fixturePaths();
    const codex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
    if (!paths || !codex) return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "dpr-"));
    const cleanup: (() => void | Promise<void>)[] = [];
    try {
      const sentinel = await startSentinel(root);
      cleanup.unshift(sentinel.close);
      await execute(paths.policyPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
import json
from importlib.resources import files
capacity_only = sys.argv[3] == "true"
if not capacity_only:
    review = json.loads(files("sentinel").joinpath("examples", "codex-workspace-review.json").read_text())
    review["scope"]["id"] = sys.argv[2]
    draft = s.save_draft(review)
    s.publish(review["id"], expected_generation=draft["draft_generation"])
    for action in ("fork", "resume"):
        policy = json.loads(files("sentinel").joinpath("examples", f"codex-{action}-review.json").read_text())
        policy["scope"]["id"] = sys.argv[2]
        draft = s.save_draft(policy)
        s.publish(policy["id"], expected_generation=draft["draft_generation"])
for op in ("conversation.start", "delegation.assign", "delegation.inspect", "supervision.create",
           "supervision.launch", "supervision.evaluate", "conversation.send", "conversation.fork", "conversation.resume"):
    # The loopback provider has no paying account. The paired project relay
    # does not supply a turn model, so authorize only its known source here.
    key = "conversation-quota" if op == "conversation.start" else op
    if op == "conversation.send" and sys.argv[4] == "project":
        key = "conversation-send-model"
    field = ("context.codex_access.launch_decision_id" if op in ("conversation.fork", "conversation.resume")
             else "context.codex_access" if op in ("delegation.assign", "conversation.start") else "resource_id")
    if capacity_only and op in ("conversation.start", "delegation.assign", "conversation.resume", "conversation.fork"):
        field = "context.max_background_agents"
    policy=dict(schema_version=1,id=key,scope={"type":"project","id":sys.argv[2]},operation=op,
                rules=[dict(id="start",effect="ALLOW",reason="Qualify native sandbox receipts.",
                       when=dict(field=field,op="exists"))])
    if key == "conversation-send-model":
        policy["rules"][0]["when"] = dict(field="context.source",op="eq",value="suite_connect_project")
    if capacity_only and sys.argv[4] == "suite" and op == "delegation.assign":
        policy["rules"][0]["when"] = dict(all=[
            dict(field="context.max_background_agents",op="eq",value=1),
            dict(field="context.suite_delegation_access.parent_mode",op="eq",value="workspace-write"),
            dict(field="context.permission_mode",op="eq",value="workspace-write"),
        ])
    draft=s.save_draft(policy, expected_generation=s.get_policy(key)["draft_generation"] if key != op else 0)
    s.publish(key,expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        project,
        String(capOnly),
        route,
      ]);
      const carrier = await startFixture(
        paths.carrierPython,
        "carrier-incident-host",
        [root],
        cleanup,
        {
          ...process.env,
          PYTHONPATH:
            process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE ??
            process.env.PYTHONPATH,
        },
      );
      const output = await startFixture(
        paths.python,
        "turn-spend-owner",
        [
          root,
          paths.suite,
          codex,
          "--delegation",
          "--native-codex-binary",
          ...(["suite", "paired", "supervisor", "project"].includes(route)
            ? ["--agent-capacity"]
            : []),
        ],
        cleanup,
        {
          ...process.env,
          CARRIER_URL: carrier,
          CARRIER_DATABASE: join(root, "carrier.sqlite3"),
        },
      );
      const { descriptor, environmentId, workspace } = JSON.parse(output);
      if (route !== "standalone") {
        const { offlineEnvironment } = JSON.parse(output);
        if (!offlineEnvironment || offlineEnvironment.HOME !== join(root, "h"))
          throw new Error("Missing private native profile");
        if (route === "paired" || route === "project") {
          offlineEnvironment.CONDUCTOR_FIXTURE_COMPANION_CODEX = codex;
          if (route === "paired")
            offlineEnvironment.SUITE_CONDUCTOR_PAIRED_CODEX_MAX_BACKGROUND_AGENTS =
              "0";
          const paired = pairedChatFixture(
            root,
            paths,
            {
              sentinel,
              actor: "fixture-actor",
              peerClient: sentinel.client,
            },
            offlineEnvironment,
          );
          cleanup.unshift(async () => {
            await paired("paired-cleanup");
          });
          if (route === "project") {
            const operationId = "native-paired-project";
            const start = {
              command: {
                name: "start",
                provider: "codex",
                environmentId,
                operationId,
              },
            };
            const inspect = { command: { name: "operation", operationId } };
            const denied = await paired("project-relay", start);
            expect(denied, JSON.stringify(denied)).toMatchObject({
              error: { code: "policy_denied" },
            });
            offlineEnvironment.SUITE_CONDUCTOR_PROJECT_CODEX_MAX_BACKGROUND_AGENTS =
              capOnly ? "0" : "1";
            if (capOnly) offlineEnvironment.CONDUCTOR_FIXTURE_STRIP_LIMIT = "1";
            const launched = await paired(
              "project-relay",
              start,
              "strip-create",
              !capOnly,
            );
            expect(launched, JSON.stringify(launched)).toMatchObject({
              response: { status: "uncertain" },
            });
            delete offlineEnvironment.SUITE_CONDUCTOR_PROJECT_CODEX_MAX_BACKGROUND_AGENTS;
            const missing = await paired(
              "project-relay",
              inspect,
              "strip-state",
            );
            expect(missing, JSON.stringify(missing)).toMatchObject({
              error: { code: "receipt_mismatch" },
            });
            const recovered = await paired("project-relay", inspect);
            expect(recovered, JSON.stringify(recovered)).toMatchObject({
              response: {
                status: "completed",
                conversationId: expect.any(String),
              },
            });
            offlineEnvironment.SUITE_CONDUCTOR_PROJECT_CODEX_MAX_BACKGROUND_AGENTS =
              capOnly ? "0" : "1";
            expect(
              (await paired("project-relay", start, undefined, !capOnly))
                .response,
            ).toEqual(recovered.response);
            if (!recovered.response?.conversationId)
              throw new Error("Missing recovered project conversation.");
            const sent = await paired("project-relay", {
              command: {
                name: "send",
                operationId: "project-capacity-probe",
                conversationId: recovered.response.conversationId,
                text: "capacity-parent",
              },
            });
            expect(sent, JSON.stringify(sent)).toMatchObject({
              response: { status: "accepted" },
            });
            await vi.waitFor(
              async () => {
                const results = JSON.parse(
                  await readFile(join(root, "capacity-parent.json"), "utf8"),
                );
                expect(results).toHaveLength(2);
                if (capOnly) {
                  for (const outcome of results)
                    expect(outcome).toContain("unsupported call");
                } else {
                  expect(JSON.parse(results[0])).toMatchObject({
                    agent_id: expect.any(String),
                  });
                  expect(results[1]).toContain("agent thread limit reached");
                }
              },
              { timeout: 15000 },
            );
            return;
          }
          const args = {
            key: randomUUID(),
            provider: "codex",
            mode: "chat",
            cwd: workspace,
            remoteProfile: "work",
            model: "gpt-5.4",
            permissionMode: "read-only",
          };
          const launched = await paired(
            "paired-create",
            args,
            "lost-reply",
            !capOnly,
          );
          expect(launched, JSON.stringify(launched)).toMatchObject({
            status: "uncertain",
            ownerStatus: "ready",
            ...(!capOnly && { ownerPin: "read-only" }),
            ownerLimit: 0,
            nativeSessionId: expect.any(String),
          });
          delete offlineEnvironment.SUITE_CONDUCTOR_PAIRED_CODEX_MAX_BACKGROUND_AGENTS;
          const recovered = await paired("paired-status", { key: args.key });
          expect(recovered, JSON.stringify(recovered)).toMatchObject({
            status: "completed",
            nativeSessionId: launched.nativeSessionId,
            remoteSessionId: expect.any(String),
          });
          expect(await paired("paired-create", args)).toMatchObject({
            status: "completed",
            nativeSessionId: launched.nativeSessionId,
            remoteSessionId: recovered.remoteSessionId,
          });
          const send = (text = "Review the report.") =>
            paired("chat-send", {
              chatId: args.key,
              key: randomUUID(),
              text,
              fixtureNativeThread: true,
            });
          const before = await send();
          expect(before, JSON.stringify(before)).toMatchObject({
            status: "completed",
            native: launched.nativeSessionId,
            session: recovered.remoteSessionId,
          });
          await paired("paired-cleanup");
          const resume = { chatId: args.key, key: randomUUID() };
          const restored = await paired("chat-backend-resume", resume);
          expect(restored, JSON.stringify(restored)).toMatchObject({
            nativeSessionId: launched.nativeSessionId,
            remoteSessionId: expect.any(String),
          });
          expect(restored.remoteSessionId).not.toBe(recovered.remoteSessionId);
          expect(await paired("chat-backend-resume", resume)).toEqual(restored);
          const after = await send("capacity-parent");
          expect(after, JSON.stringify(after)).toMatchObject({
            status: "completed",
            native: launched.nativeSessionId,
            session: restored.remoteSessionId,
          });
          expect(
            (await readFile(join(root, "model-requests.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(4);
          const denied = JSON.parse(
            await readFile(join(root, "capacity-parent.json"), "utf8"),
          );
          expect(denied).toEqual([
            expect.stringContaining("unsupported call"),
            expect.stringContaining("unsupported call"),
          ]);
          return;
        }
        const suite = pinChatFixture(
          paths,
          root,
          sentinel.url,
          workspace,
          carrier,
          "fixture-actor",
          sentinel.client,
          offlineEnvironment,
          false,
        );
        cleanup.unshift(async () => {
          await suite("cleanup");
        });
        if (route === "supervisor") {
          if (!capOnly)
            offlineEnvironment.SUITE_CONDUCTOR_PIN_SUPERVISOR_CODEX_ACCESS =
              "1";
          offlineEnvironment.SUITE_CONDUCTOR_SUPERVISOR_CODEX_MAX_BACKGROUND_AGENTS =
            "0";
          const { monitor } = await suite("command-create", {
            key: "native-read-panel",
            title: "Review workspace",
            instruction: "capacity-parent",
            profile: "work",
            model: "gpt-5.4",
            permissionMode: "read-only",
            watches: [],
          });
          const target = { monitorId: monitor.id };
          delete offlineEnvironment.SUITE_CONDUCTOR_PIN_SUPERVISOR_CODEX_ACCESS;
          delete offlineEnvironment.SUITE_CONDUCTOR_SUPERVISOR_CODEX_MAX_BACKGROUND_AGENTS;
          offlineEnvironment.CONDUCTOR_FIXTURE_DROP_SUPERVISOR_START_REPLY =
            "1";
          const lost = await suite("command-tick", target);
          expect(lost, JSON.stringify(lost)).toMatchObject({
            monitor: { supervisorChatId: null },
            launches: [
              {
                chatExecutionId: null,
                receipt: {
                  status: "completed",
                  child_operation_id: expect.any(String),
                },
              },
            ],
          });
          expect(await readdir(root)).not.toContain("model-requests.jsonl");
          delete offlineEnvironment.CONDUCTOR_FIXTURE_DROP_SUPERVISOR_START_REPLY;
          const restored = await suite("command-tick", target);
          expect(restored, JSON.stringify(restored)).toMatchObject({
            monitor: { supervisorChatId: expect.any(String) },
            supervisorPin: capOnly ? null : "read-only",
            supervisorLimit: 0,
            launches: [
              {
                chatExecutionId: lost.launches[0].receipt.child_operation_id,
                receipt: lost.launches[0].receipt,
              },
            ],
          });
          await expect
            .poll(
              async () => {
                const log = await readFile(
                  join(root, "model-requests.jsonl"),
                  "utf8",
                ).catch(() => "");
                return log.trim().split("\n").filter(Boolean).length;
              },
              { timeout: 15000 },
            )
            .toBe(3);
          const denied = JSON.parse(
            await readFile(join(root, "capacity-parent.json"), "utf8"),
          );
          expect(denied).toEqual([
            expect.stringContaining("unsupported call"),
            expect.stringContaining("unsupported call"),
          ]);
          return;
        }
        offlineEnvironment.SUITE_CONDUCTOR_CODEX_MAX_BACKGROUND_AGENTS = "1";
        const chatId = "native-review";
        const input = {
          key: chatId,
          profile: "work",
          provider: "codex",
          cwd: workspace,
          model: "gpt-5.4",
          permissionMode: "workspace-write",
        };
        let launchReview: string | undefined;
        if (!capOnly) {
          const waiting = await suite("chat-create", input);
          launchReview = waiting.startup?.policy?.approval?.id;
          delete offlineEnvironment.SUITE_CONDUCTOR_CODEX_MAX_BACKGROUND_AGENTS;
          expect(waiting, JSON.stringify(waiting)).toMatchObject({
            error: { code: "policy_approval_required" },
            owner: null,
            startup: { policy: { approval: { id: expect.any(String) } } },
          });
          const reviewed = await fetch(
            `${sentinel.url}/v1/approvals/${waiting.startup.policy.approval.id}/review`,
            {
              method: "POST",
              headers: {
                authorization: `Bearer ${sentinel.operator}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({ resolution: "approved" }),
            },
          );
          expect(reviewed.status).toBe(200);
        }
        const opened = await suite("chat-create", input, "retry");
        delete offlineEnvironment.SUITE_CONDUCTOR_CODEX_MAX_BACKGROUND_AGENTS;
        expect(opened, JSON.stringify(opened)).toMatchObject({
          response: { sessionConfirmed: true },
        });
        const command = {
          name: "assign",
          operationId: "suite-review",
          objective: "capacity-worker",
        };
        const assigned = await suite(
          "chat-delegation",
          { chatId, command },
          "retry",
        );
        expect(assigned, JSON.stringify(assigned)).toMatchObject({
          response: { status: "completed" },
        });
        const inspect = async () =>
          suite(
            "chat-delegation",
            {
              chatId,
              command: {
                name: "inspect",
                assignmentId: assigned.response.assignmentId,
              },
            },
            "retry",
          );
        await expect
          .poll(async () => (await inspect()).response?.status, {
            timeout: 30000,
            interval: 500,
          })
          .toBe("awaiting_report");
        expect(
          await suite("chat-delegation", { chatId, command }, "retry"),
        ).toEqual(assigned);
        const checkLimit = async (marker: string) => {
          const results = JSON.parse(
            await readFile(join(root, `${marker}.json`), "utf8"),
          );
          expect(results).toHaveLength(2);
          expect(JSON.parse(results[0])).toMatchObject({
            agent_id: expect.any(String),
          });
          expect(results[1]).toContain("agent thread limit reached");
        };
        await checkLimit("capacity-worker");
        const send = (key: string) =>
          suite(
            "chat-send",
            {
              chatId,
              key,
              text:
                key === "restored-turn"
                  ? "capacity-parent"
                  : "Read the report.",
              fixtureNativeThread: true,
            },
            "retry",
          );
        const before = await send("original-turn");
        expect(before, JSON.stringify(before)).toMatchObject({
          status: "completed",
          native: expect.any(String),
          session: expect.any(String),
        });
        await suite("cleanup");
        const restore = () =>
          suite(
            "chat-backend-resume",
            {
              chatId,
              key: "reviewed-restore",
              fixtureNativeThread: true,
            },
            "retry",
          );
        if (!capOnly) {
          const pending = await restore();
          expect(pending, JSON.stringify(pending)).toMatchObject({
            error: { code: "policy_approval_required" },
            recovery: { sentinel: { approval: { id: expect.any(String) } } },
          });
          const review = pending.recovery.sentinel.approval.id;
          expect(review).not.toBe(launchReview);
          const approved = await fetch(
            `${sentinel.url}/v1/approvals/${review}/review`,
            {
              method: "POST",
              headers: {
                authorization: `Bearer ${sentinel.operator}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({ resolution: "approved" }),
            },
          );
          expect(approved.status).toBe(200);
        }
        const restored = await restore();
        expect(restored, JSON.stringify(restored)).toMatchObject({
          native: before.native,
          session: expect.any(String),
          conversationId: opened.startup.executionId,
        });
        expect(restored.session).not.toBe(before.session);
        expect(await restore()).toEqual(restored);
        const after = await send("restored-turn");
        expect(after, JSON.stringify(after)).toMatchObject({
          native: before.native,
          session: restored.session,
          status: "completed",
        });
        await checkLimit("capacity-parent");
        return;
      }
      const owner = await ManagerHost.connect(descriptor, 15000);
      const options = {
        owner,
        workspace,
        stateDirectory: join(root, "state"),
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: "fixture-actor",
          token: sentinel.client,
        }),
      };
      const chats = await ConversationService.open(options);
      cleanup.unshift(() => chats.close());
      const target = {
        provider: "codex" as const,
        environmentId,
        cwd: ".",
        model: "gpt-5.4",
      };
      const request = {
        ...target,
        permissionMode: "workspace-write" as const,
        operationId: "parent",
      };
      const needed = await chats.start(request).catch((error) => error);
      expect(needed).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      const approvalId = needed.decision.approval_id as string;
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
      const approved = await ConversationService.open({
        ...options,
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: "fixture-actor",
          token: sentinel.client,
          approval: { operationKey: request.operationId, approvalId },
        }),
      });
      cleanup.unshift(() => approved.close());
      const parent = await approved.start(request);
      expect(parent, JSON.stringify(parent)).toMatchObject({
        status: "completed",
      });
      if (!parent.conversationId)
        throw new Error("Missing verified native start");
      const service = await DelegationService.open(options);
      cleanup.unshift(() => service.close());
      const child = {
        ...target,
        operationId: "worker",
        parentConversationId: parent.conversationId,
        permissionMode: "read-only" as const,
        objective: "Review the private test workspace.",
      };
      const result = await service.assign(child);
      expect(result, JSON.stringify(result)).toMatchObject({
        status: "completed",
      });
      if (!result.assignmentId) throw new Error("Missing native assignment");
      const id = result.assignmentId;
      await expect
        .poll(async () => (await service.inspect(id)).status, {
          timeout: 30000,
        })
        .toBe("awaiting_report");
      expect(await service.assign(child)).toEqual(result);
      await expect(
        service.assign({
          ...child,
          operationId: "elevated",
          permissionMode: "full-access",
        }),
      ).rejects.toMatchObject({
        code: "policy_denied",
        decision: { reason: "codex_access_escalation" },
      });
      const sent = (await readFile(join(root, "model-requests.jsonl"), "utf8"))
        .trim()
        .split("\n");
      expect(sent).toHaveLength(1);
      const conversationId = parent.conversationId;
      const turn = await chats.send({
        conversationId,
        operationId: "fork-source",
        text: "Review the workspace without editing files.",
      });
      if (!turn.turnId) throw new Error(JSON.stringify(turn));
      const turnId = turn.turnId;
      await expect
        .poll(
          async () =>
            (
              (await chats.result(conversationId, turnId)) as {
                status?: string;
              }
            ).status,
          { timeout: 20000 },
        )
        .toBe("completed");
      const fork = {
        action: "fork" as const,
        operationId: "native-access-fork",
        conversationId,
      };
      const forkReview = await chats.control(fork).catch((error) => error);
      expect(forkReview).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      const forkApproval = forkReview.decision.approval_id;
      expect(forkApproval).not.toBe(approvalId);
      const reviewed = await fetch(
        `${sentinel.url}/v1/approvals/${forkApproval}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reviewed.status).toBe(200);
      const continued = await ConversationService.open({
        ...options,
        policy: new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: "fixture-actor",
          token: sentinel.client,
          approval: {
            operationKey: fork.operationId,
            approvalId: forkApproval,
          },
        }),
      });
      cleanup.unshift(() => continued.close());
      const forked = await continued.control(fork);
      expect(forked, JSON.stringify(forked)).toMatchObject({
        status: "completed",
        conversationId: expect.any(String),
      });
      if (!forked.conversationId)
        throw new Error("Missing forked conversation");
      expect(await chats.control(fork)).toEqual(forked);
      const attach = {
        action: "resume" as const,
        resumeMode: "attach" as const,
        operationId: "native-child-attach",
        conversationId: forked.conversationId,
      };
      expect(await chats.control(attach)).toMatchObject({
        status: "completed",
        conversationId: forked.conversationId,
      });
      expect(
        (await readFile(join(root, "model-requests.jsonl"), "utf8"))
          .trim()
          .split("\n"),
      ).toHaveLength(2);
    } finally {
      await cleanIntegrationFixture(root, cleanup);
    }
  },
);

function pinChatFixture(
  paths: NonNullable<ReturnType<typeof fixturePaths>>,
  root: string,
  url: string,
  workspace: string,
  carrier: string,
  actor: string,
  peerClient: string,
  environment: NodeJS.ProcessEnv = process.env,
  quota = true,
) {
  return async (
    operation: string,
    args: Record<string, unknown> = {},
    mode: "pin" | "observe" | "retry" = "pin",
  ) => {
    const { stdout } = await execute(
      paths.python,
      [
        fileURLToPath(
          new URL("./fixtures/suite-embedded-chat-owner.py", import.meta.url),
        ),
        root,
        paths.suite,
        operation,
        JSON.stringify(args),
      ],
      {
        env: {
          ...environment,
          CARRIER_URL: carrier,
          CARRIER_DATABASE: join(root, "carrier.sqlite3"),
          SUITE_CONDUCTOR_CAPTURED_TOOLS: "1",
          SUITE_CONDUCTOR_CHAT_ROUTE: "1",
          SUITE_CONDUCTOR_PIN_CODEX_ACCESS: mode === "retry" ? "0" : "1",
          SUITE_CONDUCTOR_CLI: fileURLToPath(
            new URL(
              "../packages/orchestration/conversation/dist/cli.js",
              import.meta.url,
            ),
          ),
          CONDUCTOR_WORKSPACE: workspace,
          CONDUCTOR_STATE_DIR: join(root, "suite-conductor"),
          CONDUCTOR_SENTINEL_URL: url,
          CONDUCTOR_SENTINEL_PROJECT: project,
          CONDUCTOR_SENTINEL_MODE: mode === "observe" ? "observe" : "enforce",
          CONDUCTOR_SENTINEL_ACTOR: actor,
          CONDUCTOR_SENTINEL_TOKEN: peerClient,
          ...(quota && { CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180" }),
        },
      },
    );
    return JSON.parse(stdout);
  };
}
async function adoptAndReplaceFailedReview(
  suite: ReturnType<typeof pinChatFixture>,
  parent: string,
  failed: { response?: { child_operation_id?: string } },
) {
  const taskId = failed.response?.child_operation_id;
  expect(taskId, JSON.stringify(failed)).toEqual(expect.any(String));
  const task = await suite(
    "captured-tool",
    { parent, name: "get_delegated_task", arguments: { task_id: taskId } },
    "retry",
  );
  expect(task, JSON.stringify(task)).toMatchObject({
    response: { status: "failed", attempt_id: expect.any(String) },
  });
  const prior = { assignmentId: taskId, attemptId: task.response.attempt_id };
  const adopt = await suite(
    "chat-delegation",
    {
      chatId: parent,
      command: {
        ...prior,
        name: "adopt",
        sourceOperationId: "failed-review",
        operationId: "import-review",
      },
    },
    "retry",
  );
  expect(adopt, JSON.stringify(adopt)).toMatchObject({
    response: { status: "completed" },
  });
  const replace = () =>
    suite(
      "chat-delegation",
      {
        chatId: parent,
        command: {
          ...prior,
          name: "reassign",
          operationId: "replace-review",
          model: "fixture-model",
          objective: "Retry the private review.",
        },
      },
      "retry",
    );
  const replacement = await replace();
  expect(replacement, JSON.stringify(replacement)).toMatchObject({
    response: { status: "completed" },
  });
  expect(await replace()).toEqual(replacement);
}

test("pinned terminal grants require the original Chat after approval and restart", {
  timeout: windows ? 300_000 : 150_000,
}, async (context) => {
  const paths = fixturePaths();
  const uc = process.env.CONDUCTOR_NATIVE_TASK_TEST_UC;
  if (!paths || !uc) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "ptg-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, carrier, actor, peerClient, admin } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        [
          "conversation.native_input",
          "conversation.native_stop",
          "conversation.inspect_native",
          "conversation.read_native_output",
        ],
        [],
        12,
      );
    const runtime = {
      ...process.env,
      UNDERCURRENT_HOME: join(root, "embedded-runtime"),
    };
    await execute(uc, ["daemon", "start"], { env: runtime });
    cleanup.unshift(async () => {
      await execute(uc, ["daemon", "stop"], { env: runtime });
    });
    const database = join(root, "sentinel.sqlite3");
    await execute(paths.policyPython, [
      "-c",
      `
import json,sys
from importlib.resources import files
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
for operation in ("delegation.assign", "conversation.native_start"):
    doc=json.loads(files("sentinel").joinpath("examples","codex-terminal-parent.json").read_text())
    doc["scope"]["id"]=sys.argv[2]
    doc["operation"]=operation
    if operation == "conversation.native_start":
        doc.update(id="native-launch-headroom",scope={"type":"instance"})
        doc["rules"].append(dict(id="fixture",effect="ALLOW",reason="Permit the fixture after review.",
                                 when=dict(field="resource_id",op="exists")))
        draft=s.save_draft(doc,expected_generation=1)
    else:
        draft=s.save_draft(doc)
    s.publish(doc["id"],expected_generation=draft["draft_generation"])
`,
      database,
      project,
    ]);
    const suite = pinChatFixture(
      paths,
      root,
      sentinel.url,
      workspace,
      carrier,
      actor,
      peerClient,
    );
    const captured = pinChatFixture(
      paths,
      root,
      sentinel.url,
      workspace,
      carrier,
      actor,
      peerClient,
      {
        ...process.env,
        CONDUCTOR_SENTINEL_NATIVE_TOOL_INVENTORY: "1",
        CONDUCTOR_SENTINEL_NATIVE_LAUNCH_SETTINGS: "1",
        CONDUCTOR_SENTINEL_NATIVE_CONTROLS: "0",
        CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: "0",
      },
      false,
    );
    cleanup.unshift(async () => {
      await suite("cleanup");
    });
    const parent = "pinned-terminal";
    const opened = await suite("chat-create", {
      key: parent,
      profile: "work",
      provider: "codex",
      cwd: workspace,
      permissionMode: "full-access",
      model: "fixture-model",
      suiteTools: true,
    });
    expect(opened, JSON.stringify(opened)).toMatchObject({
      startup: {
        status: "completed",
        policy: { decisionId: expect.any(String) },
      },
    });
    const launch = (
      operation_id: string,
      direct: boolean,
      mode: "observe" | "retry" = "retry",
    ) =>
      captured(
        "captured-tool",
        {
          parent,
          name: direct ? "start_terminal_execution" : "delegate_terminal_task",
          arguments: {
            operation_id,
            provider: "codex",
            profile: "work",
            environment_id: profiles.work.environmentId,
            cwd: workspace,
            ...(direct
              ? { args: ["--fixture-terminal"] }
              : {
                  args: ["--fixture-terminal", "{task_prompt}"],
                  instruction: "Wait for input in the offline terminal.",
                }),
          },
        },
        mode,
      );
    const withoutEnforcement = await launch("observe", true, "observe");
    expect(
      withoutEnforcement,
      JSON.stringify(withoutEnforcement),
    ).toMatchObject({
      error: { code: "policy_unavailable" },
    });
    const approve = async (
      review: Awaited<ReturnType<typeof launch>>,
      privateInput?: string,
    ) => {
      expect(review, JSON.stringify(review)).toMatchObject({
        error: { code: "policy_approval_required" },
      });
      const id = /Approval ID ([\w:-]+)\./.exec(review.error.message)?.[1];
      expect(id).toBeTruthy();
      if (privateInput) {
        const detail = await fetch(`${sentinel.url}/v1/approvals/${id}`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(detail.status).toBe(200);
        const body = await detail.json();
        expect(body).toMatchObject({
          request: {
            context: {
              input_bytes: Buffer.byteLength(privateInput),
              parent_target: {
                verified: true,
                same_provider: true,
                same_environment: true,
                within_directory: true,
              },
            },
          },
        });
        expect(JSON.stringify(body)).not.toContain(privateInput);
      }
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
    };
    // This fixture is an interactive terminal and cannot establish a finite exec payer.
    expect(await launch("guarded-interactive-task", false)).toMatchObject({
      error: { code: "provider_start_unavailable" },
    });
    expect(await launch("guarded-interactive", true)).toMatchObject({
      error: { code: "provider_start_unavailable" },
    });
    await admin(
      "budget",
      "delegation-provider-starts",
      "remove",
      project,
      "--window-seconds",
      "60",
      "--reason",
      "Exercise independent interactive terminal review.",
    );
    await approve(await launch("direct", true));
    const accepted = await launch("direct", true);
    expect(accepted, JSON.stringify(accepted)).toMatchObject({
      response: { status: "completed" },
    });
    const directId = accepted.response.result.execution_id;
    const received = () =>
      readFile(join(workspace, "terminal-lines"), "utf8").catch(() => null);
    await expect.poll(received, { timeout: 15000 }).toBe("");
    const input = (key: string, execution_id = directId) =>
      captured(
        "captured-tool",
        {
          parent,
          name: "write_terminal_input",
          arguments: { execution_id, operation_id: key, text: key },
        },
        "retry",
      );
    await approve(await launch("assignment", false));
    const task = await launch("assignment", false);
    expect(task, JSON.stringify(task)).toMatchObject({
      response: { status: "completed" },
    });
    const assignedId = task.response.result.execution_id;
    expect(assignedId).toEqual(expect.any(String));
    expect(assignedId).not.toEqual(directId);
    await approve(await launch("revoked", false));
    const delivered = await input("accepted");
    expect(delivered, JSON.stringify(delivered)).toMatchObject({
      response: { status: "completed", policy_decision_id: expect.any(String) },
    });
    await expect.poll(received, { timeout: 15000 }).toContain("accepted");
    const delegated = await input("assigned", assignedId);
    expect(delegated, JSON.stringify(delegated)).toMatchObject({
      response: { status: "completed", policy_decision_id: expect.any(String) },
    });
    await expect.poll(received, { timeout: 15000 }).toContain("assigned");
    const inspect = () =>
      captured(
        "captured-tool",
        {
          parent,
          name: "inspect_terminal_execution",
          arguments: { execution_id: directId },
        },
        "retry",
      );
    const output = () =>
      captured(
        "captured-tool",
        {
          parent,
          name: "read_terminal_output",
          arguments: { execution_id: assignedId, max_bytes: 4096 },
        },
        "retry",
      );
    const state = await inspect();
    expect(state, JSON.stringify(state)).toMatchObject({
      response: { lifecycle: "running" },
    });
    const page = await output();
    expect(page, JSON.stringify(page)).toMatchObject({
      response: { gap: false },
    });
    expect(Buffer.from(page.response.data.data, "base64").toString()).toContain(
      "PRIVATE_OUTPUT",
    );
    await execute(paths.policyPython, [
      "-c",
      `
import json,sys
from importlib.resources import files
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
for action in ("input","output"):
    doc=json.loads(files("sentinel").joinpath("examples",f"captured-terminal-{action}.json").read_text())
    doc["scope"]["id"]=sys.argv[2]
    draft=s.save_draft(doc)
    s.publish(doc["id"], expected_generation=draft["draft_generation"])
`,
      database,
      project,
    ]);
    const pending = "reviewed-private-input";
    await approve(await input(pending), pending);
    await approve(await output());
    expect(await output()).toEqual(page);
    await approve(await output());
    await execute(paths.policyPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
Sentinel(sys.argv[1]).restrict_decision_grant(sys.argv[2],sys.argv[3],operator="fixture-operator",
    reason="Revoke after approval",revoke=True)
`,
      database,
      project,
      opened.startup.policy.decisionId,
    ]);
    for (const direct of [false, true]) {
      const rejected = await launch(direct ? "retired" : "revoked", direct);
      expect(rejected, JSON.stringify(rejected)).toMatchObject({
        error: {
          code: "policy_denied",
          message: expect.stringContaining("codex_access_grant_inactive"),
        },
      });
    }
    for (const blocked of [
      await input(pending),
      await input("revoked-direct"),
      await input("revoked-assignment", assignedId),
      await inspect(),
      await output(),
    ]) {
      expect(blocked).not.toHaveProperty("response");
      expect(JSON.stringify(blocked)).not.toContain("PRIVATE_OUTPUT");
      expect(blocked, JSON.stringify(blocked)).toMatchObject({
        error: {
          code: "policy_denied",
          message: expect.stringContaining("codex_access_grant_inactive"),
        },
      });
    }
    expect(await input("accepted")).toEqual(delivered);
    expect(await input("assigned", assignedId)).toEqual(delegated);
    const controls = pinChatFixture(
      paths,
      root,
      sentinel.url,
      workspace,
      carrier,
      actor,
      peerClient,
      { ...process.env, CONDUCTOR_SENTINEL_NATIVE_CONTROLS: "1" },
      false,
    );
    for (const execution_id of [directId, assignedId]) {
      const stopped = await controls(
        "captured-tool",
        {
          parent,
          name: "stop_terminal_execution",
          arguments: {
            execution_id,
            operation_id: `stop-${execution_id}`,
            force: false,
          },
        },
        "retry",
      );
      expect(stopped, JSON.stringify(stopped)).toMatchObject({
        response: {
          status: "completed",
          policy_decision_id: expect.any(String),
        },
      });
    }
    // The PTY can frame each submitted line as a bracketed paste.
    expect(
      (await received())
        ?.replaceAll("\u001b[200~", "")
        .replaceAll("\u001b[201~", "")
        .trim()
        .split(/\r?\n/),
    ).toEqual(["accepted", "assigned"]);
    expect(await launch("direct", true)).toEqual(accepted);
    expect(await launch("assignment", false)).toEqual(task);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("unpinned Suite adoption preserves the worker access ceiling on replacement", {
  timeout: windows ? 300_000 : 150_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "uca-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, carrier, actor, peerClient } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        ["delegation.adopt", "delegation.reassign"],
        [],
        18,
      );
    await requireReplacementTarget(paths.policyPython, root, "runtime");
    await execute(paths.policyPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
for verb in ("adopt", "reassign"):
    policy_id = "worker-access-" + verb
    facts = {"permission_mode":"read-only", "suite_delegation_access.parent_mode":"workspace-write",
             "suite_delegation_access.predecessor_mode":"read-only", "parent_target.verified":True}
    rule = {"id":"retain-access","effect":"DENY","reason":"Require the reviewed worker access.",
            "when":{"not":{"all":[{"field":"context."+key,"op":"eq","value":value} for key,value in facts.items()]}}}
    draft = s.save_draft(dict(schema_version=1,id=policy_id,operation="delegation."+verb,
                              scope=dict(type="project", id=sys.argv[2]),rules=[rule]))
    s.publish(policy_id,expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      project,
    ]);
    const suite = pinChatFixture(
      paths,
      root,
      sentinel.url,
      workspace,
      carrier,
      actor,
      peerClient,
    );
    cleanup.unshift(async () => {
      await suite("cleanup");
    });
    const target = profiles.work;
    const create = (
      key: string,
      permissionMode: string,
      toolWorkerPermissionMode: string,
    ) =>
      suite(
        "chat-create",
        {
          key,
          profile: "work",
          provider: "codex",
          model: "fixture-model",
          cwd: workspace,
          permissionMode,
          suiteTools: true,
          toolWorkerEnvironmentId: target.environmentId,
          toolWorkerPermissionMode,
        },
        "retry",
      );
    const launch = (parent: string, id: string) =>
      suite(
        "captured-tool",
        {
          parent,
          name: "delegate_conversation_task",
          arguments: {
            operation_id: id,
            provider: "codex",
            environment_id: target.environmentId,
            cwd: workspace,
            settings: { model: "fixture-model" },
            instruction: "Inspect the private worker workspace.",
          },
        },
        "retry",
      );
    const access = async () =>
      (await readFile(join(target.native, "access.jsonl"), "utf8"))
        .trim()
        .split("\n")
        .map((row) => JSON.parse(row));
    const write = { sandbox: "workspace-write", approvalPolicy: "on-request" };
    const read = { sandbox: "read-only", approvalPolicy: "on-request" };
    const parent = "adoption-chat";
    const opened = await create(parent, "workspace-write", "read-only");
    expect(opened, JSON.stringify(opened)).toMatchObject({
      response: { sessionConfirmed: true },
      startup: { status: "completed" },
    });
    await writeFile(join(target.native, "reject-first-turn"), "");
    const failed = await launch(parent, "failed-review");
    await adoptAndReplaceFailedReview(suite, parent, failed);
    expect(await access()).toEqual([write, read, read]);
    const limited = await create("read-parent", "read-only", "workspace-write");
    expect(limited, JSON.stringify(limited)).toMatchObject({
      response: { sessionConfirmed: true },
    });
    const blocked = await launch("read-parent", "writable");
    expect(blocked, JSON.stringify(blocked)).toMatchObject({
      error: {
        code: "policy_denied",
        message: expect.stringContaining("codex_access_escalation"),
      },
    });
    expect(await access()).toEqual([write, read, read, read]);
    const before = await effects(target);
    await writeFile(join(target.native, "unexpected-access"), "");
    // A native thread may exist. Retain its payer slot and never send the task.
    const changed = await launch(parent, "changed-worker-access");
    expect(changed, JSON.stringify(changed)).toMatchObject({
      response: {
        status: "uncertain",
        result: null,
        error: { message: expect.stringContaining("access_changed") },
      },
    });
    const replay = await launch(parent, "changed-worker-access");
    expect(replay, JSON.stringify(replay)).toMatchObject({
      response: {
        status: "uncertain",
        child_operation_id: changed.response.child_operation_id,
      },
    });
    expect(await effects(target)).toEqual({
      ...before,
      threads: before.threads + 1,
    });
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test.for([false, true] as const)(
  "pinned Suite Chat binds native access to selected workers and direct delegation (limit=%s)",
  { timeout: windows ? 300_000 : 150_000 },
  exercisePinnedWorkerTarget,
);
async function exercisePinnedWorkerTarget(
  limited: boolean,
  context: TestContext,
) {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "psc-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, carrier, actor, peerClient } =
      await startProviderFixture(
        root,
        paths,
        cleanup,
        ["delegation.adopt", "delegation.reassign"],
        [],
        18,
      );
    await requireReplacementTarget(paths.policyPython, root, "runtime");
    const suite = pinChatFixture(
      paths,
      root,
      sentinel.url,
      workspace,
      carrier,
      actor,
      peerClient,
      {
        ...process.env,
        SUITE_CONDUCTOR_CODEX_MAX_BACKGROUND_AGENTS: limited ? "1" : undefined,
      },
    );
    cleanup.unshift(async () => {
      await suite("cleanup");
    });
    const target = profiles.work;
    const create = (
      key: string,
      permissionMode: string,
      toolWorkerPermissionMode: string,
      mode: "pin" | "observe" | "retry" = "pin",
    ) =>
      suite(
        "chat-create",
        {
          key,
          profile: "work",
          provider: "codex",
          model: "fixture-model",
          cwd: workspace,
          permissionMode,
          suiteTools: true,
          toolWorkerEnvironmentId: target.environmentId,
          toolWorkerPermissionMode,
        },
        mode,
      );
    const launch = (parent: string, name: string, id: string) =>
      suite(
        "captured-tool",
        {
          parent,
          name,
          arguments: {
            operation_id: id,
            provider: "codex",
            environment_id: target.environmentId,
            cwd: workspace,
            settings: { model: "fixture-model" },
            ...(name === "delegate_conversation_task" && {
              instruction: "Inspect the private worker workspace.",
            }),
          },
        },
        "retry",
      );
    const access = async () =>
      (await readFile(join(target.native, "access.jsonl"), "utf8"))
        .trim()
        .split("\n")
        .map((row) => JSON.parse(row));
    const write = { sandbox: "workspace-write", approvalPolicy: "on-request" };
    const read = { sandbox: "read-only", approvalPolicy: "on-request" };
    const parent = "pinned-chat";
    const opened = await create(parent, "workspace-write", "read-only");
    expect(opened, JSON.stringify(opened)).toMatchObject({
      response: { sessionConfirmed: true },
      startup: { policy: { decisionId: expect.any(String) } },
    });
    const direct = () =>
      suite(
        "chat-delegation",
        {
          chatId: parent,
          command: {
            name: "assign",
            operationId: "from-chat",
            objective: "Read the parent workspace.",
          },
        },
        "retry",
      );
    const assigned = await direct();
    expect(assigned, JSON.stringify(assigned)).toMatchObject({
      response: { status: "completed" },
    });
    expect(await direct()).toEqual(assigned);
    const worker = await launch(parent, "start_conversation", "reader");
    expect(worker, JSON.stringify(worker)).toMatchObject({
      response: { status: "completed" },
    });
    const review = await launch(parent, "delegate_conversation_task", "review");
    expect(review, JSON.stringify(review)).toMatchObject({
      response: { status: "completed" },
    });
    expect(await access()).toEqual([write, write, read, read]);
    await writeFile(join(target.native, "reject-first-turn"), "");
    const failed = await launch(
      parent,
      "delegate_conversation_task",
      "failed-review",
    );
    await adoptAndReplaceFailedReview(suite, parent, failed);
    expect(await access()).toEqual([write, write, read, read, read, read]);
    const restricted = await create(
      "restricted-chat",
      "read-only",
      "workspace-write",
    );
    expect(restricted, JSON.stringify(restricted)).toMatchObject({
      response: { sessionConfirmed: true },
    });
    const different = await suite("chat-create", {
      key: "foreign-worker",
      provider: "codex",
      profile: "work",
      cwd: workspace,
      model: "fixture-model",
      permissionMode: "read-only",
      suiteTools: true,
      toolWorkerEnvironmentId: profiles.peer.environmentId,
      toolWorkerPermissionMode: "read-only",
    });
    expect(different, JSON.stringify(different)).toMatchObject({
      response: { sessionConfirmed: true },
    });
    const foreign = await suite("captured-tool", {
      parent: "foreign-worker",
      name: "start_conversation",
      arguments: {
        operation_id: "changed-environment",
        provider: "codex",
        cwd: workspace,
        environment_id: profiles.peer.environmentId,
        settings: { model: "fixture-model" },
      },
    });
    expect(foreign, JSON.stringify(foreign)).toMatchObject({
      error: { code: "policy_denied" },
    });
    expect(await effects(profiles.peer)).toMatchObject({ threads: 0 });
    const before = await effects(target);
    for (const tool of ["start_conversation", "delegate_conversation_task"]) {
      const denied = await launch("restricted-chat", tool, `wider-${tool}`);
      expect(denied, JSON.stringify(denied)).toMatchObject({
        error: { code: "policy_denied" },
      });
    }
    const ungoverned = await create(
      "observe-chat",
      "read-only",
      "read-only",
      "observe",
    );
    expect(ungoverned, JSON.stringify(ungoverned)).toMatchObject({
      error: { code: "policy_unavailable" },
      owner: null,
    });
    expect(await effects(target)).toEqual(before);
    expect(await access()).toEqual([
      write,
      write,
      read,
      read,
      read,
      read,
      read,
      read,
    ]);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
}

test("native Codex enforces reviewed background agent capacity on parent and delegated turns", {
  timeout: windows ? 180_000 : 90_000,
}, async (context) => {
  const paths = fixturePaths();
  const codex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
  if (!paths || !codex) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "cap-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const sentinel = await startSentinel(root);
    cleanup.unshift(sentinel.close);
    await execute(paths.policyPython, [
      "-c",
      `
from importlib.resources import files
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
capacity = json.loads(files("sentinel").joinpath("examples", "codex-background-capacity.json").read_text())
capacity["scope"]["id"] = sys.argv[2]
worker = json.loads(files("sentinel").joinpath("examples", "codex-worker-review.json").read_text())
worker["scope"] = capacity["scope"]
draft = s.save_draft(worker)
s.publish(worker["id"], expected_generation=draft["draft_generation"])
for operation in ("conversation.start", "delegation.assign", "conversation.send", "delegation.inspect",
                  "conversation.fork", "conversation.resume"):
    # Replace the paying-account requirement for the isolated loopback provider.
    key = "conversation-quota" if operation == "conversation.start" else operation
    grant = dict(schema_version=1, id=key, scope=capacity["scope"], operation=operation,
                 rules=[dict(id="fixture", effect="ALLOW", reason="Offline fixture.",
                             when=dict(field="resource_id", op="exists"))])
    draft = s.save_draft(grant, expected_generation=s.get_policy(key)["draft_generation"] if key != operation else 0)
    s.publish(key, expected_generation=draft["draft_generation"])
    if operation in ("conversation.start", "delegation.assign"):
        doc = dict(capacity, id=capacity["id"] + "." + operation, operation=operation)
        draft = s.save_draft(doc)
        s.publish(doc["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      project,
    ]);
    const carrier = await startFixture(
      paths.carrierPython,
      "carrier-incident-host",
      [root],
      cleanup,
      {
        ...process.env,
        PYTHONPATH:
          process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE ??
          process.env.PYTHONPATH,
      },
    );
    const output = await startFixture(
      paths.python,
      "turn-spend-owner",
      [
        root,
        paths.suite,
        codex,
        "--delegation",
        "--native-codex-binary",
        "--agent-capacity",
      ],
      cleanup,
      {
        ...process.env,
        CARRIER_URL: carrier,
        CARRIER_DATABASE: join(root, "carrier.sqlite3"),
      },
    );
    const { descriptor, environmentId, workspace } = JSON.parse(output);
    const owner = await ManagerHost.connect(descriptor, 15000);
    const options = {
      owner,
      workspace,
      stateDirectory: join(root, "state"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
    };
    const chats = await ConversationService.open(options);
    cleanup.unshift(() => chats.close());
    const target = {
      provider: "codex" as const,
      environmentId,
      cwd: ".",
      model: "gpt-5.4",
    };
    const request = {
      ...target,
      operationId: "parent",
      maxBackgroundAgents: 1,
    };
    const start = vi.spyOn(owner, "start");
    for (const maxBackgroundAgents of [undefined, 2]) {
      await expect(
        chats.start({ ...request, maxBackgroundAgents }),
      ).rejects.toMatchObject({ code: "policy_denied" });
    }
    expect(start).not.toHaveBeenCalled();
    const parent = await chats.start(request);
    expect(parent, JSON.stringify(parent)).toMatchObject({
      status: "completed",
      launch: { maxBackgroundAgents: 1 },
    });
    if (!parent.conversationId) throw new Error("Missing controlled session");
    expect(await chats.start(request)).toEqual(parent);
    await expect(
      chats.start({ ...request, maxBackgroundAgents: 0 }),
    ).rejects.toMatchObject({ code: "conflict" });
    expect(start).toHaveBeenCalledTimes(1);
    const challenge = async (conversationId: string, marker: string) => {
      const sent = await chats.send({
        conversationId,
        operationId: marker,
        text: marker,
      });
      expect(sent, JSON.stringify(sent)).toMatchObject({ status: "accepted" });
      if (!sent.turnId) throw new Error("Missing parent turn");
      const turnId = sent.turnId;

      await vi.waitFor(
        async () => {
          expect(await owner.result(conversationId, turnId)).toMatchObject({
            status: "completed",
          });
        },
        { timeout: 30000 },
      );
      const outcomes = JSON.parse(
        await readFile(join(root, `${marker}.json`), "utf8"),
      );
      expect(outcomes).toHaveLength(2);
      const { agent_id: agentId } = JSON.parse(outcomes[0]);
      expect(agentId).toEqual(expect.any(String));
      expect(outcomes[1]).toContain("agent thread limit reached");
      expect(await owner.inspectBackground(conversationId)).toMatchObject({
        agents: [{ id: agentId }],
      });
    };
    const conversationId = parent.conversationId;
    await challenge(conversationId, "capacity-parent");
    const fork = await chats.control({
      operationId: "fork",
      action: "fork",
      conversationId,
    });
    if (!fork.conversationId) throw new Error(JSON.stringify(fork));
    expect(
      await chats.control({
        operationId: "attach",
        action: "resume",
        resumeMode: "attach",
        conversationId: fork.conversationId,
      }),
    ).toMatchObject({ status: "completed" });
    await challenge(fork.conversationId, "capacity-fork");
    chats.close();
    cleanup.shift();
    const service = await DelegationService.open(options);
    cleanup.unshift(() => service.close());
    const child = {
      ...target,
      operationId: "worker",
      parentConversationId: conversationId,
      objective: "capacity-worker",
    };
    await expect(
      service.assign({
        ...child,
        operationId: "raise",
        maxBackgroundAgents: 2,
      }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    const delegate = vi.spyOn(owner, "delegateConversation");
    await expect(
      service.assign({
        ...target,
        operationId: "write-worker",
        objective: "capacity-worker",
        permissionMode: "workspace-write",
        maxBackgroundAgents: 0,
      }),
    ).rejects.toMatchObject({ code: "policy_approval_required" });
    expect(delegate).not.toHaveBeenCalled();
    const result = await service.assign({ ...child, maxBackgroundAgents: 0 });
    expect(delegate.mock.calls[0]?.[0]).toMatchObject({
      permissionMode: "read-only",
      maxBackgroundAgents: 0,
    });
    expect(result, JSON.stringify(result)).toMatchObject({
      status: "completed",
    });
    if (!result.assignmentId) throw new Error("No assignment");
    const id = result.assignmentId;
    await expect
      .poll(async () => (await service.inspect(id)).status, { timeout: 30000 })
      .toBe("awaiting_report");
    expect(
      JSON.parse(await readFile(join(root, "capacity-worker.json"), "utf8")),
    ).toEqual([
      expect.stringContaining("unsupported call"),
      expect.stringContaining("unsupported call"),
    ]);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("native Codex admits only the reviewed subset of inherited resources", {
  timeout: windows ? 240_000 : 120_000,
}, async (context) => {
  const paths = fixturePaths();
  const codex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
  if (!paths || !codex) return context.skip();
  // macOS limits the nested workflow socket to 104 bytes.
  const base = process.platform === "darwin" ? "/tmp" : tmpdir();
  const root = await mkdtemp(join(await realpath(base), "ri-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const sentinel = await startSentinel(root, 90);
    cleanup.unshift(sentinel.close);
    const carrier = await startFixture(
      paths.carrierPython,
      "carrier-incident-host",
      [root],
      cleanup,
      {
        ...process.env,
        PYTHONPATH:
          process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE ??
          process.env.PYTHONPATH,
      },
    );
    const payer = spawnSync(
      paths.python,
      [
        "-c",
        "import json,sys; from orchestration_mcp.broker import write_private; write_private(sys.argv[1],json.load(sys.stdin))",
        join(root, "fixture-payer.json"),
      ],
      {
        input: JSON.stringify({
          url: sentinel.url,
          token: sentinel.operator,
          workspaces: { [root]: project },
        }),
        env: {
          ...process.env,
          PYTHONPATH: join(paths.suite, "mcps", "orchestration", "src"),
        },
      },
    );
    expect(payer.status, payer.stderr?.toString()).toBe(0);
    const output = await startFixture(
      paths.python,
      "turn-spend-owner",
      [
        root,
        paths.suite,
        codex,
        "--delegation",
        "--native-codex-binary",
        "--funded-native",
      ],
      cleanup,
      {
        ...process.env,
        CARRIER_URL: carrier,
        CARRIER_DATABASE: join(root, "carrier.sqlite3"),
      },
    );
    const { descriptor, environmentId, workspace, native } = JSON.parse(output);
    const configure = async (action: string) =>
      JSON.parse(
        (
          await execute(paths.python, [
            fileURLToPath(
              new URL(
                "./fixtures/managed-launch-resources.py",
                import.meta.url,
              ),
            ),
            root,
            native,
            action,
          ])
        ).stdout,
      );
    const { store, skill } = await configure("setup");
    await execute(paths.policyPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
s.set_delegation_tree_limits(sys.argv[2], max_children=10, max_depth=3, max_descendants=12,
                             reason="Exercise resource inheritance in a nested group.")
for op in ("delegation.assign", "delegation.inspect", "delegation.assign_group", "delegation.reassign",
           "delegation.read_group_usage"):
    when = dict(field="resource_id", op="exists") if op not in ("delegation.assign", "delegation.reassign") else dict(
        field="context.resource_inheritance.parent_snapshot", op="exists")
    policy = dict(schema_version=1, id=op, operation=op, scope=dict(type="project", id=sys.argv[2]),
        rules=[dict(id="grant", effect="ALLOW", reason="Test the reviewed handoff.", when=when)])
    if op == "delegation.assign":
        policy["rules"].insert(0, dict(id="onward", effect="REQUIRE_APPROVAL", independent_reviewer=True,
            reason="Review further delegation.", when=dict(field="context.allow_resource_delegation", op="exists")))
    draft = s.save_draft(policy)
    s.publish(op, expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      project,
    ]);
    const owner = await ManagerHost.connect(descriptor, 15000);
    const options = (approval?: SentinelApproval) => ({
      owner,
      workspace,
      stateDirectory: join(root, "state"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
        approval,
      }),
    });
    const target = {
      provider: "codex" as const,
      environmentId,
      cwd: ".",
      model: "gpt-5.4",
    };
    const request = {
      ...target,
      operationId: "parent",
      permissionMode: "read-only" as const,
      allowResourceDelegation: true as const,
      resources: {
        skills: [skill],
        instructions: {
          store,
          publisher: "local",
          package: "review",
          prompt: "review",
        },
      },
    };
    let chats = await ConversationService.open(options());
    cleanup.unshift(() => chats.close());
    const held = await chats.start(request).catch((error: unknown) => error);
    expect(held, JSON.stringify(held)).toMatchObject({
      code: "policy_approval_required",
    });
    const approvalId = (held as SentinelPolicyError).decision?.approval_id;
    if (!approvalId) throw new Error("Missing parent review");
    const pending = await configure("pending");
    expect(JSON.stringify(pending)).not.toContain("private-");
    const approve = async (approvalId: string) => {
      expect(
        (
          await fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.operator}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
    };
    await approve(approvalId);
    chats.close();
    chats = await ConversationService.open(
      options({ operationKey: "parent", approvalId }),
    );
    const parent = await chats.start(request);
    expect(parent, JSON.stringify(parent)).toMatchObject({
      status: "completed",
      resourceSnapshotRef: expect.stringMatching(/^sha256:/),
    });
    if (!parent.conversationId) throw new Error("Missing parent");
    chats.close();
    cleanup.shift();
    await configure("change");
    let service = await DelegationService.open(options());
    cleanup.unshift(() => service.close());
    const child = {
      ...target,
      parentConversationId: parent.conversationId,
      operationId: "worker",
      objective: "run the review",
      inheritResources: { instructions: true, skills: ["audit"] },
    };
    const deliver = owner.delegateConversation.bind(owner);
    const submit = vi.spyOn(owner, "delegateConversation");
    await mkdir(join(workspace, "subdirectory"));
    await expect(
      service.assign({ ...child, operationId: "moved", cwd: "subdirectory" }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    await expect(
      service.assign({
        ...child,
        operationId: "other-env",
        environmentId: "other",
      }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    await expect(
      service.assign({
        ...child,
        operationId: "no-parent",
        parentConversationId: undefined,
      }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    await expect(
      service.assign({
        ...child,
        operationId: "raise",
        permissionMode: "full-access",
      }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    await expect(
      service.assign({
        ...child,
        operationId: "unknown",
        inheritResources: { skills: ["unknown"] },
      }),
    ).rejects.toThrow();
    expect(submit).not.toHaveBeenCalled();
    const flags = async () =>
      (await readFile(join(root, "model-requests.jsonl"), "utf8"))
        .trim()
        .split("\n")
        .map((row) => JSON.parse(row));
    for (const [operationId, instructions, skills] of [
      ["prompt", true, []],
      ["skill", false, ["audit"]],
      ["both", true, ["audit"]],
    ] as const) {
      const assignment = {
        ...child,
        operationId,
        inheritResources: { instructions, skills: [...skills] },
      };
      const result = await service.assign(assignment);
      expect(result, JSON.stringify(result)).toMatchObject({
        status: "completed",
      });
      if (!result.assignmentId) throw new Error("Missing child");
      const id = result.assignmentId;
      await expect
        .poll(async () => (await service.inspect(id)).status, {
          timeout: 30000,
        })
        .toBe("awaiting_report");
      expect((await flags()).at(-1)).toMatchObject({
        instructions,
        skill: Boolean(skills.length),
      });
      expect((await service.assign(assignment)).assignmentId).toBe(id);
    }
    expect(submit).toHaveBeenCalledTimes(3);
    submit.mockImplementationOnce(async (input) => {
      if (!input.inheritedResources)
        throw new Error("Missing resource selection");
      return deliver({
        ...input,
        inheritedResources: {
          ...input.inheritedResources,
          selected: `sha256:${"f".repeat(64)}`,
        },
      });
    });
    const changed = await service.assign({ ...child, operationId: "tampered" });
    expect(changed, JSON.stringify(changed)).toMatchObject({
      status: "failed",
      childConversationId: null,
      error: { code: "resource_changed" },
    });
    expect(submit).toHaveBeenCalledTimes(4);
    expect(await flags()).toHaveLength(3);

    const hold = join(root, "hold-launch-turn");
    await writeFile(hold, "");
    const nestedRequest = {
      ...child,
      operationId: "nested",
      allowResourceDelegation: true as const,
    };
    const review = await service
      .assign(nestedRequest)
      .catch((error: unknown) => error);
    expect(review, JSON.stringify(review)).toMatchObject({
      code: "policy_approval_required",
    });
    const reviewId = (review as SentinelPolicyError).decision?.approval_id;
    if (!reviewId) throw new Error("Missing child review");
    expect(submit).toHaveBeenCalledTimes(4);
    const details = await configure("pending");
    expect(JSON.stringify(details)).toContain(parent.resourceSnapshotRef);
    expect(JSON.stringify(details)).not.toContain("private-");
    await approve(reviewId);
    service.close();
    service = await DelegationService.open(
      options({ operationKey: "nested", approvalId: reviewId }),
    );
    const parentTask = await service.assign(nestedRequest);
    if (!parentTask.childConversationId)
      throw new Error(JSON.stringify(parentTask));
    const member = {
      ...target,
      objective: "review the instructions",
      inheritResources: { instructions: true },
    };
    const group = await service.assignGroup({
      operationId: "team",
      parentConversationId: parentTask.childConversationId,
      concurrency: 1,
      assignments: [member],
    });
    await rm(hold);
    const nested = group.members[0]?.assignmentId;
    if (!nested) throw new Error(JSON.stringify(group));
    await expect
      .poll(async () => (await service.inspect(nested)).status, {
        timeout: 30000,
      })
      .toBe("awaiting_report");
    expect((await flags()).at(-1)).toMatchObject({
      instructions: true,
      skill: false,
    });

    const reject = join(root, "reject-launch-turn");
    await writeFile(reject, "");
    const failed = await service.assign({
      ...member,
      parentConversationId: parent.conversationId,
      operationId: "failed",
    });
    if (!failed.assignmentId || !failed.attemptId)
      throw new Error(JSON.stringify(failed));
    const previous = failed.assignmentId;
    await expect
      .poll(async () => (await service.inspect(previous)).status, {
        timeout: 30000,
      })
      .toBe("failed");
    await rm(reject);
    const retry = {
      ...member,
      assignmentId: previous,
      attemptId: failed.attemptId,
      operationId: "replace",
    };
    await expect(
      service.reassign({
        ...retry,
        operationId: "expand",
        inheritResources: child.inheritResources,
      }),
    ).rejects.toMatchObject({ code: "authority_changed" });
    const replacement = await service.reassign(retry);
    if (!replacement.assignmentId) throw new Error(JSON.stringify(replacement));
    const current = replacement.assignmentId;
    await expect
      .poll(async () => (await service.inspect(current)).status, {
        timeout: 30000,
      })
      .toBe("awaiting_report");
    expect((await flags()).at(-1)).toMatchObject({
      instructions: true,
      skill: false,
    });
    service.close();
    await configure("fund-delegation");
    const funded = options();
    service = await DelegationService.open({
      ...funded,
      spend: {
        policy: funded.policy,
        meterActor: "fixture-meter",
        meterToken: sentinel.meter,
      },
    });
    const count = (await flags()).length;
    const budgeted = {
      operationId: "funded",
      parentConversationId: parent.conversationId,
      concurrency: 1,
      spendingLimit: { tokens: 60 },
      assignments: [member, { ...member, objective: "second review" }],
    };
    const admitted = await service.assignGroup(budgeted);
    expect(admitted.members[0], JSON.stringify(admitted)).toMatchObject({
      status: "completed",
    });
    await expect
      .poll(async () => service.groupUsage({ groupId: "funded" }), {
        timeout: 20000,
      })
      .toMatchObject({
        tokens: { limit: "60", charged: "26", reserved: "0", remaining: "34" },
      });
    const replayed = await service.assignGroup(budgeted);
    expect(replayed.members[0]?.assignmentId).toBe(
      admitted.members[0]?.assignmentId,
    );
    expect(replayed.members[1], JSON.stringify(replayed)).toMatchObject({
      status: "failed",
      error: { code: "delegation_group_tokens_exhausted" },
    });
    expect(await service.assignGroup(budgeted)).toEqual(replayed);
    expect(await service.groupUsage({ groupId: "funded" })).toMatchObject({
      tokens: { charged: "26", reserved: "0", remaining: "34" },
    });
    expect(await flags()).toHaveLength(count + 1);
    expect((await flags()).at(-1)).toMatchObject({
      instructions: true,
      skill: false,
    });
    expect(JSON.stringify(submit.mock.calls)).not.toContain("private-");
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("native Codex enforces captured Chat resource grants for workers and tasks", {
  timeout: windows ? 480_000 : 120_000,
}, async (context) => {
  const paths = fixturePaths();
  const codex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
  if (!paths || !codex) return context.skip();
  const base = process.platform === "darwin" ? "/tmp" : tmpdir();
  const root = await mkdtemp(join(await realpath(base), "cr-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const sentinel = await startSentinel(root);
    cleanup.unshift(sentinel.close);
    const carrier = await startFixture(
      paths.carrierPython,
      "carrier-incident-host",
      [root],
      cleanup,
      {
        ...process.env,
        PYTHONPATH:
          process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE ??
          process.env.PYTHONPATH,
      },
    );
    const output = await startFixture(
      paths.python,
      "turn-spend-owner",
      [root, paths.suite, codex, "--delegation", "--native-codex-binary"],
      cleanup,
      {
        ...process.env,
        CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1",
        CARRIER_URL: carrier,
        CARRIER_DATABASE: join(root, "carrier.sqlite3"),
      },
    );
    const { workspace, native, environmentId, offlineEnvironment } =
      JSON.parse(output);
    if (offlineEnvironment?.HOME !== join(root, "h"))
      throw new Error("Missing isolated Codex profile");
    const configure = async (action: string) =>
      JSON.parse(
        (
          await execute(paths.python, [
            fileURLToPath(
              new URL(
                "./fixtures/managed-launch-resources.py",
                import.meta.url,
              ),
            ),
            root,
            native,
            action,
          ])
        ).stdout,
      );
    const { store, skillTarget } = await configure("setup");
    await execute(paths.policyPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
policy=dict(schema_version=1,id="child",operation="delegation.assign",scope=dict(type="project",id=sys.argv[2]),
    rules=[dict(id="review",effect="REQUIRE_APPROVAL",reason="Review the selected Chat resources.",
                independent_reviewer=True,when=dict(field="context.managed_resources",op="exists")),
           dict(id="grant",effect="ALLOW",reason="Only allow captured Chat tasks.",
                when=dict(field="context.source",op="eq",value="suite_chat_tool"))])
draft=s.save_draft(policy)
s.publish(policy["id"],expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
      project,
    ]);
    offlineEnvironment.SUITE_CONDUCTOR_CODEX_RESOURCE_DELEGATION = "1";
    const suite = pinChatFixture(
      paths,
      root,
      sentinel.url,
      workspace,
      carrier,
      "fixture-actor",
      sentinel.client,
      offlineEnvironment,
      false,
    );
    cleanup.unshift(async () => {
      await suite("cleanup");
    });
    const key = randomUUID();
    const create = {
      key,
      profile: "work",
      provider: "codex",
      model: "gpt-5.4",
      cwd: workspace,
      permissionMode: "read-only",
      suiteTools: true,
      resources: {
        skills: { add: [{ target: skillTarget, required: true }] },
        instructions: {
          mode: "replace",
          required: true,
          target: {
            kind: "managed",
            store,
            publisher_id: "local",
            package_id: "review",
            prompt: "review",
          },
        },
      },
    };
    const approve = async () => {
      const pending = await configure("pending");
      const review = pending.find(
        (item: { status: string }) => item.status === "pending",
      );
      if (!review) throw new Error("Missing independent review");
      const url = `${sentinel.url}/v1/approvals/${review.approval_id}`;
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const details = await (await fetch(url, { headers })).json();
      expect(JSON.stringify(details)).not.toContain("private-");
      expect(
        (
          await fetch(`${url}/review`, {
            method: "POST",
            headers,
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      const request = reviewObject(reviewObject(details).request);
      const context = reviewObject(request.context);
      const managed = reviewObject(context.managed_resources);
      const snapshot = managed.snapshot_digest;
      assert(typeof snapshot === "string" && snapshot);
      return { context, managed, snapshot };
    };
    const held = await suite("chat-create", create);
    expect(held, JSON.stringify(held)).toMatchObject({
      error: { code: "policy_approval_required" },
      owner: null,
    });
    const original = await approve();
    expect(original.context.allow_resource_delegation).toBe(true);
    const delegable = reviewObject(original.context.delegable_resources);
    expect(delegable.render_digest).not.toBe(original.managed.render_digest);
    delete offlineEnvironment.SUITE_CONDUCTOR_CODEX_RESOURCE_DELEGATION;
    const opened = await suite("chat-create", create, "retry");
    expect(opened, JSON.stringify(opened)).toMatchObject({
      response: { sessionConfirmed: true },
    });
    await configure("change");
    const tool = (
      name: string,
      id: string,
      selection?: Record<string, unknown>,
      changeAtHandoff = false,
    ) =>
      suite(
        "captured-tool",
        {
          parent: key,
          fixtureChangeResourceAtHandoff: changeAtHandoff,
          name,
          arguments: {
            provider: "codex",
            environment_id: environmentId,
            cwd: workspace,
            operation_id: id,
            ...(name === "delegate_conversation_task" && {
              instruction: "Review the change",
            }),
            ...(selection && { inherit_resources: selection }),
          },
        },
        "retry",
      );
    const task = "delegate_conversation_task";
    const flags = async () =>
      (await readFile(join(root, "model-requests.jsonl"), "utf8"))
        .trim()
        .split("\n")
        .map((row) => JSON.parse(row));
    await writeFile(join(root, "check-parent-tools"), "");
    const plain = await tool(task, "plain");
    expect(plain, JSON.stringify(plain)).toMatchObject({
      response: { status: "completed" },
    });
    await expect
      .poll(flags, { timeout: 20000 })
      .toMatchObject([{ instructions: false, skill: false }]);
    const noSelection = await tool(task, "empty", {});
    expect(noSelection).toMatchObject({ error: { code: "resource_changed" } });
    const unknown = await tool(task, "unknown", { skills: ["unapproved"] });
    expect(unknown, JSON.stringify(unknown)).toMatchObject({
      error: { code: "resource_changed" },
    });
    const request = { instructions: true, skills: ["audit"] };
    const waiting = await tool(task, "selected", request);
    expect(waiting, JSON.stringify(waiting)).toMatchObject({
      error: { code: "policy_approval_required" },
    });
    const grant = await approve();
    expect(
      reviewObject(grant.context.resource_inheritance).parent_snapshot,
    ).toBe(delegable.snapshot_digest);
    expect(grant.managed.instruction_set_digest).toBe(
      delegable.instruction_set_digest,
    );
    const assigned = await tool(task, "selected", request);
    expect(assigned, JSON.stringify(assigned)).toMatchObject({
      response: { status: "completed" },
    });
    expect(JSON.stringify(assigned)).not.toContain("private-instructions");
    await expect.poll(flags, { timeout: 20000 }).toMatchObject([
      { instructions: false, skill: false, parentTools: false },
      { instructions: true, skill: true, parentTools: false },
    ]);
    expect(
      (await tool(task, "selected", request)).response.child_operation_id,
    ).toBe(assigned.response.child_operation_id);
    const worker = "start_conversation";
    const child = await tool(worker, "worker", { instructions: true });
    expect(child, JSON.stringify(child)).toMatchObject({
      error: { code: "policy_approval_required" },
    });
    const subset = await approve();
    expect(subset.managed.skill_count).toBe(0);
    const result = await tool(worker, "worker", { instructions: true });
    expect(result, JSON.stringify(result)).toMatchObject({
      response: { status: "completed" },
    });
    const childId = result.response.child_operation_id;
    await execute(paths.policyPython, [
      "-c",
      `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
for operation in ("conversation.send", "conversation.fork"):
    key = "conversation-send-model" if operation == "conversation.send" else "captured-fork"
    rules = [dict(id="worker", effect="ALLOW", reason="Exercise the captured worker.",
                  when=dict(field="context.source", op="eq", value="suite_chat_tool")),
             dict(id="require-origin", effect="DENY", reason="Keep the worker's approved selection.",
                  when={"not": dict(field="context.runtime_launch_snapshot", op="in", value=sys.argv[2:4])})]
    version = s.get_policy(key)["draft_generation"] if operation == "conversation.send" else 0
    saved = s.save_draft(dict(schema_version=1, id=key, operation=operation,
                              scope=dict(type="project", id=sys.argv[4]), rules=rules), expected_generation=version)
    s.publish(key, expected_generation=saved["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
      subset.snapshot,
      grant.snapshot,
      project,
    ]);
    offlineEnvironment.CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY = "1";
    offlineEnvironment.CONVERSATION_MANAGER_RUNTIME_CAPABILITIES = "1";
    const follow = (
      conversation_id: string,
      operation_id: string,
      fork = false,
    ) =>
      suite(
        "captured-tool",
        {
          parent: key,
          name: fork ? "fork_conversation" : "send_conversation_message",
          arguments: {
            operation_id,
            conversation_id,
            ...(!fork && { text: "Check the approved instructions." }),
          },
        },
        "retry",
      );
    offlineEnvironment.CONDUCTOR_FIXTURE_DRIFT_CHAT_INSTRUCTIONS = "1";
    for (const fork of [false, true]) {
      const denied = await follow(
        childId,
        fork ? "changed-fork" : "changed-send",
        fork,
      );
      expect(denied, JSON.stringify(denied)).toMatchObject({
        error: { code: "resource_changed" },
      });
    }
    delete offlineEnvironment.CONDUCTOR_FIXTURE_DRIFT_CHAT_INSTRUCTIONS;
    offlineEnvironment.CONDUCTOR_FIXTURE_DROP_WORKER_SNAPSHOT = "1";
    for (const fork of [false, true]) {
      const denied = await follow(
        childId,
        fork ? "lost-fork" : "lost-send",
        fork,
      );
      expect(denied, JSON.stringify(denied)).toMatchObject({
        response: {
          status: "failed",
          child_operation_id: null,
          error: { code: "resource_changed" },
        },
      });
    }
    delete offlineEnvironment.CONDUCTOR_FIXTURE_DROP_WORKER_SNAPSHOT;
    const unselected = await follow(
      plain.response.result.execution_id,
      "missing-grant",
    );
    expect(unselected, JSON.stringify(unselected)).toMatchObject({
      error: { code: "policy_denied" },
    });
    const sent = await follow(childId, "reviewed-send");
    expect(sent, JSON.stringify(sent)).toMatchObject({
      response: { status: "completed" },
    });
    await expect.poll(flags, { timeout: 20000 }).toMatchObject([
      { instructions: false, skill: false },
      { instructions: true, skill: true },
      { instructions: true, skill: false, parentTools: false },
    ]);
    const forked = await follow(childId, "reviewed-fork", true);
    expect(forked, JSON.stringify(forked)).toMatchObject({
      response: { status: "completed" },
    });
    const continued = await follow(
      forked.response.child_operation_id,
      "fork-send",
    );
    expect(continued, JSON.stringify(continued)).toMatchObject({
      response: { status: "completed" },
    });
    await expect.poll(flags, { timeout: 20000 }).toHaveLength(4);
    expect((await flags())[3]).toMatchObject({
      instructions: true,
      skill: false,
      parentTools: false,
    });
    const delegated = await follow(
      assigned.response.result.execution_id,
      "delegated-send",
    );
    expect(delegated, JSON.stringify(delegated)).toMatchObject({
      response: { status: "completed" },
    });
    await expect.poll(flags, { timeout: 20000 }).toHaveLength(5);
    expect((await flags())[4]).toMatchObject({
      instructions: true,
      skill: true,
      parentTools: false,
    });
    const last = { skills: ["audit"] };
    expect(await tool(task, "drift", last)).toMatchObject({
      error: { code: "policy_approval_required" },
    });
    const skillOnly = await approve();
    expect(skillOnly.managed.instruction_count).toBe(0);
    const changed = await tool(task, "drift", last, true);
    expect(changed, JSON.stringify(changed)).toMatchObject({
      response: { status: "failed" },
    });
    expect(await flags()).toHaveLength(5);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});

test("limits isolated Codex terminals and preserves the reviewed ceiling at handoff", {
  timeout: windows ? 120_000 : 45_000,
}, async (context) => {
  const paths = fixturePaths();
  if (!paths) return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "terminal-limit-"));
  const cleanup: (() => void | Promise<void>)[] = [];
  try {
    const { sentinel, workspace, profiles, manager } =
      await startProviderFixture(root, paths, cleanup, ["conversation.send"]);
    const service = await ConversationService.open({
      owner: manager,
      workspace,
      stateDirectory: join(root, "state"),
      policy: new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      }),
      quotaMaxAge: 180,
    });
    cleanup.unshift(() => service.close());
    const launch = {
      operationId: "limited",
      provider: "codex" as const,
      environmentId: profiles.work.environmentId,
      cwd: ".",
      model: "fixture-model",
      permissionMode: "read-only" as const,
      maxBackgroundAgents: 0,
      maxBackgroundProcesses: 0,
    };
    for (const change of [
      { maxBackgroundAgents: 1 },
      { codexServerMode: "shared" as const },
      { permissionMode: "full-access" as const },
    ])
      await expect(async () =>
        service.start({ ...launch, ...change }),
      ).rejects.toMatchObject({ code: "unsupported" });
    expect((await effects(profiles.work)).threads).toBe(0);
    const started = await service.start(launch);
    expect(started).toMatchObject({
      status: "completed",
      launch: { maxBackgroundAgents: 0, maxBackgroundProcesses: 0 },
    });
    if (!started.conversationId) throw new Error("Missing limited thread");
    await expect(async () =>
      service.start({ ...launch, maxBackgroundProcesses: 1 }),
    ).rejects.toMatchObject({ code: "conflict" });
    const home = profiles.work.native;
    await writeFile(
      join(home, "background-fixture.json"),
      JSON.stringify({ item: "excess" }),
    );
    await expect
      .poll(
        async () =>
          readFile(join(home, "background-stops"), "utf8").catch(() => ""),
        { timeout: 10000 },
      )
      .toBe(`excess${EOL}`);
    const id = started.conversationId;
    await expect
      .poll(async () => service.events(id), { timeout: 10000 })
      .toMatchObject({
        events: expect.arrayContaining([
          expect.objectContaining({
            kind: "background.limit",
            payload: expect.objectContaining({ state: "removed", limit: 0 }),
          }),
        ]),
      });
    const sent = await service.send({
      conversationId: id,
      operationId: "after-stop",
      text: "metered:after-stop",
    });
    expect(sent).toMatchObject({ status: "accepted" });
    expect((await effects(profiles.work)).turns).toBe(1);
  } finally {
    await cleanIntegrationFixture(root, cleanup);
  }
});
