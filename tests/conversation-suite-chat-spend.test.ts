import { execFile, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  mkdtemp,
  readdir,
  readFile,
  realpath,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, it } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import { hash } from "../packages/orchestration/conversation/dist/scope.js";
import {
  sentinelPython as fixtureSentinelPython,
  startSentinel,
  turnRejections,
} from "./fixtures/sentinel.js";
import { configureSuiteTransfer } from "./fixtures/suite-transfer.js";

const execute = promisify(execFile);
const path = (name: string) => fileURLToPath(new URL(name, import.meta.url));

it.for([
  "paired enrolled Suite Chat steering and queued turns",
  "paired enrolled Suite Chat tool completion guidance",
  "paired enrolled Suite Chat attested estimates",
  "paired enrolled Suite Chat reviewed payer transfer",
  "paired pinned enrolled Suite Chat reviewed payer transfer",
  "paired enrolled Suite Chat reviewed sends and command costs",
  "paired pinned enrolled Suite Chat reviewed sends and command costs",
  "paired enrolled Suite Chat missing usage baseline",
  "local enrolled Suite Chat missing usage baseline",
  "paired enrolled Suite Chat provider continuations",
  "paired enrolled Suite Chat rejected provider continuations",
  "paired enrolled Suite Chat continuations after reviewed payer transfer",
  "local enrolled Suite Chat provider continuations",
  "local enrolled Suite Chat rejected provider continuations",
  "local enrolled Suite Chat continuations after reviewed payer transfer",
  "local enrolled Suite Chat reviewed payer transfer",
  "captured enrolled Suite Chat reviewed payer transfer",
  "captured enrolled Suite Chat idle child reviewed payer transfer",
  "captured enrolled Suite Chat queue after reviewed payer transfer",
  "captured enrolled Suite Chat continuations after reviewed payer transfer",
  "local enrolled Suite Chat attested estimates",
  "captured enrolled Suite Chat attested estimates",
  "local enrolled Suite Chat steering and queued turns",
  "local enrolled Suite Chat supervised deliveries",
  "local Suite Chat supervisor evaluation",
  "local Suite Chat reviewed supervisor evaluation",
  "local Suite Chat supervised queue",
  "local Suite Chat supervised queue guidance",
  "local Suite Chat supervised direct steering",
  "local Suite Chat supervised direct follow-up",
  "local enrolled Suite Chat reviewed sends and command costs",
  "captured enrolled Suite Chat tool completion guidance",
  "captured Suite Chat steering and queued turns",
  "captured Suite Chat tool completion guidance",
  ...["local", "paired"].flatMap((route) =>
    [
      "steering and queued turns",
      "reviewed sends and command costs",
      "tool completion guidance",
    ].map((scenario) => `${route} Suite Chat ${scenario}`),
  ),
])(
  "meters %s across restarts",
  { timeout: process.platform === "win32" ? 400000 : 160000 },
  async (scenario, context) => {
    const sentinelPython = fixtureSentinelPython;
    const transfers = scenario.endsWith("reviewed payer transfer");
    const movedQueue = scenario.includes("queue after reviewed payer transfer");
    const lateUsage = scenario.includes(
      "continuations after reviewed payer transfer",
    );
    const reviewedEvaluation = scenario.endsWith(
      "reviewed supervisor evaluation",
    );
    const directSteering = scenario.endsWith("supervised direct steering");
    const directSend = scenario.endsWith("supervised direct follow-up");
    const intervention =
      scenario.includes("supervised queue") || directSteering || directSend;
    const supervisor =
      scenario.endsWith("supervisor evaluation") || intervention;
    const forecasts = scenario.endsWith("attested estimates");
    const enrolled = scenario.includes("enrolled");
    const captured = scenario.startsWith("captured");
    const paired = scenario.startsWith("paired");
    const pinned = scenario.includes("pinned");
    const costs = scenario.endsWith("command costs");
    const ownerConfig = paired
      ? "AIXAND_CONNECT_SENTINEL_PAYER_CONFIG"
      : "SUITE_CONDUCTOR_SENTINEL_PAYER_CONFIG";
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    const provider = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
    if (
      !python ||
      !suite ||
      !provider ||
      !sentinelPython ||
      (process.platform === "win32" && !process.env.CM_TEST_COMMAND_LAUNCHER)
    )
      return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "scm-"));
    const sentinel = await startSentinel(
      root,
      costs ? 200 : intervention ? 120 : 80,
      {
        ...(costs && { dailyCostLimit: "0.10" }),
        conversationQueue: { limit: 3, timeout: 600 },
        ...(forecasts && { estimateAgeSeconds: 600 }),
      },
    );
    const projectsFile = join(root, "turn-projects.json");
    const payerConfig = join(root, "payer-owner.json");
    const admin = async (...args: string[]) =>
      JSON.parse(
        (
          await execute(sentinelPython, [
            "-m",
            "sentinel.cli",
            "--db",
            join(root, "sentinel.sqlite3"),
            ...args,
          ])
        ).stdout,
      );
    const fixture = spawn(
      python,
      [
        path("./fixtures/turn-spend-owner.py"),
        root,
        suite,
        provider,
        "--hold-first-turn",
        ...(supervisor ? ["--meter-supervision"] : []),
        ...(intervention ? ["--hold-supervision-evaluation"] : []),
        ...(lateUsage ? ["--hold-provider-resume"] : []),
        costs ? "--meter-command-turn" : "--steering-spend",
      ],
      { stdio: ["pipe", "pipe", "inherit"] },
    );
    const exited = new Promise((resolve) => fixture.once("close", resolve));
    const lines = createInterface({ input: fixture.stdout });
    const chat = async (
      op: string,
      args: object = {},
      env: Record<string, string | undefined> = {},
    ) => {
      const { stdout } = await execute(
        python,
        [
          path("./fixtures/suite-embedded-chat-owner.py"),
          root,
          suite,
          op,
          JSON.stringify(args),
        ],
        {
          env: {
            ...process.env,
            SUITE_CONDUCTOR_CAPTURED_TOOLS: captured ? "1" : "0",
            SUITE_CONDUCTOR_CHAT_ROUTE: "1",
            SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE: paired ? "1" : "0",
            SUITE_CONDUCTOR_PIN_PAIRED_CODEX_ACCESS:
              pinned && op === "paired-create" ? "1" : "0",
            CONDUCTOR_FIXTURE_QUEUE_SWEEPS: "manual",
            SUITE_CONDUCTOR_NODE: process.execPath,
            SUITE_CONDUCTOR_CLI: path(
              "../packages/orchestration/conversation/dist/cli.js",
            ),
            CONDUCTOR_STATE_DIR: join(root, "conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_TURN_METER_TOKEN: sentinel.meter,
            CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE: "40",
            CONDUCTOR_SENTINEL_TURN_METER_ACTOR: "fixture-meter",
            ...(costs && {
              CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE: "0.06",
              CONDUCTOR_SENTINEL_TURN_COST_CURRENCY: "USD",
            }),
            ...(forecasts && {
              CONDUCTOR_SENTINEL_TURN_ESTIMATE_SOURCE: "plan",
            }),
            ...(transfers && {
              SUITE_CONDUCTOR_SENTINEL_TURN_PROJECTS: projectsFile,
            }),
            ...(enrolled && {
              CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED: "1",
              [ownerConfig]: payerConfig,
            }),
            ...env,
          },
        },
      );
      return JSON.parse(stdout);
    };
    const reviews = async () =>
      JSON.parse(
        (
          await execute(sentinelPython, [
            "-c",
            "import sys,json;from sentinel import Sentinel;print(json.dumps(Sentinel(sys.argv[1]).list_approvals()))",
            join(root, "sentinel.sqlite3"),
          ])
        ).stdout,
      );
    const approveReview = async (approvalId: string) => {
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
    };
    const totals = async (token = sentinel.operator) => {
      const r = await fetch(`${sentinel.url}/v1/token-usage`, {
        headers: { authorization: `Bearer ${token}` },
      });
      expect(r.status).toBe(200);
      return r.json();
    };
    try {
      const ready = await lines[Symbol.asyncIterator]().next();
      if (ready.done)
        throw new Error("The Codex fixture stopped during setup.");
      const { workspace, native, environmentId } = JSON.parse(ready.value);
      await writeFile(join(workspace, ".fixture-model"), "fixture-model");
      let destinationOperator = "";
      let destinationReviewer = "";
      if (enrolled) {
        const dispatcher = await admin(
          "credential",
          "issue",
          "--project",
          "fixture-project",
          "--actor",
          "fixture-dispatcher",
          "--role",
          "operator",
        );
        const privateFile = async (file: string, data: object) => {
          const writing = execute(python, [
            "-c",
            `
import json, sys
sys.path.insert(0,sys.argv[1])
from orchestration_mcp.broker import write_private
write_private(sys.argv[2],json.load(sys.stdin))
`,
            join(suite, "mcps", "orchestration", "src"),
            file,
          ]);
          writing.child.stdin?.end(JSON.stringify(data));
          await writing;
        };
        await privateFile(payerConfig, {
          url: sentinel.url,
          token: dispatcher.token,
          strict: true,
          workspaces: { [workspace]: "fixture-project" },
        });
        if (transfers) {
          const incoming = await configureSuiteTransfer(
            admin,
            privateFile,
            root,
            projectsFile,
            sentinel.url,
            sentinelPython,
            movedQueue,
          );
          destinationOperator = incoming.operator;
          destinationReviewer = incoming.reviewer;
        }
        await admin(
          "budget",
          "turn-payer",
          "enforcement",
          "required",
          "--reason",
          "Require enrollment on every Chat delivery.",
        );
      }
      const enroll = async (chatId: string, child?: string) => {
        const run = (action: string, operator?: string) =>
          chat(
            "chat-payer",
            { action, chatId, child },
            {
              CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN: operator,
            },
          );
        const binding = await run("owner");
        expect(binding).toEqual({
          owner_id: expect.any(String),
          project_id: "fixture-project",
          enrollment_ready: true,
        });
        await admin(
          "budget",
          "turn-payer",
          "grant-owner",
          "fixture-project",
          "--owner-id",
          binding.owner_id,
          "--operator",
          "fixture-reviewer",
          "--dispatch-operator",
          "fixture-dispatcher",
          "--reason",
          "Grant the selected Chat owner.",
        );
        expect(await run("status")).toMatchObject({
          error: { code: "turn_payer_unavailable" },
        });
        expect(await run("enroll", sentinel.client)).toHaveProperty("error");
        for (const action of ["enroll", "enroll", "status"]) {
          expect(
            await run(
              action,
              action === "enroll" ? sentinel.operator : undefined,
            ),
          ).toEqual({ payer_revision: 1 });
        }
      };
      await execute(sentinelPython, [
        "-c",
        `
from sentinel import Sentinel
import sys
s=Sentinel(sys.argv[1])
if sys.argv[2]=="supervision":
    s.conversation_turn_meter_requirement("fixture-project",required=True)
    import json
    from importlib.resources import files
    examples = ["supervised-steering-review.json", "supervised-followup-review.json"]
    if sys.argv[4] == "review-evaluation":
        examples.append("supervision-evaluation-review.json")
    for example in examples:
        rule=json.loads(files("sentinel").joinpath("examples",example).read_text())
        rule["scope"]["id"]="fixture-project"
        draft=s.save_draft(rule)
        s.publish(rule["id"],expected_generation=draft["draft_generation"])
    draft=s.save_draft(dict(schema_version=1,id="meter-supervisor-send",operation="supervision.follow_up",
        scope=dict(type="project",id="fixture-project"),
        rules=[dict(id="fixture",effect="ALLOW",reason="Follow up from this evaluation.",
                    when=dict(field="context.evaluation_id",op="exists"))]), expected_generation=0)
    s.publish("meter-supervisor-send",expected_generation=draft["draft_generation"])
    draft=s.save_draft(dict(schema_version=1,id="meter-supervisor-steer",operation="supervision.steer",
        scope=dict(type="project",id="fixture-project"),
        rules=[dict(id="fixture",effect="ALLOW",reason="Steer only during an authorized evaluation.",
                    when=dict(field="context.evaluation_id",op="exists"))]), expected_generation=0)
    s.publish("meter-supervisor-steer",expected_generation=draft["draft_generation"])
    draft=s.save_draft(dict(schema_version=1,id="meter-supervisor-launch",operation="supervision.launch",
        scope=dict(type="project",id="fixture-project"),
        rules=[dict(id="fixture",effect="ALLOW",reason="Launch a supervised fixture under the project meter.",
                    when=dict(field="context.evaluation_id",op="exists"))]), expected_generation=0)
    s.publish("meter-supervisor-launch",expected_generation=draft["draft_generation"])
    draft=s.save_draft(dict(schema_version=1,id="meter-supervisor-queue",operation="supervision.queue",
        scope=dict(type="project",id="fixture-project"),
        rules=[dict(id="fixture",effect="ALLOW",reason="Queue a follow-up from this evaluation.",
                    when=dict(field="context.evaluation_id",op="exists"))]), expected_generation=0)
    s.publish("meter-supervisor-queue",expected_generation=draft["draft_generation"])
if sys.argv[3] == "suite_chat_paired":
    draft=s.save_draft(dict(schema_version=1,id="paired-chat-resume",operation="conversation.resume",
        scope=dict(type="project",id="fixture-project"),
        rules=[dict(id="paired",effect="ALLOW",reason="Restore the original paired worker.",
                    when=dict(field="context.source",op="eq",value=sys.argv[3]))]), expected_generation=0)
    s.publish("paired-chat-resume",expected_generation=draft["draft_generation"])
for operation, key in [("conversation.start","conversation-quota"),("conversation.send","conversation-send-model")]:
    rules=[dict(field="context.source",op="eq",value=sys.argv[3])]
    if operation=="conversation.send":
        rules.extend([dict(field="context.conversation_turn_basis.estimate_tokens",op="eq",value=40),
                      dict(field="context.conversation_turn_basis.native_thread_id",op="exists")])
    if sys.argv[3] == "suite_chat_tool":
        if operation=="conversation.start":
            rules=[dict(field="context.source",op="in",value=["suite_chat","suite_chat_tool"])]
        else:
            rules.extend(dict(field="context."+field,op="exists") for field in
                         ("mcp_inventory_digest","parent_conversation_id","suite_tool_capture_digest"))
    if sys.argv[2]=="supervision":
        rules=[dict(field="context.conductor_scope",op="exists")]
    review = sys.argv[2] == "review" and operation == "conversation.send"
    draft=s.save_draft(dict(schema_version=1,id=key,operation=operation,scope=dict(type="project",id="fixture-project"),
         rules=[dict(id="local",effect="REQUIRE_APPROVAL" if review else "ALLOW",**({"independent_reviewer":True} if review else {}),reason="Use the metered Suite Chat route.",when={"all":rules})]),
         expected_generation=s.get_policy(key)["draft_generation"])
    s.publish(key,expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        supervisor
          ? "supervision"
          : costs || (captured && scenario.endsWith("guidance"))
            ? "review"
            : "allow",
        captured
          ? "suite_chat_tool"
          : paired
            ? "suite_chat_paired"
            : "suite_chat",
        reviewedEvaluation ? "review-evaluation" : "normal",
      ]);
      const chatId = randomUUID(),
        other = randomUUID();
      const verifyTransfer = async (child?: string, peer?: string) => {
        const payer = (
          action: string,
          transfer?: object,
          operator?: string,
          env: Record<string, string | undefined> = {},
          sibling = false,
        ) =>
          chat(
            "chat-payer",
            {
              action,
              chatId: sibling && !captured ? other : chatId,
              child: sibling ? peer : child,
              transfer,
            },
            { CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN: operator, ...env },
          );
        const send = (
          key: string,
          env: Record<string, string | undefined> = {},
          sibling = false,
        ) =>
          captured
            ? chat(
                "captured-tool",
                {
                  parent: chatId,
                  name: "send_conversation_message",
                  arguments: {
                    operation_id: key,
                    conversation_id: sibling ? peer : child,
                    text:
                      lateUsage && !sibling
                        ? "metered:provider-resume"
                        : "metered:first",
                  },
                },
                env,
              )
            : chat(
                "chat-send",
                {
                  chatId: sibling ? other : chatId,
                  key,
                  text:
                    lateUsage && !sibling
                      ? "metered:provider-resume"
                      : "metered:first",
                },
                env,
              );
        const accepted = captured
          ? { response: { status: "completed" } }
          : { turn: expect.any(String) };
        const idle = movedQueue || scenario.includes("idle child");
        const original = randomUUID();
        if (!idle) expect(await send(original)).toMatchObject(accepted);
        const intent = {
          destinationProjectId: "destination",
          payerRevision: 1,
          requestKey: randomUUID(),
          reason: "Fund future turns separately.",
        };
        const proposal = await payer("transfer-propose", intent);
        expect(proposal).toMatchObject({ state: "pending", payer_revision: 1 });
        expect(await payer("transfer-propose", intent)).toEqual(proposal);
        const grant = {
          transferId: proposal.transfer_id,
          proposalDigest: proposal.proposal_digest,
        };
        const apply = (env: Record<string, string | undefined> = {}) =>
          payer(
            "transfer-apply",
            { ...grant, payerRevision: 1 },
            sentinel.operator,
            env,
          );
        expect(
          await payer("transfer-accept", grant, destinationOperator, {}, true),
        ).toHaveProperty("error.code", "conflict");
        expect(
          await payer(
            "transfer-accept",
            { ...grant, proposalDigest: "f".repeat(64) },
            destinationOperator,
          ),
        ).toHaveProperty("error.code", "conflict");
        expect(
          await payer("transfer-accept", grant, sentinel.operator),
        ).toHaveProperty("error");
        const incoming = await payer(
          "transfer-accept",
          grant,
          destinationOperator,
        );
        expect(incoming).toEqual({
          transfer_id: proposal.transfer_id,
          state: "pending_review",
          approval_id: expect.any(String),
        });
        const review = await fetch(
          `${sentinel.url}/v1/approvals/${proposal.approval_id}/review`,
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
        expect(await apply()).toHaveProperty("error");
        if (!movedQueue) await writeFile(join(root, "release-first-turn"), "");
        const restore = async () =>
          expect(await chat("meter-restore", { chatId })).toEqual({
            pending: 0,
          });
        await restore();
        expect(await totals()).toMatchObject({ used_tokens: idle ? 0 : 28 });
        expect(await apply()).toHaveProperty("error");
        expect(
          await payer("transfer-accept", grant, destinationOperator),
        ).toEqual(incoming);
        const consent = await fetch(
          `${sentinel.url}/v1/approvals/${incoming.approval_id}/review`,
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${destinationReviewer}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution: "approved" }),
          },
        );
        expect(consent.status).toBe(200);
        await consent.body?.cancel();
        expect(
          await apply({ CONDUCTOR_FIXTURE_DROP_PAYER_APPLY: "1" }),
        ).toHaveProperty("error.code", "unavailable");
        expect(await send(randomUUID())).toHaveProperty(
          "error.code",
          "turn_payer_unavailable",
        );
        const applied = await apply();
        expect(applied).toMatchObject({ state: "applied", payer_revision: 2 });
        expect(await apply()).toEqual(applied);
        expect(await payer("status")).toEqual({
          payer_revision: 2,
          project_id: "destination",
        });
        expect(await payer("status", undefined, undefined, {}, true)).toEqual({
          payer_revision: 1,
        });
        expect(
          await send(randomUUID(), {
            SUITE_CONDUCTOR_SENTINEL_TURN_PROJECTS: undefined,
          }),
        ).toHaveProperty("error.code", "configuration");
        if (!idle) expect(await send(original)).toMatchObject(accepted);
        const firstPaid = await send(randomUUID());
        expect(firstPaid).toMatchObject(accepted);
        if (movedQueue) {
          const request = {
            parent: chatId,
            name: "queue_conversation_message",
            arguments: {
              operation_id: randomUUID(),
              conversation_id: child,
              expected_turn_id: firstPaid.response.result.result.turn_id,
              mode: "after_turn",
              text: "metered:queued",
            },
          };
          for (let i = 0; i < 2; i++)
            expect(await chat("captured-tool", request)).toMatchObject({
              response: { status: "completed" },
            });
          await writeFile(join(root, "release-first-turn"), "");
          await restore();
          expect(await totals(destinationOperator)).toMatchObject({
            used_tokens: 28,
          });
          for (let i = 0; i < 2; i++)
            await chat("catalog-captured-sweep", { chatId: child });
        }
        await restore();
        expect(await totals()).toMatchObject({ used_tokens: idle ? 0 : 28 });
        expect(await totals(destinationOperator)).toMatchObject({
          used_tokens: movedQueue ? 56 : 28,
        });
        expect(await send(randomUUID())).toHaveProperty(
          "error.code",
          "budget_usage_exhausted",
        );
        expect(await send(randomUUID(), {}, true)).toMatchObject(accepted);
        await restore();
        expect(await totals()).toMatchObject({ used_tokens: idle ? 28 : 56 });
        expect(await totals(destinationOperator)).toMatchObject({
          used_tokens: movedQueue ? 56 : 28,
        });
        if (lateUsage) {
          expect(
            await chat("meter-restore", { chatId, continuations: true }),
          ).toEqual({ pending: 0 });
          expect(await totals()).toMatchObject({ used_tokens: 112 });
          expect(await totals(destinationOperator)).toMatchObject({
            used_tokens: 84,
          });
        }
      };
      const estimator = (child?: string, peer?: string) => {
        const pending = (id = child ?? chatId) =>
          chat("chat-payer", {
            chatId: captured ? chatId : id,
            child: captured ? id : undefined,
            action: "estimates",
          });
        const attest = async (operation: string, wrong = false) => {
          const result = await pending();
          expect(result).toEqual({
            requests: [
              {
                operationId: expect.any(String),
                estimateSubject: {
                  operation,
                  scope: expect.any(String),
                  owner_route: expect.any(String),
                  consumer_actor_id: "fixture-actor",
                  source: "plan",
                  intent_digest: expect.stringMatching(/^[0-9a-f]{64}$/u),
                  estimate: { tokens: 40 },
                },
              },
            ],
          });
          expect(await pending(peer ?? other)).toEqual({ requests: [] });
          const subject = result.requests[0].estimateSubject;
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
                attestation_id: randomUUID(),
                source_ref: "reviewed-chat-forecast",
                ...subject,
                ...(wrong && { intent_digest: "f".repeat(64) }),
                observed_at: new Date().toISOString(),
              }),
            },
          );
          expect(response.status).toBe(200);
          await response.body?.cancel();
        };
        return { pending, attest };
      };
      const verifyQueuedContinuations = async (child?: string) => {
        const scan = { chatId, child, continuations: true };
        expect(
          await chat("meter-restore", { ...scan, changeQueue: true }),
        ).toEqual({ pending: 0, changed: true });
        expect(await totals()).toMatchObject({ used_tokens: 63 });
        for (let pass = 0; pass < 2; pass++) {
          expect(
            await chat("meter-restore", { ...scan, retryNow: true }),
          ).toEqual({ pending: 0 });
          expect(await totals()).toMatchObject({
            used_tokens: 119,
            input_tokens: 99,
            output_tokens: 20,
          });
        }
      };
      if (captured) {
        await writeFile(
          join(native, "fixture-catalog.json"),
          JSON.stringify([
            {
              name: "fixture",
              runtimeStatus: "connected",
              serverCapabilities: { tools: {} },
              tools: {
                read: { name: "read", inputSchema: { type: "object" } },
              },
            },
          ]),
        );
        expect(
          await chat("chat-create", {
            key: chatId,
            profile: "work",
            cwd: workspace,
            model: "fixture-model",
            suiteTools: true,
            permissionMode: "workspace-write",
          }),
        ).toMatchObject({ response: { sessionConfirmed: true } });
        const capture = (
          name: string,
          args: object,
          env: Record<string, string | undefined> = {},
        ) =>
          chat("captured-tool", { parent: chatId, name, arguments: args }, env);
        const start = async () => {
          const response = await capture("start_conversation", {
            operation_id: randomUUID(),
            provider: "codex",
            environment_id: environmentId,
            cwd: workspace,
            settings: { model: "fixture-model" },
          });
          expect(response).toMatchObject({
            response: {
              status: "completed",
              child_operation_id: expect.any(String),
            },
          });
          return response.response.child_operation_id as string;
        };
        const child = await start();
        const peer = await start();
        if (enrolled) {
          await enroll(chatId, child);
          await enroll(chatId, peer);
        }
        if (transfers) return await verifyTransfer(child, peer);
        const guidance = scenario.endsWith("guidance");
        const send = (
          operation_id: string,
          conversation_id = child,
          env: Record<string, string | undefined> = {},
        ) =>
          capture(
            "send_conversation_message",
            { operation_id, conversation_id, text: "metered:first" },
            env,
          );
        const approve = async (key: string, target: string) => {
          const pending = await send(key, target);
          expect(pending).toMatchObject({
            error: { code: "policy_approval_required" },
          });
          const id = /Approval ID ([0-9a-f-]+)\./u.exec(
            pending.error.message,
          )?.[1];
          expect(id).toBeTruthy();
          const result = await fetch(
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
          expect(result.status).toBe(200);
          await result.body?.cancel();
        };
        const first = randomUUID();
        const { pending, attest } = estimator(child, peer);
        if (forecasts) {
          expect(await send(first)).toHaveProperty("error");
          await attest("conversation.send");
        }
        if (guidance) await approve(first, child);
        expect(
          await send(
            first,
            child,
            guidance
              ? { CONDUCTOR_FIXTURE_DROP_SUITE_START_REPLY: "1" }
              : { CONDUCTOR_FIXTURE_DROP_SUITE_CHAT_REQUEST: "1" },
          ),
        ).toMatchObject({
          error: { code: "host_unavailable", uncertain: true },
        });
        const accepted = await send(first);
        expect(accepted).toMatchObject({
          response: {
            status: "completed",
            result: { result: { turn_id: expect.any(String) } },
          },
        });
        const turn = accepted.response.result.result.turn_id;
        const control = {
          conversation_id: child,
          expected_turn_id: turn,
          operation_id: randomUUID(),
          text: "more",
        };
        const sweep = () => chat("catalog-captured-sweep", { chatId: child });
        const queue = "queue_conversation_message";
        if (guidance) {
          expect(
            await capture(queue, { ...control, mode: "next_tool_completion" }),
          ).toMatchObject({ response: { status: "completed" } });
          await sweep();
          expect(await readdir(native)).not.toContain("steering.jsonl");
          await writeFile(join(root, "complete-first-tool"), "");
          await sweep();
          await sweep();
        } else {
          if (forecasts) {
            expect(await pending()).toEqual({ requests: [] });
            expect(await capture("steer_conversation", control)).toHaveProperty(
              "error",
            );
            await attest("conversation.steer");
          }
          for (let i = 0; i < 2; i++)
            expect(await capture("steer_conversation", control)).toMatchObject({
              response: { status: "completed" },
            });
        }
        expect(
          (await readFile(join(native, "steering.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        expect(
          await send(randomUUID(), peer, {
            CONDUCTOR_SENTINEL_PROJECT: "other-project",
          }),
        ).toMatchObject({
          error: { code: "conflict" },
        });
        if (forecasts) {
          expect(await send(other, peer)).toHaveProperty("error");
          await estimator(peer, child).attest("conversation.send");
        }
        if (guidance) await approve(other, peer);
        expect(await send(other, peer)).toMatchObject({
          error: { code: "budget_usage_exhausted" },
        });
        expect(await totals()).toMatchObject({ used_tokens: 0 });
        expect(
          await capture(queue, {
            ...control,
            operation_id: randomUUID(),
            mode: "after_turn",
            text:
              !guidance && !forecasts
                ? "metered:provider-resume"
                : "metered:queued",
          }),
        ).toMatchObject({ response: { status: "completed" } });
        await writeFile(join(root, "release-first-turn"), "");
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({
          used_tokens: 35,
          input_tokens: 30,
          output_tokens: 5,
        });
        await sweep();
        if (forecasts) {
          await attest("conversation.queue_dispatch");
          await sweep();
          expect(await pending()).toEqual({ requests: [] });
        }
        expect(
          await send(randomUUID(), child, {
            CONDUCTOR_SENTINEL_TURN_METER_TOKEN: undefined,
            CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE: undefined,
            CONDUCTOR_SENTINEL_TURN_METER_ACTOR: undefined,
          }),
        ).toMatchObject({ error: { code: "configuration" } });
        expect(await chat("suite-tools-revoke", { parent: chatId })).toEqual({
          revoked: true,
        });
        expect(await send(randomUUID())).toMatchObject({
          error: { code: "unauthorized" },
        });
        for (const operation_id of [first, control.operation_id]) {
          expect(
            await capture("inspect_execution_operation", { operation_id }),
          ).toMatchObject({
            response: { operation: { status: "completed", operation_id } },
          });
        }
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({
          used_tokens: 63,
          input_tokens: 53,
          output_tokens: 10,
        });
        if (!guidance && !forecasts) await verifyQueuedContinuations(child);
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(2);
        return;
      }
      if (supervisor && !intervention) {
        const { monitor } = await chat("command-create", {
          key: "meter-monitor",
          title: "Metered monitor",
          instruction: "Inspect the retained report.",
          profile: "work",
          model: "fixture-model",
          permissionMode: "read-only",
          watches: [],
        });
        const tick = await chat("command-tick", { monitorId: monitor.id });
        expect(tick.monitor, JSON.stringify(tick.monitor)).toMatchObject({
          supervisorChatId: expect.any(String),
          evaluations: 1,
        });
        const target = { chatId: tick.monitor.supervisorChatId };
        if (reviewedEvaluation) {
          const pending = await reviews();
          expect(pending).toMatchObject([
            {
              status: "pending",
              request: {
                operation: "supervision.evaluate",
                resource_id: monitor.id,
                context: {
                  revision: 1,
                  generation: 1,
                  evaluations: 1,
                  evaluation_id: expect.any(String),
                  supervisor_conversation_id: expect.any(String),
                  evaluation_prompt_digest: expect.stringMatching(
                    /^sha256:[0-9a-f]{64}$/u,
                  ),
                },
              },
            },
          ]);
          expect(JSON.stringify(pending)).not.toContain(
            "Inspect the retained report.",
          );
          await chat("command-tick", { monitorId: monitor.id });
          expect(await reviews()).toMatchObject([
            { approval_id: pending[0].approval_id, status: "pending" },
          ]);
          expect(await readdir(native)).not.toContain("turns.jsonl");
          expect(await totals()).toMatchObject({ used_tokens: 0 });
          await approveReview(pending[0].approval_id);
          const resumed = await chat("command-tick", { monitorId: monitor.id });
          expect(resumed.monitor).toMatchObject({
            evaluations: 1,
            supervisorChatId: target.chatId,
          });
          expect(
            await readdir(native),
            JSON.stringify(resumed.activity),
          ).toContain("turns.jsonl");
        }
        expect(await chat("meter-restore", target)).toEqual({ pending: 0 });
        expect(await totals(), JSON.stringify(tick.activity)).toMatchObject({
          used_tokens: 28,
        });
        await chat("command-tick", { monitorId: monitor.id });
        expect(await chat("meter-restore", target)).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 28 });
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        return;
      }
      let conversationId: string | undefined;
      for (const key of costs ? [chatId] : [chatId, other]) {
        const created = await chat(paired ? "paired-create" : "chat-create", {
          key,
          ...(paired
            ? { remoteProfile: "work", mode: "chat" }
            : { profile: "work" }),
          model: "fixture-model",
          cwd: workspace,
          permissionMode: "read-only",
        });
        if (key === chatId) conversationId = created.startup?.executionId;
        expect(created).toMatchObject({
          response: { sessionConfirmed: true },
          ...(pinned && { pin: "read-only", ownerPin: "read-only" }),
        });
      }
      const first = { key: randomUUID(), chatId, text: "metered:first" };
      if (intervention) {
        const guidance = scenario.endsWith("guidance") || directSteering;
        const sent = await chat("chat-send", first);
        expect(sent).toHaveProperty("turn");
        const { monitor } = await chat("command-create", {
          key: "queue-monitor",
          title: "Queue monitor",
          profile: "work",
          model: "fixture-model",
          permissionMode: "read-only",
          instruction: "Queue a single follow-up.",
          allowSteering: guidance,
          followUpChatIds: [chatId],
          watches: [],
        });
        const target = { monitorId: monitor.id };
        const tick = await chat("command-tick", target);
        expect(tick.monitor, JSON.stringify(tick.monitor)).toMatchObject({
          evaluations: 1,
          supervisorChatId: expect.any(String),
        });
        if (directSteering || directSend) {
          const tool = directSend ? "command-follow-up" : "command-steer";
          const message = {
            ...target,
            chatId,
            ...(directSteering && { turnId: sent.turn }),
            text: directSend ? "metered:follow-up" : "metered:steer",
          };
          const turns = async () =>
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n");
          if (directSend) {
            await writeFile(join(root, "release-first-turn"), "");
            expect(
              await chat("meter-restore", { chatId, onlyTarget: true }),
            ).toEqual({ pending: 1 });
            expect(await totals()).toMatchObject({ used_tokens: 28 });
          }
          const held = await chat(tool, message);
          expect(held).toMatchObject({
            accepted: false,
            policy: { code: "policy_approval_required" },
          });
          const pending = await reviews();
          expect(pending).toMatchObject([
            {
              approval_id: held.policy.approvalId,
              request: {
                operation: directSend
                  ? "conversation.send"
                  : "conversation.steer",
                resource_id: conversationId,
                context: {
                  followup_kind: "supervision",
                  monitor_id: monitor.id,
                  evaluation_id: expect.any(String),
                  supervisor_turn_id: expect.any(String),
                  ...(directSteering && {
                    turn_id: sent.turn,
                    target_turn_id: sent.turn,
                  }),
                  estimate_tokens: 40,
                  turn_meter_required: true,
                  [directSend
                    ? "followup_text_digest"
                    : "steering_text_digest"]:
                    `sha256:${createHash("sha256").update(message.text).digest("hex")}`,
                },
              },
            },
          ]);
          expect(JSON.stringify(pending)).not.toContain(message.text);
          expect(await turns()).toHaveLength(2);
          expect(await readdir(native)).not.toContain("steering.jsonl");
          await approveReview(held.policy.approvalId);
          const retry = { ...message, retryKey: held.retryKey };
          if (directSend) {
            expect(
              await chat(tool, { ...retry, text: "changed message" }),
            ).toMatchObject({
              error: { code: "conflict" },
            });
            expect(
              await chat(tool, retry, {
                CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE: "39",
              }),
            ).toMatchObject({ error: { code: "authority_changed" } });
            expect(await turns()).toHaveLength(2);
            expect(await totals()).toMatchObject({ used_tokens: 28 });
          }
          const action = await chat(tool, retry);
          expect(action, JSON.stringify(action)).toMatchObject({
            receipt: {
              kind: directSend ? "send" : "steer",
              status: expect.stringMatching(/^(accepted|completed)$/u),
              conversationId,
            },
          });
          expect((await chat(tool, message)).id).toBe(action.id);
          if (directSend) {
            const deliveries = await turns();
            expect(deliveries).toHaveLength(3);
            expect(
              deliveries.filter((row) => row.includes(message.text)),
            ).toHaveLength(1);
          } else {
            expect(
              (await readFile(join(native, "steering.jsonl"), "utf8"))
                .trim()
                .split("\n"),
            ).toHaveLength(1);
            expect(await totals()).toMatchObject({ used_tokens: 0 });
            await writeFile(join(root, "release-first-turn"), "");
          }
          expect(
            await chat("meter-restore", { chatId, onlyTarget: true }),
          ).toEqual({ pending: 1 });
          expect(await totals()).toMatchObject({
            used_tokens: directSend ? 56 : 35,
          });
          await writeFile(join(root, "release-supervision-turn"), "");
          expect(
            await chat("meter-restore", {
              chatId: tick.monitor.supervisorChatId,
            }),
          ).toEqual({ pending: 0 });
          expect(await totals()).toMatchObject({
            used_tokens: directSend ? 84 : 63,
          });
          return;
        }
        const request = {
          ...target,
          chatId,
          turnId: sent.turn,
          text: "metered:follow-up",
          mode: guidance ? "next_tool_completion" : "after_turn",
        };
        const action = await chat("command-queue", request);
        expect(action, JSON.stringify(action)).toHaveProperty("receipt");
        expect((await chat("command-queue", request)).id).toBe(action.id);
        await writeFile(
          join(root, guidance ? "complete-first-tool" : "release-first-turn"),
          "",
        );
        // The supervisor remains active until the target has settled.
        const settleTarget = () =>
          chat("meter-restore", { chatId, onlyTarget: true });
        if (!guidance) expect(await settleTarget()).toEqual({ pending: 1 });
        await chat("catalog-sweep", { chatId });
        expect(await totals()).toMatchObject({
          used_tokens: guidance ? 0 : 28,
        });
        const db = join(root, "sentinel.sqlite3");
        await execute(sentinelPython, [
          "-c",
          `
from importlib.resources import files
import json, sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
rule=json.loads(files("sentinel").joinpath("examples","supervised-queue-review.json").read_text())
rule["scope"]["id"]="fixture-project"
draft=s.save_draft(rule)
s.publish(rule["id"],expected_generation=draft["draft_generation"])
`,
          db,
        ]);
        await chat("command-tick", target);
        const pending = await reviews();
        expect(pending).toMatchObject([
          {
            status: "pending",
            request: {
              operation: "conversation.queue_dispatch",
              context: {
                followup_kind: "supervision",
                turn_meter_required: true,
                estimate_tokens: 40,
                monitor_id: monitor.id,
                target_turn_id: sent.turn,
                queue_revision: 1,
              },
            },
          },
        ]);
        expect(JSON.stringify(pending)).not.toContain(request.text);
        if (guidance)
          expect(await readdir(native)).not.toContain("steering.jsonl");
        expect(await totals()).toMatchObject({
          used_tokens: guidance ? 0 : 28,
        });
        await approveReview(pending[0].approval_id);
        // A pending review is rechecked on the next scheduled poll.
        await new Promise((resolve) => setTimeout(resolve, 10100));
        const released = await chat("command-tick", target);
        if (guidance) {
          expect(
            (await readFile(join(native, "steering.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(1);
          await writeFile(join(root, "release-first-turn"), "");
        }
        expect(await settleTarget()).toEqual({ pending: 1 });
        expect(
          await totals(),
          JSON.stringify([released.monitor, released.activity]),
        ).toMatchObject({ used_tokens: guidance ? 35 : 56 });
        await chat("command-tick", target);
        expect(await totals()).toMatchObject({
          used_tokens: guidance ? 35 : 56,
        });
        await writeFile(join(root, "release-supervision-turn"), "");
        expect(
          await chat("meter-restore", {
            chatId: tick.monitor.supervisorChatId,
          }),
        ).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({
          used_tokens: guidance ? 63 : 84,
        });
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(guidance ? 2 : 3);
        return;
      }
      if (scenario.endsWith("supervised deliveries")) {
        const deliver = (args: object) => chat("supervised-delivery", args);
        expect(await deliver(first)).toMatchObject({
          error: { code: "turn_payer_unavailable" },
        });
        await enroll(chatId);
        const accepted = await deliver(first);
        expect(accepted, JSON.stringify(accepted)).toMatchObject({
          status: "completed",
          operation: first.key,
          turn: expect.any(String),
        });
        expect(await deliver(first)).toEqual(accepted);
        const steer = {
          chatId,
          key: randomUUID(),
          tool: "steer_conversation",
          text: "metered:steer",
          arguments: {
            expected_turn_id: accepted.turn,
            expected_model: "fixture-model",
          },
        };
        const steered = await deliver(steer);
        expect(steered, JSON.stringify(steered)).toMatchObject({
          status: "completed",
          operation: steer.key,
        });
        expect(await deliver(steer)).toEqual(steered);
        expect(await deliver({ ...steer, key: randomUUID() })).toMatchObject({
          error: { code: "budget_usage_exhausted" },
        });
        const scope = "b".repeat(64);
        const next = { ...first, key: randomUUID(), text: "metered:second" };
        if (!conversationId) throw new Error("Missing supervised conversation");
        const policy = new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        });
        const decision = await policy.authorize({
          operation: "conversation.queue",
          operationKey: next.key,
          scope,
          route: "supervised-chat",
          target: conversationId,
          intentDigest: hash(next),
          context: { queue_mode: "after_turn" },
        });
        const grant =
          decision && (await policy.inspectConversationQueueGrant(decision));
        if (!grant) throw new Error("Missing supervised queue grant");
        const queue = {
          ...next,
          tool: "queue_conversation_message",
          arguments: {
            expected_turn_id: accepted.turn,
            mode: "after_turn",
            admission_scope: scope,
            queue_policy: {
              ...grant,
              require_quota: false,
            },
          },
        };
        const queued = await deliver(queue);
        expect(queued, JSON.stringify(queued)).toMatchObject({
          status: "completed",
          attempt: expect.any(String),
        });
        expect(await deliver(queue)).toEqual(queued);
        await writeFile(join(root, "release-first-turn"), "");
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        await chat("catalog-sweep", { chatId });
        expect(await totals()).toMatchObject({ used_tokens: 35 });
        const release = {
          chatId,
          key: randomUUID(),
          tool: "dispatch_conversation_queue",
          arguments: {
            queue_id: queued.attempt,
            expected_revision: 1,
            admission_scope: scope,
            policy_decision_id: randomUUID(),
          },
        };
        expect(
          await chat("supervised-delivery", release, {
            CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE: "1",
          }),
        ).toMatchObject({ error: { code: "turn_budget_unavailable" } });
        for (const change of [
          { expected_revision: 2 },
          { admission_scope: "c".repeat(64) },
        ]) {
          expect(
            await deliver({
              ...release,
              arguments: { ...release.arguments, ...change },
            }),
          ).toHaveProperty("error");
        }
        expect(await totals()).toMatchObject({ used_tokens: 35 });
        const released = await deliver(release);
        expect(released, JSON.stringify(released)).toMatchObject({
          status: "completed",
          operation: release.key,
        });
        expect(await deliver(release)).toEqual(released);
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 63 });
        expect(await deliver({ ...next, key: randomUUID() })).toMatchObject({
          error: { code: "budget_usage_exhausted" },
        });
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 63 });
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(2);
        return;
      }
      if (enrolled) {
        expect(await chat("chat-send", first)).toMatchObject({
          error: { code: "turn_payer_unavailable" },
        });
        await enroll(chatId);
        if (transfers) {
          await enroll(other);
          return await verifyTransfer();
        }
        if (forecasts) {
          await enroll(other);
          const { pending, attest } = estimator();
          expect(await chat("chat-send", first)).toHaveProperty("error");
          await attest("conversation.send", true);
          expect(await chat("chat-send", first)).toHaveProperty("error");
          expect(await readdir(native)).not.toContain("turns.jsonl");
          await attest("conversation.send");
          expect(await chat("chat-send", first)).toMatchObject({
            turn: expect.any(String),
          });
          expect(await pending()).toEqual({ requests: [] });
          const steer = {
            chatId,
            key: randomUUID(),
            text: "metered:steer",
            followupMode: "steer",
          };
          expect(await chat("chat-send", steer)).toHaveProperty("error");
          await attest("conversation.steer");
          expect(await chat("chat-send", steer)).toMatchObject({
            turn: expect.any(String),
          });
          expect(await pending()).toEqual({ requests: [] });
          const queue = {
            chatId,
            key: randomUUID(),
            text: "metered:queued",
            followupMode: "queue",
          };
          expect(await chat("chat-send", queue)).toMatchObject({
            queue: { messages: [{ text: queue.text }] },
          });
          await writeFile(join(root, "release-first-turn"), "");
          expect(await chat("meter-restore", { chatId })).toEqual({
            pending: 0,
          });
          expect(await totals()).toMatchObject({ used_tokens: 35 });
          await chat("catalog-sweep", { chatId });
          await attest("conversation.queue_dispatch");
          await chat("catalog-sweep", { chatId });
          expect(await chat("meter-restore", { chatId })).toEqual({
            pending: 0,
          });
          expect(await totals()).toMatchObject({ used_tokens: 63 });
          expect(await pending()).toEqual({ requests: [] });
          return;
        }
        if (!costs) {
          await enroll(other);
          const rejected = { ...first, key: randomUUID() };
          expect(
            await chat("chat-send", rejected, {
              CONDUCTOR_FIXTURE_REDUCE_CHAT_BUDGET: "1",
            }),
          ).toMatchObject({ error: { code: "turn_budget_changed" } });
          expect(await chat("meter-restore", { chatId })).toEqual({
            pending: 0,
          });
          expect(await totals()).toMatchObject({ used_tokens: 0 });
          await execute(sentinelPython, [
            "-c",
            "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).set_daily_token_budget('fixture-project',80)",
            join(root, "sentinel.sqlite3"),
          ]);
          expect(await chat("chat-send", rejected)).toMatchObject({
            error: { code: "turn_budget_changed" },
          });
        }
        for (const env of [
          {
            CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED: undefined,
            [ownerConfig]: undefined,
          },
          { [ownerConfig]: undefined },
        ])
          expect(await chat("chat-send", first, env)).toMatchObject({
            error: { code: "configuration" },
          });
        expect(await readdir(native)).not.toContain("turns.jsonl");
      }
      if (scenario.endsWith("missing usage baseline")) {
        expect(await chat("chat-send", first)).toMatchObject({
          turn: expect.any(String),
        });
        await writeFile(join(root, "release-first-turn"), "");
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 28 });
        const drift = join(native, "unknown-history-head");
        await writeFile(drift, "");
        const next = { ...first, key: randomUUID(), text: "metered:second" };
        const refused = await chat("chat-send", next);
        expect(refused).toMatchObject({
          error: { code: "usage_baseline_unavailable" },
        });
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 28 });
        await rm(drift);
        expect(
          await chat("chat-send", { ...next, key: randomUUID() }),
        ).toMatchObject({ turn: expect.any(String) });
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 56 });
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(2);
        return;
      }
      if (scenario.endsWith("provider continuations")) {
        const rejected = scenario.endsWith("rejected provider continuations");
        if (rejected)
          await writeFile(
            join(native, "reject-last-continuation"),
            "usageLimitExceeded",
          );
        const prompt = {
          ...first,
          key: randomUUID(),
          text: "metered:provider-resume",
        };
        expect(await chat("chat-send", prompt)).toMatchObject({
          turn: expect.any(String),
        });
        await writeFile(join(root, "release-first-turn"), "");
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 28 });
        const scan = { chatId, continuations: true };
        expect(
          await chat("meter-restore", { ...scan, changeUsage: true }),
        ).toEqual({ pending: 0, usageChanged: true });
        expect(await totals()).toMatchObject({ used_tokens: 28 });
        for (let i = 0; i < 2; i++) {
          expect(
            await chat("meter-restore", { ...scan, retryNow: true }),
          ).toEqual({ pending: 0 });
          expect(await totals()).toMatchObject({
            used_tokens: 84,
            input_tokens: 69,
            output_tokens: 15,
          });
        }
        const refusals = await turnRejections(sentinel, null);
        if (rejected) {
          expect(refusals).toMatchObject([
            {
              kind: "conversation_external_turn_settled",
              payload: {
                status: "failed",
                external_index: 2,
                provider_rejection: "provider_quota_exhausted",
                input_tokens: 23,
                output_tokens: 5,
              },
            },
          ]);
          await rm(join(native, "quota-rejected"));
        } else expect(refusals).toEqual([]);
        expect(
          await chat("chat-send", { ...first, key: randomUUID() }),
        ).toMatchObject({
          error: { code: "budget_usage_exhausted" },
        });
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        return;
      }
      const second = {
        key: randomUUID(),
        chatId: other,
        text: "metered:second",
      };
      if (costs) {
        const approve = async (pending: Awaited<ReturnType<typeof chat>>) => {
          expect(pending).toMatchObject({
            error: { code: "policy_approval_required" },
          });
          const approval = pending.recovery.sentinel.approval.id;
          const result = await fetch(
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
          expect(result.status).toBe(200);
          await result.body?.cancel();
        };
        await writeFile(join(root, "release-first-turn"), "");
        await approve(await chat("chat-send", first));
        expect(
          await chat("chat-send", first, {
            ...(paired
              ? {
                  CONDUCTOR_FIXTURE_DROP_CHAT_COMPANION_REPLY: "1",
                  CONDUCTOR_FIXTURE_PROBE_CHAT_METER: "1",
                }
              : { CONDUCTOR_FIXTURE_DROP_SUITE_START_REPLY: "1" }),
          }),
        ).toMatchObject({ error: { uncertain: true } });
        expect(await chat("chat-send", first)).not.toHaveProperty("error");
        if (paired) {
          expect(await totals()).toMatchObject({ used_tokens: 0 });
          expect(await chat("paired-restart", { chatId })).toEqual({
            replaced: true,
          });
        }
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 28 });
        const recap = { key: randomUUID(), chatId, command: "/recap" };
        await approve(await chat("chat-command", recap));
        expect(await chat("chat-command", recap)).toMatchObject({
          error: { code: "budget_usage_exhausted" },
        });
        const nativeTurn = JSON.parse(
          (await readFile(join(native, "turns.jsonl"), "utf8")).trim(),
        );
        const threads = JSON.parse(
          await readFile(join(native, "fixture-threads.json"), "utf8"),
        );
        const bill = async () => {
          const charge = await fetch(
            `${sentinel.url}/v1/conversation-turn-spend/cost`,
            {
              method: "POST",
              headers: {
                authorization: `Bearer ${sentinel.meter}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({
                schema_version: 1,
                receipt_id: "chat-charge",
                amount: "0.04",
                currency: "USD",
                native_thread_id: nativeTurn.threadId,
                native_turn_id: threads[nativeTurn.threadId].turns[0].id,
              }),
            },
          );
          expect(charge.status).toBe(200);
          return charge.json();
        };
        const paid = await bill();
        expect(await bill()).toEqual(paid);
        expect(await chat("chat-command", recap)).not.toHaveProperty("error");
        expect(await chat("chat-command", recap)).not.toHaveProperty("error");
        expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
        expect(await totals()).toMatchObject({ used_tokens: 56 });
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(2);
        return;
      }
      expect(
        await chat("chat-send", first, {
          CONDUCTOR_SENTINEL_TURN_METER_TOKEN: sentinel.client,
        }),
      ).toMatchObject({ error: { code: "policy_unavailable" } });
      expect(await readdir(native)).not.toContain("turns.jsonl");
      expect(
        await chat("chat-send", first, {
          CONDUCTOR_FIXTURE_DROP_SUITE_CHAT_REQUEST: "1",
        }),
      ).toMatchObject({ error: { uncertain: true } });
      const firstResult = await chat("chat-send", first);
      expect(firstResult).toMatchObject({ turn: expect.any(String) });
      const steer = {
        chatId,
        key: randomUUID(),
        text: "more",
        followupMode: "steer",
      };
      const probe = paired ? { CONDUCTOR_FIXTURE_PROBE_CHAT_METER: "1" } : {};
      if (scenario.endsWith("tool completion guidance")) {
        const guidance = {
          chatId,
          key: steer.key,
          text: steer.text,
          expectedTurnId: firstResult.turn,
          queueMode: "next_tool_completion",
        };
        expect(await chat("chat-queue", guidance)).toMatchObject({
          queue: { messages: [{ text: steer.text }] },
        });
        await chat("catalog-sweep", { chatId });
        expect(await readdir(native)).not.toContain("steering.jsonl");
        await writeFile(join(root, "complete-first-tool"), "");
        await chat("catalog-sweep", { chatId }, probe);
        await chat("catalog-sweep", { chatId });
        expect(
          (await readFile(join(native, "steering.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
      } else {
        const guarded = {
          ...probe,
          CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "60",
        };
        expect(await chat("chat-send", steer, guarded)).toMatchObject({
          turn: firstResult.turn,
        });
        expect(await chat("chat-send", steer)).toMatchObject({
          turn: firstResult.turn,
        });
      }
      expect(await chat("chat-send", second)).toMatchObject({
        error: { code: "budget_usage_exhausted" },
      });
      expect(await totals()).toMatchObject({ used_tokens: 0 });
      const autoQueue =
        enrolled && scenario.endsWith("steering and queued turns");
      const queue = {
        chatId,
        key: randomUUID(),
        text: autoQueue ? "metered:provider-resume" : "metered:queued",
        followupMode: "queue",
      };
      expect(await chat("chat-send", queue)).toMatchObject({
        queue: { messages: [{ text: queue.text }] },
      });
      await writeFile(join(root, "release-first-turn"), "");
      expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
      expect(await totals()).toMatchObject({
        used_tokens: 35,
        input_tokens: 30,
        output_tokens: 5,
      });
      await chat("catalog-sweep", { chatId }, probe);
      expect(await chat("meter-restore", { chatId })).toEqual({ pending: 0 });
      expect(await totals()).toMatchObject({
        used_tokens: 63,
        input_tokens: 53,
        output_tokens: 10,
      });
      if (autoQueue) await verifyQueuedContinuations();
      expect(await chat("chat-send", second)).toMatchObject({
        error: { code: "budget_usage_exhausted" },
      });
      expect(
        await chat(
          "chat-send",
          { ...first, key: randomUUID() },
          {
            CONDUCTOR_SENTINEL_TURN_METER_TOKEN: undefined,
            CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE: undefined,
            CONDUCTOR_SENTINEL_TURN_METER_ACTOR: undefined,
          },
        ),
      ).toMatchObject({ error: { code: "configuration" } });
      expect(
        (await readFile(join(native, "turns.jsonl"), "utf8"))
          .trim()
          .split("\n"),
      ).toHaveLength(2);
      expect(
        (await readFile(join(native, "steering.jsonl"), "utf8"))
          .trim()
          .split("\n"),
      ).toHaveLength(1);
    } finally {
      try {
        await writeFile(join(root, "release-first-turn"), "");
        if (intervention)
          await writeFile(join(root, "release-supervision-turn"), "");
        await chat(paired ? "paired-cleanup" : "cleanup");
      } finally {
        lines.close();
        fixture.stdin.end();
        await exited;
        await sentinel.close();
        await rm(root, { recursive: true, force: true });
      }
    }
  },
);
