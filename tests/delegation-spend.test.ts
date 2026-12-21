import { execFile, execFileSync, spawn, spawnSync } from "node:child_process";
import {
  mkdtemp,
  readFile,
  realpath,
  unlink,
  writeFile,
} from "node:fs/promises";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, test, vi } from "vitest";
import {
  type EstimateSubject,
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  ManagerHost,
  ManagerHostError,
} from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { openLocalConversationService } from "../packages/orchestration/conversation/dist/local.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import { openLocalDelegationService } from "../packages/orchestration/delegation/dist/commands.js";
import {
  cleanIntegrationFixture,
  sentinelPython as fixtureSentinelPython,
  requireDecisionId,
  startSentinel,
  turnRejections,
} from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const codex = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
const nativeCodex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;
const carrierPython = process.env.CONDUCTOR_CARRIER_FIXTURE_PYTHON;

function fixture(
  interpreter: string,
  name: string,
  args: string[],
  env = process.env,
) {
  const child = spawn(
    interpreter,
    [fileURLToPath(new URL(`./fixtures/${name}.py`, import.meta.url)), ...args],
    { env, stdio: ["pipe", "pipe", "inherit"] },
  );
  const done = new Promise((resolve) => child.once("close", resolve));
  const lines = createInterface({ input: child.stdout });
  return {
    async output() {
      const line = await lines[Symbol.asyncIterator]().next();
      if (line.done) throw new Error(`The ${name} fixture stopped early.`);
      return line.value;
    },
    async close() {
      lines.close();
      child.stdin.end();
      await done;
    },
  };
}

test
  .skipIf(
    !python ||
      !suite ||
      !codex ||
      !carrierPython ||
      !fixtureSentinelPython ||
      (process.platform === "win32" && !process.env.CM_TEST_COMMAND_LAUNCHER),
  )
  .each([
    "initial turns",
    ...(process.env.CONDUCTOR_NATIVE_OPENCODE_BINARY
      ? ([
          "funded OpenRouter",
          "funded OpenRouter invoice",
          "funded OpenRouter restricted question",
          "funded OpenRouter low credits",
          "funded OpenRouter depleted credits",
          "funded OpenRouter completion floor",
          "funded OpenRouter first refusal",
          "funded OpenRouter first workflow wait",
          "funded OpenRouter shared workflow wait",
          "funded OpenRouter pool floor",
          "funded OpenRouter follow-up workflow wait",
          "funded OpenRouter first depleted key",
          "funded OpenRouter first unavailable key",
          "funded OpenRouter follow-up unavailable credits",
          "funded OpenRouter first depleted credits",
          "funded OpenRouter follow-up depleted credits",
          "funded OpenRouter queued depleted key",
          "funded OpenRouter queued workflow wait",
          "funded OpenRouter provider refusal",
          "funded OpenRouter provider rate limit",
          "funded OpenRouter provider follow-up",
          "funded OpenRouter second refusal",
          "funded OpenRouter follow-up",
          "funded OpenRouter credit follow-up",
          "funded OpenRouter direct queue",
          "funded OpenRouter steering",
          "funded OpenRouter steering initial prompt",
          "funded OpenRouter steering during review",
          "funded OpenRouter command review",
          "funded OpenRouter command init",
          "funded OpenRouter command compact",
          "funded OpenRouter follow-up refusal",
          "funded OpenRouter queued peer",
          "funded OpenRouter queued refusal",
          "funded OpenRouter queued wait",
          "funded OpenRouter exhausted",
          "funded OpenRouter missing usage",
          "funded OpenRouter key rotation",
          "funded OpenRouter mixed group",
        ] as const)
      : []),
    "provider continuations",
    "rejected provider continuations",
    "requested limit",
    "reviewed recovery",
    "reviewed replacement",
    "reviewed cost recovery",
    "reviewed cost replacement",
    "unsettled member",
    "funding gates",
    "disabled background agents",
    "disabled goals",
    ...(nativeCodex
      ? [
          "native agent refusal" as const,
          "native assignment steering" as const,
          "native unanswered assignment" as const,
          "native assignment tool queue" as const,
          "native assignment MCP queue" as const,
          "native assignment MCP forecasts" as const,
        ]
      : []),
    "native payer fence",
    "peer follow-ups",
    "classified follow-ups",
    "peer limits",
    "initial costs",
    "group costs",
    "group amendments",
    "project costs at handoff",
    "initial forecasts",
    "stale replacement",
    "replacement funding lineage",
    "revoked handoff",
    "classified handoff",
    "lost reservation reply",
    "delayed reservation",
    "follow-up forecasts",
    "steering forecasts",
    "queued assignment steering",
    "unanswered assignment",
  ] as const)(
  "funds only affordable native delegation %s and recovers exact token settlement",
  async (variant) => {
    const sentinelPython = fixtureSentinelPython;
    if (!python || !suite || !codex || !carrierPython || !sentinelPython)
      throw new Error("Configure the delegation owner fixtures.");
    // Leave room for the owner's Unix socket under macOS's per-user temporary directory.
    const root = await realpath(await mkdtemp(join(tmpdir(), "ds-")));
    const captured = variant.startsWith("funded OpenRouter");
    const capturedInvoice = variant === "funded OpenRouter invoice";
    const unavailableQuota = variant.includes(" unavailable ");
    const workflowWait = variant.endsWith(" workflow wait");
    const failedFollowupProbe =
      variant === "funded OpenRouter follow-up workflow wait" ||
      variant === "funded OpenRouter follow-up depleted credits" ||
      variant === "funded OpenRouter follow-up unavailable credits";
    const deniedFollowup =
      variant === "funded OpenRouter follow-up refusal" || failedFollowupProbe;
    const refusedFollowup = variant === "funded OpenRouter provider follow-up";
    const capturedCommand = variant.startsWith("funded OpenRouter command ");
    const capturedSteering = variant.startsWith("funded OpenRouter steering");
    const initialSteering =
      variant === "funded OpenRouter steering initial prompt";
    const directQueue = variant === "funded OpenRouter direct queue";
    const creditFollowup =
      directQueue ||
      capturedSteering ||
      capturedCommand ||
      refusedFollowup ||
      deniedFollowup ||
      variant === "funded OpenRouter credit follow-up";
    const capturedFollowup =
      creditFollowup || variant === "funded OpenRouter follow-up";
    const lowCredits = variant === "funded OpenRouter low credits";
    const automatic = variant.endsWith("provider continuations");
    const rejected = variant === "rejected provider continuations";
    const groupCosts = variant === "group costs";
    const groupAmendments = variant === "group amendments";
    const unsettled = variant === "unsettled member";
    const reviewedCost =
      variant === "reviewed cost recovery" ||
      variant === "reviewed cost replacement";
    const reviewedReplacement =
      variant === "reviewed replacement" ||
      variant === "reviewed cost replacement";
    const reviewedRecovery =
      variant === "reviewed recovery" || reviewedReplacement;
    const requestedLimit = variant === "requested limit";
    const projectCosts = variant === "project costs at handoff";
    const followupForecasts = variant === "follow-up forecasts";
    const peerLimits = variant === "peer limits";
    const capturedQueue = variant.startsWith("funded OpenRouter queued ");
    const firstRefusal = variant === "funded OpenRouter first refusal";
    const sharedWait = variant === "funded OpenRouter shared workflow wait";
    const poolFloor = variant === "funded OpenRouter pool floor";
    const failedInitialProbe =
      sharedWait ||
      variant === "funded OpenRouter first workflow wait" ||
      variant.startsWith("funded OpenRouter first depleted ") ||
      variant === "funded OpenRouter first unavailable key";
    const completionFloor = variant === "funded OpenRouter completion floor";
    const depleted =
      variant === "funded OpenRouter depleted credits" ||
      completionFloor ||
      poolFloor;
    const checkCredits =
      lowCredits ||
      depleted ||
      firstRefusal ||
      variant === "funded OpenRouter first depleted credits" ||
      creditFollowup ||
      capturedQueue;
    const followups =
      peerLimits ||
      variant === "peer follow-ups" ||
      variant === "classified follow-ups" ||
      groupCosts ||
      groupAmendments ||
      projectCosts ||
      followupForecasts;
    const fundingGates = variant === "funding gates";
    const nativeRefusal = variant === "native agent refusal";
    const nativeForecasts = variant === "native assignment MCP forecasts";
    const nativeMcp =
      variant === "native assignment MCP queue" || nativeForecasts;
    const nativeTool = variant === "native assignment tool queue" || nativeMcp;
    const nativeQuestion = variant === "native unanswered assignment";
    const nativePrompt =
      variant === "native assignment steering" || nativeTool || nativeQuestion;
    const liveCodex = nativeRefusal || nativePrompt;
    const noGoals = variant === "disabled goals" || liveCodex;
    const noAgents = variant === "disabled background agents" || noGoals;
    const nativePayerFence = variant === "native payer fence";
    const initialCosts = variant === "initial costs";
    const initialForecasts = variant === "initial forecasts";
    const lineage = variant === "replacement funding lineage";
    const staleReplacement = variant === "stale replacement";
    const classified =
      variant === "classified handoff" || variant === "classified follow-ups";
    const revokedHandoff =
      variant === "revoked handoff" || variant === "classified handoff";
    const delayedReservation = variant === "delayed reservation";
    const interruptedReservation =
      variant === "lost reservation reply" || delayedReservation;
    const replacementRecovery =
      lineage || staleReplacement || revokedHandoff || interruptedReservation;
    const queuedPrompt = variant === "queued assignment steering";
    const unanswered = variant === "unanswered assignment" || nativeQuestion;
    const steeringForecasts = variant === "steering forecasts";
    const forecasts =
      initialForecasts ||
      followupForecasts ||
      steeringForecasts ||
      nativeForecasts;
    const windowStart = Date.now();
    const advanceWindow = join(root, "advance-provider-window");
    const cleanup: (() => void | Promise<void>)[] = [];
    try {
      const sentinel = await startSentinel(
        root,
        followups || capturedQueue || capturedSteering || nativePrompt
          ? 180
          : steeringForecasts
            ? 108
            : 90,
        {
          ...(followups ||
          capturedQueue ||
          directQueue ||
          queuedPrompt ||
          nativeTool
            ? {
                conversationQueue: {
                  limit: 2,
                  // Keep guidance queued through peer retries or the native
                  // forecast review, price correction and owner restart.
                  timeout:
                    followups || capturedQueue || nativeForecasts ? 240 : 60,
                },
              }
            : {}),
          ...(capturedInvoice ||
          initialCosts ||
          projectCosts ||
          replacementRecovery
            ? { dailyCostLimit: "0.10" }
            : {}),
          ...(groupCosts || groupAmendments || reviewedCost || forecasts
            ? { dailyCostLimit: steeringForecasts ? "0.12" : "0.50" }
            : {}),
          ...(forecasts ? { estimateAgeSeconds: 30 } : {}),
          ...((peerLimits ||
            fundingGates ||
            forecasts ||
            groupAmendments ||
            reviewedRecovery ||
            reviewedCost) && {
            clock: {
              before: new Date(windowStart).toISOString(),
              after: new Date(windowStart + 61_000).toISOString(),
              marker: advanceWindow,
            },
          }),
        },
      );
      cleanup.unshift(sentinel.close);
      const carrierToken = join(root, "carrier-client-token");
      if (peerLimits)
        await writeFile(carrierToken, sentinel.client, { mode: 0o600 });
      const carrier = fixture(carrierPython, "carrier-incident-host", [root], {
        ...process.env,
        ...(peerLimits && {
          CARRIER_SENTINEL_URL: sentinel.url,
          CARRIER_SENTINEL_PROJECT: "fixture-project",
          CARRIER_SENTINEL_ACTOR: "fixture-actor",
          CARRIER_SENTINEL_OWNER: "fixture-carrier",
          CARRIER_SENTINEL_TOKEN_FILE: carrierToken,
          CARRIER_SENTINEL_READ_ACCESS: "1",
          CARRIER_SENTINEL_PEER_REGISTRY: join(
            root,
            "orchestration",
            "execution-associations.sqlite3",
          ),
        }),
        ...(process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE
          ? { PYTHONPATH: process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE }
          : {}),
      });
      cleanup.unshift(carrier.close);
      let owner: ReturnType<typeof fixture> | undefined;
      let relay: Server | undefined;
      let resumeSpendSweep: (() => void) | undefined;
      let service:
        | Awaited<ReturnType<typeof openLocalDelegationService>>
        | undefined;
      let conversations:
        | Awaited<ReturnType<typeof openLocalConversationService>>
        | undefined;
      const releaseInitial = () =>
        writeFile(join(root, "release-delegated-turns"), "");
      cleanup.unshift(
        () => resumeSpendSweep?.(),
        () => {
          vi.unstubAllEnvs();
        },
        releaseInitial,
        () => conversations?.close(),
        () => service?.close(),
        () => owner?.close(),
        async () => {
          const server = relay;
          if (server)
            await new Promise<void>((resolve) => server.close(() => resolve()));
        },
      );
      const url = await carrier.output();
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from pathlib import Path
from sentinel import Sentinel

db = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
project = "fixture-project"
if sys.argv[3] in ("reviewed-recovery", "reviewed-cost"):
    import json
    from importlib.resources import files
    target = json.loads(files("sentinel").joinpath("examples", "delegation-replacement-target.json").read_text())
    target["scope"]["id"] = project
    draft = db.save_draft(target)
    db.publish(target["id"], expected_generation=draft["draft_generation"])
if sys.argv[5] == "credits":
    from importlib.resources import files
    import json
    for sample in ("delegation-openrouter-credits", "delegation-completion-credits"):
        threshold = json.loads(files("sentinel").joinpath("examples", sample + ".json").read_text())
        threshold["scope"]["id"] = project
        if sys.argv[6] == "deny-first" and sample == "delegation-completion-credits":
            threshold["rules"][0]["when"]["not"]["value"] = 4000000
            threshold["rules"][1]["when"]["value"] = 4000000
        draft = db.save_draft(threshold)
        db.publish(threshold["id"], expected_generation=draft["draft_generation"])
db.set_delegation_capacity(project, project_active=4, group_active=4, members=4, attempts=8, reason="Bound child assignment attempts")
price = (dict(turn_cost="0.04", group_cost="0.25", currency="USD") if sys.argv[3] in ("group-cost", "group-amendments", "reviewed-cost") else {})
if sys.argv[4] == "router-invoice":
    price = dict(turn_cost="0.04", group_cost="0.06", currency="USD")
if sys.argv[3] in ("project-cost", "stale-replacement"):
    price = dict(turn_cost="0.04", currency="USD")
if sys.argv[3] in ("forecast", "steering-forecast"):
    price = dict(turn_cost="0.04", currency="USD", estimate_source="plan")
db.set_delegation_spend(project, group_tokens=int(sys.argv[2]), turn_tokens=20 if sys.argv[3] == "unsettled" else 40, meter_actor="fixture-meter", reason="Set the exact group allowance", **price)
if sys.argv[3] == "cost":
    db.set_usage_admission(project, "cost", "require_estimate")
operations = ["delegation.assign_group", "delegation.assign"]
if sys.argv[3] == "unanswered":
    import json
    from importlib.resources import files
    for action in ("assign", "reassign"):
        limit = json.loads(files("sentinel").joinpath("examples/conversation-request-wait.json").read_text())
        limit.update(id="worker-wait-" + action, operation="delegation." + action)
        limit["scope"]["id"] = project
        draft = db.save_draft(limit)
        db.publish(limit["id"], expected_generation=draft["draft_generation"])
    operations.append("delegation.cancel")
if sys.argv[3] in ("queued-prompt", "requested-limit", "reviewed-recovery", "reviewed-cost", "no-agents", "captured"):
    operations.append("delegation.read_group_usage")
if sys.argv[3] in ("forecast", "stale-replacement", "reviewed-recovery", "reviewed-cost"):
    operations.append("delegation.cancel")
if sys.argv[3] in ("steering-forecast", "captured"):
    operations.append("conversation.send")
if sys.argv[4] == "carrier-peers":
    operations.extend(("carrier.message.send", "carrier.message.read_inbox",
                       "carrier.message.read_pending", "carrier.message.ack"))
if sys.argv[2] == "140":
    operations.extend(("delegation.peer_message", "conversation.queue_dispatch"))
if sys.argv[3] in ("group-amendments", "reviewed-recovery", "reviewed-cost", "unsettled"):
    operations.append("budget.adjust")
    db.require_reviewed_budget_changes(project, required=True, reason="Review live group allowances")
fixture_policies = {
    "delegation.cancel": "delegation-cancel",
    "conversation.send": "conversation-send-model",
    "conversation.queue_dispatch": "conversation-queue-dispatch-quota",
}
for operation in operations:
    policy_id = fixture_policies.get(operation, operation)
    generation = db.get_policy(policy_id)["draft_generation"] if operation in fixture_policies else 0
    condition = {"field": "resource_id", "op": "exists"}
    if operation == "conversation.queue_dispatch":
        condition = {"field": "context.delegation_funded", "op": "eq", "value": True}
    elif operation == "conversation.send":
        condition = {"field": "context.conversation_turn_basis.delegation", "op": "exists"}
    if sys.argv[5] == "credits" and operation in ("conversation.send", "conversation.queue_dispatch"):
        condition = {"all": [condition, {"field": "context.delegation_capture_quota.account_remaining_microusd",
                                         "op": "gte", "value": 1000000}]}
    review = (operation == "delegation.assign_group" and sys.argv[3] == "requested-limit") or operation == "budget.adjust" or operation.startswith("carrier.message.")
    if operation == "carrier.message.send":
        condition = {"field": "context.task_peer", "op": "exists"}
    elif operation.startswith("carrier.message."):
        condition = {"field": "context.owner", "op": "eq", "value": "fixture-carrier"}
    elif operation == "budget.adjust":
        condition = {"field": "context.target_kind", "op": "eq", "value": "delegation_group"}
    elif review:
        condition = {"field": "context.delegation_group_spending_limit.tokens", "op": "exists"}
    document = {
        "schema_version": 1, "id": policy_id, "operation": operation,
        "scope": {"type": "project", "id": project},
        "rules": [{"id": "fixture", "effect": "REQUIRE_APPROVAL" if review else "ALLOW",
                  **({"independent_reviewer": True} if review else {}), "reason": "Qualify grouped spend",
                  "when": condition}],
    }
    draft = db.save_draft(document, expected_generation=generation)
    db.publish(policy_id, expected_generation=draft["draft_generation"])
      `,
        root,
        capturedSteering
          ? "130"
          : followups || capturedQueue
            ? "140"
            : steeringForecasts || queuedPrompt || requestedLimit || unsettled
              ? "108"
              : "70",
        nativeQuestion
          ? "unanswered"
          : captured
            ? "captured"
            : unsettled
              ? "unsettled"
              : requestedLimit
                ? "requested-limit"
                : reviewedCost
                  ? "reviewed-cost"
                  : reviewedRecovery
                    ? "reviewed-recovery"
                    : groupCosts
                      ? "group-cost"
                      : groupAmendments
                        ? "group-amendments"
                        : projectCosts
                          ? "project-cost"
                          : steeringForecasts
                            ? "steering-forecast"
                            : forecasts && !nativeForecasts
                              ? "forecast"
                              : replacementRecovery
                                ? "stale-replacement"
                                : initialCosts
                                  ? "cost"
                                  : noAgents
                                    ? "no-agents"
                                    : queuedPrompt
                                      ? "queued-prompt"
                                      : unanswered
                                        ? "unanswered"
                                        : "tokens",
        capturedInvoice
          ? "router-invoice"
          : peerLimits
            ? "carrier-peers"
            : "standard",
        checkCredits ? "credits" : "key-only",
        firstRefusal ? "deny-first" : "normal",
      ]);
      const payerConfig = join(
        root,
        liveCodex ? "fixture-payer.json" : "payer-owner.json",
      );
      const suiteSource = join(suite, "mcps", "orchestration", "src");
      const admin = (...args: string[]) =>
        execFileSync(
          sentinelPython,
          [
            "-m",
            "sentinel.cli",
            "--db",
            join(root, "sentinel.sqlite3"),
            ...args,
          ],
          { encoding: "utf8" },
        );
      let cutoffKey: string | undefined;
      let cutoffChecks = 0;
      let cutoffAt = 3;
      let cutoffStatus: number | undefined;
      let cutoffCode: string | undefined;
      let replaceForecast: (() => Promise<void>) | undefined;
      let checkEnrollment:
        | ((
            proof: {
              payer_owner_id: string;
              native_binding: {
                conversation_id: string;
                native_thread_id: string;
              };
            },
            phase: "before" | "after",
          ) => Promise<void>)
        | undefined;
      let ownerPolicy = sentinel.url;
      const agentChecks: number[] = [];
      const goalChecks: unknown[] = [];
      let changeLimit: "omit" | "replace" | undefined;
      if (
        fundingGates ||
        initialForecasts ||
        nativePayerFence ||
        (noAgents && !nativePrompt)
      ) {
        const tokenMode = (mode: string) =>
          execFileSync(sentinelPython, [
            "-c",
            "import sys; from pathlib import Path; from sentinel import Sentinel; " +
              "Sentinel(Path(sys.argv[1])).set_usage_admission('fixture-project', 'tokens', sys.argv[2])",
            join(root, "sentinel.sqlite3"),
            mode,
          ]);
        const server = createServer(async (request, response) => {
          try {
            if (request.url !== "/v1/delegation-spend/dispatch") {
              response.writeHead(404).end();
              return;
            }
            const chunks: Buffer[] = [];
            for await (const chunk of request) chunks.push(chunk);
            const body = Buffer.concat(chunks).toString("utf8");
            const proof = JSON.parse(body);
            if (noAgents) {
              agentChecks.push(proof.max_background_agents);
              goalChecks.push(proof.disable_goals);
              if (changeLimit && proof.native_binding) {
                if (changeLimit === "omit") delete proof.max_background_agents;
                else if (noGoals) delete proof.disable_goals;
                else proof.max_background_agents = 1;
              }
            }
            const cutoff =
              proof.attempt_key === cutoffKey && ++cutoffChecks === cutoffAt;
            if (cutoff && fundingGates) tokenMode("advisory");
            try {
              if (cutoff && replaceForecast) await replaceForecast();
              if (proof.native_binding)
                await checkEnrollment?.(proof, "before");
              const result = await fetch(`${sentinel.url}${request.url}`, {
                method: "POST",
                headers: {
                  authorization: request.headers.authorization ?? "",
                  "content-type": "application/json",
                },
                body: noAgents ? JSON.stringify(proof) : body,
              });
              const payload = await result.text();
              if (cutoff) {
                cutoffStatus = result.status;
                cutoffCode = JSON.parse(payload).code;
              }
              if (proof.native_binding) await checkEnrollment?.(proof, "after");
              response
                .writeHead(result.status, {
                  "content-type": "application/json",
                })
                .end(payload);
            } finally {
              if (cutoff && fundingGates) tokenMode("enforce");
            }
          } catch {
            if (!response.headersSent) response.writeHead(503);
            response.end();
          }
        });
        relay = server;
        await new Promise<void>((resolve) =>
          server.listen(0, "127.0.0.1", resolve),
        );
        const address = server.address();
        if (!address || typeof address === "string")
          throw new Error("Expected a local Sentinel fixture relay.");
        ownerPolicy = `http://127.0.0.1:${address.port}`;
      }
      execFileSync(
        python,
        [
          "-c",
          "import json, sys; sys.path.insert(0, sys.argv[1]); " +
            "from orchestration_mcp.broker import write_private; " +
            "write_private(sys.argv[2], json.load(sys.stdin))",
          suiteSource,
          payerConfig,
        ],
        {
          input: JSON.stringify({
            url: ownerPolicy,
            token: sentinel.operator,
            workspaces: { [root]: "fixture-project" },
            require_funded_delegations: !lineage,
          }),
        },
      );
      if (captured) {
        await writeFile(join(root, "funded-scenario"), variant);
        vi.stubEnv("CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS", "120");
        vi.stubEnv(
          "SUITE_DELEGATION_OPENROUTER_CREDITS",
          checkCredits ? "1" : "0",
        );
        if (capturedFollowup || capturedQueue)
          vi.stubEnv("CONVERSATION_MANAGER_OPENCODE_MCP_INVENTORY", "1");
      }
      owner = fixture(
        python,
        "turn-spend-owner",
        [
          root,
          suite,
          liveCodex && nativeCodex ? nativeCodex : codex,
          "--delegation",
          ...(captured ? ["--funded-openrouter"] : []),
          ...(liveCodex
            ? ["--native-codex-binary", "--agent-capacity", "--funded-native"]
            : []),
          ...(fundingGates ? ["--provider-start-rates"] : []),
          ...(noAgents && !liveCodex ? ["--record-agent-setting"] : []),
          ...(followups || unsettled || capturedQueue
            ? ["--hold-delegation-first-turns"]
            : []),
          ...(queuedPrompt ? ["--hold-assignment-tool"] : []),
          ...(nativeQuestion ? ["--assignment-question"] : []),
          ...(nativeMcp ? ["--assignment-mcp"] : []),
          ...(steeringForecasts || queuedPrompt
            ? ["--hold-first-turn", "--steering-spend"]
            : []),
        ],
        {
          ...process.env,
          CARRIER_URL: url,
          CARRIER_DATABASE: join(root, "carrier.sqlite3"),
          SUITE_CONDUCTOR_SENTINEL_PAYER_CONFIG: payerConfig,
        },
      );
      const {
        descriptor,
        workspace,
        environmentId,
        native,
        codexEnvironmentId,
      } = JSON.parse(await owner.output());
      const payerOwnerId = execFileSync(
        python,
        [
          "-c",
          "import sys; sys.path.insert(0, sys.argv[1]); " +
            "from orchestration_mcp.executions import ExecutionServices; " +
            "from orchestration_mcp.conversation_payer import ConversationPayer; " +
            "print(ConversationPayer.stable_owner(ExecutionServices(sys.argv[2]).db))",
          suiteSource,
          join(root, "orchestration"),
        ],
        { encoding: "utf8" },
      ).trim();
      admin(
        "budget",
        "turn-payer",
        "grant-owner",
        "fixture-project",
        "--owner-id",
        payerOwnerId,
        "--operator",
        "fixture-reviewer",
        "--reason",
        "Grant the private funded assignment dispatcher.",
      );
      const routeFile = join(root, "classified-routes.json");
      const restoreRoute = async () => {
        const manager = await ManagerHost.connect(descriptor);
        await writeFile(
          routeFile,
          JSON.stringify({
            workspaces: [
              {
                projectId: "fixture-project",
                workingDirectory: hash(await realpath(workspace)),
                classification: "internal",
                destinations: [
                  {
                    ownerRoute: manager.routeId,
                    provider: "codex",
                    environmentId,
                  },
                ],
              },
            ],
          }),
        );
      };
      if (classified) {
        vi.stubEnv(
          "CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE",
          routeFile,
        );
        await restoreRoute();
      }
      vi.stubEnv("CONDUCTOR_MANAGER_DESCRIPTOR", descriptor);
      vi.stubEnv("CONDUCTOR_WORKSPACE", workspace);
      vi.stubEnv("CONDUCTOR_STATE_DIR", join(root, "conductor"));
      vi.stubEnv("CONDUCTOR_SENTINEL_URL", sentinel.url);
      vi.stubEnv("CONDUCTOR_SENTINEL_PROJECT", "fixture-project");
      vi.stubEnv("CONDUCTOR_SENTINEL_ACTOR", "fixture-actor");
      vi.stubEnv("CONDUCTOR_SENTINEL_TOKEN", sentinel.client);
      vi.stubEnv("CONDUCTOR_SENTINEL_DELEGATION_METER_ACTOR", "fixture-meter");
      vi.stubEnv("CONDUCTOR_SENTINEL_DELEGATION_METER_TOKEN", sentinel.meter);
      const request = {
        operationId: "funded-group",
        concurrency: 3,
        ...(peerLimits && { peerMessaging: true }),
        ...(unsettled && { spendingLimit: { tokens: 40 } }),
        ...(requestedLimit || (reviewedRecovery && !reviewedCost)
          ? { spendingLimit: { tokens: 60 } }
          : {}),
        ...(reviewedCost
          ? { spendingLimit: { cost: { currency: "USD", amount: "0.06" } } }
          : {}),
        ...(groupCosts
          ? { spendingLimit: { cost: { currency: "USD", amount: "0.12" } } }
          : {}),
        ...(groupAmendments
          ? {
              spendingLimit: {
                tokens: 80,
                cost: { currency: "USD", amount: "0.08" },
              },
            }
          : {}),
        assignments: (automatic ||
        unanswered ||
        steeringForecasts ||
        queuedPrompt ||
        replacementRecovery ||
        reviewedReplacement
          ? ["one"]
          : followups || reviewedRecovery || reviewedCost
            ? ["one", "two"]
            : ["one", "two", "three"]
        ).map((name) => ({
          provider: "codex" as const,
          environmentId,
          cwd: workspace,
          objective: automatic
            ? "metered:provider-resume"
            : `metered:assignment-${name}`,
        })),
      };
      const usage = async () => {
        const reply = await fetch(`${sentinel.url}/v1/token-usage`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(reply.status).toBe(200);
        return reply.json();
      };
      const post = async (path: string, body: object) => {
        const response = await fetch(`${sentinel.url}/v1/${path}`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.meter}`,
            "content-type": "application/json",
          },
          body: JSON.stringify(body),
        });
        return { status: response.status, body: await response.json() };
      };
      const bill = async (
        nativeOwner: ManagerHost,
        receipt: {
          childConversationId: string | null;
          turnId: string | null;
        },
        receipt_id: string,
        amount: string,
      ) => {
        if (!receipt.childConversationId || !receipt.turnId)
          throw new Error("Expected a native turn to bill.");
        const { metered_usage } = (await nativeOwner.result(
          receipt.childConversationId,
          receipt.turnId,
        )) as {
          metered_usage?: {
            native_thread_id: string;
            native_turn_id: string;
          };
        };
        if (!metered_usage)
          throw new Error("The native turn has no billing identity.");
        const charged = await post("conversation-turn-spend/cost", {
          schema_version: 1,
          receipt_id,
          amount,
          currency: "USD",
          native_thread_id: metered_usage.native_thread_id,
          native_turn_id: metered_usage.native_turn_id,
        });
        expect(charged).toMatchObject({ status: 200, body: { amount } });
        return {
          receipt_id,
          correct: async (revision: number, amount: string) => {
            expect(
              await post("cost-usage/corrections", {
                schema_version: 1,
                receipt_id,
                amount,
                currency: "USD",
                decision_id: requireDecisionId(charged.body),
                correction_id: `${receipt_id}-${revision}`,
                expected_revision: revision,
                reason: "Reconcile the group invoice.",
                source_ref: "fixture-group-invoice",
              }),
            ).toMatchObject({ status: 200 });
          },
        };
      };

      const attest = (id: string, subject: EstimateSubject, at: number) =>
        post("usage-estimates/attestations", {
          schema_version: 1,
          attestation_id: id,
          source_ref: "fixture-assignment",
          observed_at: new Date(at).toISOString(),
          ...subject,
        });
      const requireForecast = async (action: Promise<unknown>) => {
        try {
          await action;
        } catch (error) {
          if (!(error instanceof SentinelPolicyError)) throw error;
          expect(error.decision?.reason).toBe("budget_estimate_unverified");
          const subject = error.decision?.estimate_subject;
          if (subject?.estimate) return subject;
        }
        throw new Error("Expected an exact forecast subject.");
      };
      if (capturedQueue) {
        vi.stubEnv(
          "CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE",
          variant === "funded OpenRouter queued peer" ? "41" : "40",
        );
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_ACTOR", "fixture-meter");
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_TOKEN", sentinel.meter);
      }
      if (
        unanswered ||
        variant === "funded OpenRouter" ||
        variant === "funded OpenRouter restricted question"
      )
        vi.stubEnv("CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS", "2");
      service = await openLocalDelegationService();
      if (unanswered) {
        const worker = await ManagerHost.connect(descriptor);
        const target = request.assignments[0];
        if (!target) throw new Error("Missing worker target");
        const expire = async (
          member: {
            childConversationId?: string | null;
            turnId?: string | null;
            policyDecisionId?: string;
          },
          tokens: number,
        ) => {
          const { childConversationId, turnId, policyDecisionId } = member;
          if (!childConversationId || !turnId || !policyDecisionId)
            throw new Error(JSON.stringify(member));
          await vi.waitFor(
            async () => {
              expect(
                await worker.result(childConversationId, turnId),
              ).toMatchObject({
                status: "cancelled",
                request_expiry: {
                  seconds: 2,
                  decision_id: policyDecisionId,
                  turn_id: turnId,
                  cancel_operation_id:
                    expect.stringMatching(/^request-timeout:/u),
                },
              });
              expect(await worker.inspect(childConversationId)).toMatchObject({
                requests: [],
                active_turn: null,
              });
              expect(await usage()).toMatchObject({ used_tokens: tokens });
            },
            { timeout: 20000, interval: 300 },
          );
        };
        if (nativeQuestion) {
          const group = await service.assignGroup({
            ...request,
            assignments: [
              {
                ...target,
                model: "gpt-5.4",
                maxBackgroundAgents: 0,
                disableGoals: true,
              },
            ],
          });
          const first = group.members[0];
          if (!first?.turnId) throw new Error(JSON.stringify(group));
          await expire(first, 26);
          expect(
            (await readFile(join(root, "model-requests.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(1);
          return;
        }
        await writeFile(join(native, "meter-interrupt"), "");
        await writeFile(join(native, "next-permission"), "");
        const group = await service.assignGroup(request);
        const first = group.members[0];
        if (!first?.assignmentId || !first.attemptId)
          throw new Error(JSON.stringify(group));
        await expire(first, 13);
        const { assignmentId, attemptId } = first;
        await service.cancelAssignment({
          operationId: "close-expired",
          assignmentId,
          attemptId,
        });
        await writeFile(join(native, "next-permission"), "");
        const replacement = {
          ...target,
          assignmentId,
          attemptId,
          operationId: "retry-expired",
        };
        const second = await service.reassign(replacement);
        expect(second.policyDecisionId).not.toBe(first.policyDecisionId);
        await expire(second, 26);
        service.close();
        service = await openLocalDelegationService();
        expect(await service.reassign(replacement)).toEqual(second);
        expect(
          (await readFile(join(native, "interrupts.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(2);
        await expect(
          readFile(join(native, "question-replies")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        return;
      }
      if (captured) {
        const group = {
          operationId: "captured-openrouter",
          concurrency: 1,
          spendingLimit: {
            tokens: capturedSteering ? 110 : capturedFollowup ? 60 : 40,
          },
          assignments: [
            {
              provider: "opencode" as const,
              environmentId,
              cwd: workspace,
              model: "openrouter/openai/gpt-4o-mini",
              objective: "Submit the funded report",
            },
          ],
        };
        const readUsage = async () =>
          service?.groupUsage({ groupId: group.operationId });
        const generations = () =>
          readFile(join(root, "openrouter-generations"), "utf8");
        const deplete = (bucket: "credits" | "key") =>
          writeFile(
            join(root, "deplete-before-request"),
            unavailableQuota ? `unavailable-${bucket}` : bucket,
          );
        const runWorkflowFixture = (
          origin: "worker" | "workflow" | "pool-floor" | "pool-workflow",
        ) => {
          execFileSync(
            sentinelPython,
            [
              fileURLToPath(
                new URL("./fixtures/delegated_openrouter.py", import.meta.url),
              ),
              root,
              sentinel.url,
              origin,
            ],
            { input: sentinel.meter, timeout: 20000 },
          );
        };
        const confirmQuotaDenial = () => {
          const denial = execFileSync(
            sentinelPython,
            [
              "-c",
              `import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
print(db.execute("""SELECT json_extract(payload,'$.reason') FROM audit_events
 WHERE kind='delegation_capture_quota_checked' ORDER BY sequence DESC LIMIT 1""").fetchone()[0])`,
              join(root, "sentinel.sqlite3"),
            ],
            { encoding: "utf8" },
          );
          expect(denial.trim()).toBe(
            poolFloor
              ? "capture_account_below_floor"
              : workflowWait
                ? "capture_retry_pending"
                : unavailableQuota
                  ? "missing_capture_quota"
                  : "capture_quota_unavailable",
          );
        };
        const refusalReceipt = (turnId: string) =>
          JSON.parse(
            execFileSync(
              sentinelPython,
              [
                "-c",
                `import sqlite3, sys
print(sqlite3.connect(sys.argv[1]).execute("SELECT settlement FROM conversation_turn_spend WHERE json_extract(settlement,'$.turn_id')=?", (sys.argv[2],)).fetchone()[0])`,
                join(root, "sentinel.sqlite3"),
                turnId,
              ],
              { encoding: "utf8" },
            ),
          );
        const probeLog = () =>
          readFile(join(root, "funded-quota-reads"), "utf8");
        // Manager rejects a stale tool catalog after the listener switches
        // reservations. Neither refusal nor replay may consume this turn.
        const checkCatalogRefusal = async (
          attempt: () => Promise<unknown>,
          charged: number,
        ) => {
          const before = await generations();
          const refused = await attempt();
          expect(refused, JSON.stringify(refused)).toMatchObject({
            status: "failed",
            error: { code: "mcp_inventory_changed" },
          });
          await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
            tokens: { charged: String(charged), reserved: "0" },
          });
          expect(await attempt()).toEqual(refused);
          expect(await generations()).toBe(before);
        };
        const reviews = () =>
          JSON.parse(
            execFileSync(
              sentinelPython,
              [
                "-c",
                `import json, sqlite3, sys
db = sqlite3.connect(sys.argv[1])
print(json.dumps(list(db.execute("""SELECT reference, json_extract(payload, '$.effect'), json_extract(payload, '$.tokens')
FROM audit_events WHERE kind='delegation_capture_quota_checked' ORDER BY sequence"""))))`,
                join(root, "sentinel.sqlite3"),
              ],
              { encoding: "utf8" },
            ),
          ) as [string, string, number][];
        if (directQueue) {
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE", "40");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_ACTOR", "fixture-meter");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_TOKEN", sentinel.meter);
          const started = await service.assignGroup(group);
          const member = started.members[0];
          if (!member?.childConversationId || !member.turnId)
            throw new Error(JSON.stringify(started));
          const conversationId = member.childConversationId;
          const enqueue = {
            action: "queue" as const,
            mode: "after_turn" as const,
            conversationId,
            operationId: "queued-guidance",
            turnId: member.turnId,
            text: "Submit the final funded report now",
          };
          const release = {
            conversationId,
            operationId: "deliver-direct",
            queueOperationId: enqueue.operationId,
          };
          const cli = fileURLToPath(
            new URL(
              "../packages/orchestration/conversation/dist/cli.js",
              import.meta.url,
            ),
          );
          const submit = (
            command: "queue" | "queue-dispatch",
            payload: object,
          ) =>
            JSON.parse(
              execFileSync(process.execPath, [cli, command], {
                input: JSON.stringify(payload),
                encoding: "utf8",
                timeout: 25000,
              }),
            );
          conversations = await openLocalConversationService();
          try {
            const { action, ...message } = enqueue;
            const pending = submit(action, message);
            expect(pending, JSON.stringify(pending)).toMatchObject({
              status: "accepted",
              queueId: expect.any(String),
            });
            expect(await conversations.control(enqueue)).toEqual(pending);
            await expect(
              conversations.dispatchQueue({ ...release, operationId: "early" }),
            ).rejects.toMatchObject({ code: "busy" });
            expect(await readUsage()).toMatchObject({
              tokens: { reserved: "40", charged: "0" },
            });
          } finally {
            await releaseInitial();
          }
          await expect
            .poll(readUsage, { timeout: 30000 })
            .toMatchObject({ tokens: { reserved: "0" } });
          const first = await generations();
          conversations.close();
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE", "61");
          conversations = await openLocalConversationService();
          await expect(
            conversations.dispatchQueue({
              ...release,
              operationId: "changed-estimate",
            }),
          ).rejects.toMatchObject({
            code: "turn_budget_unavailable",
          });
          expect(await generations()).toBe(first);
          expect(await readUsage()).toMatchObject({
            tokens: { reserved: "0" },
          });
          conversations.close();
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE", "40");
          conversations = await openLocalConversationService();
          const cap = (tokens: number) =>
            execFileSync(sentinelPython, [
              "-c",
              "import sys; from pathlib import Path; from sentinel import Sentinel; Sentinel(Path(sys.argv[1])).set_daily_token_budget('fixture-project',int(sys.argv[2]))",
              join(root, "sentinel.sqlite3"),
              String(tokens),
            ]);
          cap(40);
          await expect(
            conversations.dispatchQueue({
              ...release,
              operationId: "over-budget",
            }),
          ).rejects.toMatchObject({ code: "budget_usage_exhausted" });
          expect(await generations()).toBe(first);
          expect(await readUsage()).toMatchObject({
            tokens: { reserved: "0" },
          });
          cap(90);
          conversations.close();
          const sent = submit("queue-dispatch", release);
          conversations = await openLocalConversationService();
          expect(sent, JSON.stringify(sent)).toMatchObject({
            status: "accepted",
            turnId: expect.any(String),
          });
          expect(sent.turnId).not.toBe(member.turnId);
          await expect
            .poll(readUsage, { timeout: 30000 })
            .toMatchObject({ tokens: { reserved: "0" } });
          const all = await generations();
          const total = all.trim().split("\n").length * 10;
          expect(total).toBeGreaterThanOrEqual(
            first.trim().split("\n").length * 10 + 20,
          );
          expect(new Set(reviews().map(([hold]) => hold)).size).toBe(2);
          expect(await readUsage()).toMatchObject({
            tokens: { reserved: "0", charged: String(total) },
          });
          expect(await usage()).toMatchObject({ used_tokens: total });
          expect(await conversations.dispatchQueue(release)).toEqual(sent);
          expect(await generations()).toBe(all);
          return;
        }
        if (capturedQueue) {
          const mixed = {
            ...group,
            concurrency: 2,
            peerMessaging: true,
            spendingLimit: { tokens: 100 },
            assignments: [
              ...group.assignments,
              {
                provider: "codex" as const,
                environmentId: codexEnvironmentId,
                cwd: workspace,
                objective: "metered:assignment-sender",
              },
            ],
          };
          const started = await service.assignGroup(mixed);
          const [recipient, sender] = started.members;
          if (
            !sender?.assignmentId ||
            !sender.attemptId ||
            !recipient?.assignmentId ||
            !recipient.attemptId ||
            !recipient.childConversationId
          )
            throw new Error(JSON.stringify(started));
          const conversationId = recipient.childConversationId;
          const assignmentId = recipient.assignmentId;
          const guidance = await service.sendPeerMessage({
            groupId: group.operationId,
            operationId: "peer-guidance",
            senderAssignmentId: sender.assignmentId,
            senderAttemptId: sender.attemptId,
            recipientAssignmentId: assignmentId,
            recipientAttemptId: recipient.attemptId,
            text: "Submit the final funded report now",
          });
          expect(guidance, JSON.stringify(guidance)).toMatchObject({
            status: "accepted",
            queueId: expect.any(String),
          });
          await releaseInitial();
          await expect
            .poll(readUsage, { timeout: 45000 })
            .toMatchObject({ tokens: { reserved: "0" } });
          const initial = (await generations()).trim().split("\n").length * 10;
          expect(await readUsage()).toMatchObject({
            tokens: { charged: String(initial + 28) },
          });
          const delegation = service;
          const open = () =>
            openLocalConversationService({
              followupAuthority: (id) =>
                delegation.authorizeFollowupDispatch(id),
            });
          conversations = await open();
          const release = {
            conversationId,
            operationId: "deliver-guidance",
            queueOperationId: guidance.operationId,
          };
          const dispatchCli = (
            request = release,
            env = process.env,
            status = 0,
          ) => {
            const cli = fileURLToPath(
              new URL(
                "../packages/orchestration/delegation/dist/cli.js",
                import.meta.url,
              ),
            );
            const result = spawnSync(
              process.execPath,
              [cli, "queue-dispatch"],
              {
                input: JSON.stringify(request),
                encoding: "utf8",
                timeout: process.platform === "win32" ? 90_000 : 25_000,
                env,
              },
            );
            if (result.error) throw result.error;
            expect(result.status, result.stderr).toBe(status);
            return JSON.parse(
              (status === 0 ? result.stdout : result.stderr)
                .trim()
                .split("\n")
                .at(-1) ?? "",
            );
          };
          if (variant === "funded OpenRouter queued peer") {
            const reduced = dispatchCli(
              release,
              {
                ...process.env,
                CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE: "40",
              },
              1,
            );
            expect(reduced).toMatchObject({ code: "turn_budget_unavailable" });
            expect(await readUsage()).toMatchObject({
              tokens: { charged: String(initial + 28), reserved: "0" },
            });
            expect((await generations()).trim().split("\n")).toHaveLength(
              initial / 10,
            );
          }
          const dispatch = ManagerHost.prototype.dispatchQueue;
          const balance = join(root, "remaining-router-balance");
          const mutateBalance = vi
            .spyOn(ManagerHost.prototype, "dispatchQueue")
            .mockImplementationOnce(async function (this: ManagerHost, input) {
              expect(input.expectedQuota?.max_age_seconds).toBe(120);
              expect(input.expectedDelegatedSpend?.assignment_id).toBe(
                assignmentId,
              );
              await writeFile(balance, "1");
              return dispatch.call(this, input);
            });
          try {
            const denied = await conversations.dispatchQueue({
              ...release,
              operationId: "stale-queue-balance",
            });
            expect(denied, JSON.stringify(denied)).toMatchObject({
              status: "failed",
              error: { code: "delegation_spend_required" },
            });
            await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
              tokens: { charged: String(initial + 28), reserved: "0" },
            });
            expect((await generations()).trim().split("\n").length * 10).toBe(
              initial,
            );
          } finally {
            mutateBalance.mockRestore();
            await writeFile(balance, "2");
          }
          const deliver = ManagerHost.prototype.dispatchQueue;
          const staleCatalog = vi
            .spyOn(ManagerHost.prototype, "dispatchQueue")
            .mockImplementationOnce(function (this: ManagerHost, input) {
              return deliver.call(this, {
                ...input,
                expectedMcpInventory: `sha256:${"0".repeat(64)}`,
              });
            });
          try {
            const attempt = { ...release, operationId: "stale-catalog" };
            const current = conversations;
            await checkCatalogRefusal(
              () => current.dispatchQueue(attempt),
              initial + 28,
            );
          } finally {
            staleCatalog.mockRestore();
          }
          if (workflowWait) runWorkflowFixture("workflow");
          else if (variant === "funded OpenRouter queued depleted key")
            await deplete("key");
          if (variant === "funded OpenRouter queued wait") {
            // An independent assignment on the same route receives a retry deadline.
            const scenario = join(root, "funded-scenario");
            // The retry must outlive both an independent CLI call and the
            // following queue reconciliation on a cold Windows owner.
            const retrySeconds = process.platform === "win32" ? 45 : 12;
            await writeFile(
              join(root, "sibling-retry-seconds"),
              String(retrySeconds),
            );
            await writeFile(scenario, "funded OpenRouter provider refusal");
            const other = { ...group, operationId: "other-refused" };
            const refused = await service.assignGroup(other);
            expect(refused.members[0], JSON.stringify(refused)).toMatchObject({
              assignmentId: expect.any(String),
            });
            await expect
              .poll(() => service?.groupUsage({ groupId: other.operationId }), {
                timeout: 30000,
              })
              .toMatchObject({ tokens: { reserved: "0", charged: "0" } });
            expect(
              (await readFile(join(root, "funded-refusals"), "utf8")).trim(),
            ).toBe("402");
            await writeFile(scenario, variant);
            const probes = await probeLog();
            const beforeCheck = Date.now();
            const blocked = dispatchCli(release, process.env, 1);
            expect(blocked).toMatchObject({
              code: "delegation_provider_retry_waiting",
              retryAfterSeconds: expect.any(Number),
            });
            expect(blocked.retryAfterSeconds).toBeGreaterThan(0);
            expect(blocked.retryAfterSeconds).toBeLessThanOrEqual(retrySeconds);
            expect(await conversations.reconcileQueue()).toEqual({
              checked: 1,
            });
            const scheduled = conversations.nextQueueCheck();
            expect(scheduled).toBeGreaterThanOrEqual(
              beforeCheck + (blocked.retryAfterSeconds - 1) * 1000,
            );
            expect(scheduled).toBeLessThanOrEqual(
              Date.now() + blocked.retryAfterSeconds * 1000,
            );
            expect(await conversations.reconcileQueue()).toEqual({
              checked: 0,
            });
            expect(await probeLog()).toBe(probes);
            expect(await readUsage()).toMatchObject({
              tokens: { charged: String(initial + 28), reserved: "0" },
            });
            conversations.close();
            conversations = await open();
            expect(conversations.nextQueueCheck()).toBe(scheduled);
            await new Promise((resolve) =>
              setTimeout(
                resolve,
                Math.max(0, Number(scheduled) - Date.now()) + 50,
              ),
            );
          }
          const dispatchEnv = { ...process.env };
          if (variant === "funded OpenRouter queued peer") {
            for (const [request, env, code] of [
              [
                { ...release, conversationId: "other-worker" },
                process.env,
                "not_found",
              ],
              [
                release,
                { ...process.env, CONDUCTOR_AUTHORITY: "other-authority" },
                "not_found",
              ],
              [
                release,
                { ...process.env, CONDUCTOR_CONNECT_FD: "3" },
                "unsupported",
              ],
            ] as const) {
              expect(dispatchCli(request, env, 1)).toMatchObject({ code });
            }
            execFileSync(sentinelPython, [
              "-B",
              "-c",
              `
from importlib.resources import files
from pathlib import Path
import json, sys
from sentinel import Sentinel
s = Sentinel(Path(sys.argv[1])/"sentinel.sqlite3")
rule = json.loads(files("sentinel").joinpath("examples", "delegated-queue-review.json").read_text())
rule["scope"]["id"] = "fixture-project"
draft = s.save_draft(rule)
s.publish(rule["id"],expected_generation=draft["draft_generation"])
`,
              root,
            ]);
            const held = dispatchCli(release, process.env, 1);
            expect(held).toMatchObject({
              code: "policy_approval_required",
              approvalId: expect.any(String),
            });
            const endpoint = `${sentinel.url}/v1/approvals/${held.approvalId}`;
            const headers = {
              authorization: `Bearer ${sentinel.operator}`,
              "content-type": "application/json",
            };
            const review = await fetch(endpoint, { headers });
            expect(review.status).toBe(200);
            const snapshot = await review.json();
            expect(snapshot).toMatchObject({
              status: "pending",
              request: {
                context: {
                  followup_kind: "peer_message",
                  group_id: group.operationId,
                  sender_attempt_id: sender.attemptId,
                  recipient_attempt_id: recipient.attemptId,
                  recipient_conversation_id: conversationId,
                  delegation_funded: true,
                  queue_id: guidance.queueId,
                  queue_revision: 1,
                },
              },
            });
            expect(JSON.stringify(snapshot)).not.toContain(
              "Submit the final funded report now",
            );
            expect(await readUsage()).toMatchObject({
              tokens: { charged: String(initial + 28), reserved: "0" },
            });
            expect((await generations()).trim().split("\n").length * 10).toBe(
              initial,
            );
            const approved = await fetch(`${endpoint}/review`, {
              method: "POST",
              headers,
              body: JSON.stringify({ resolution: "approved" }),
            });
            expect(approved.status).toBe(200);
            dispatchEnv.CONDUCTOR_SENTINEL_APPROVAL_OPERATION =
              release.operationId;
            dispatchEnv.CONDUCTOR_SENTINEL_APPROVAL_ID = held.approvalId;
          }
          const viaCli =
            variant === "funded OpenRouter queued peer" ||
            variant === "funded OpenRouter queued wait";
          const delivered = viaCli
            ? dispatchCli(release, dispatchEnv)
            : await conversations.dispatchQueue(release);
          expect(delivered, JSON.stringify(delivered)).toMatchObject({
            status: "accepted",
            turnId: expect.any(String),
          });
          conversations.close();
          conversations = await open();
          await expect
            .poll(readUsage, { timeout: 45000 })
            .toMatchObject({ tokens: { reserved: "0" } });
          const all = await generations();
          const count = all.trim().split("\n").length * 10;
          if (
            workflowWait ||
            variant === "funded OpenRouter queued depleted key"
          ) {
            expect(count).toBe(initial);
            confirmQuotaDenial();
            const terminal = refusalReceipt(String(delivered.turnId));
            expect(terminal).toMatchObject({
              status: "failed",
              input_tokens: 0,
              output_tokens: 0,
              queue_id: guidance.queueId,
              queue_revision: 1,
            });
            expect(terminal).not.toHaveProperty("provider_rejection");
            expect(await usage()).toMatchObject({ used_tokens: initial + 28 });
            expect(await conversations.dispatchQueue(release)).toEqual(
              delivered,
            );
            expect(await generations()).toBe(all);
            return;
          }
          if (variant === "funded OpenRouter queued refusal") {
            expect(count).toBe(initial);
            expect(await readUsage()).toMatchObject({
              tokens: { charged: String(initial + 28), reserved: "0" },
            });
            expect(await usage()).toMatchObject({ used_tokens: initial + 28 });
            expect(refusalReceipt(String(delivered.turnId))).toMatchObject({
              status: "failed",
              provider_rejection: "provider_rate_limited",
              capture_retry_at_ms: expect.any(Number),
              input_tokens: 0,
              output_tokens: 0,
              queue_id: guidance.queueId,
              queue_revision: 1,
            });
            runWorkflowFixture("worker");
            const manager = await ManagerHost.connect(descriptor);
            expect(
              await manager.delivery(conversationId, String(guidance.queueId)),
            ).toMatchObject({
              item: { queue_id: guidance.queueId, revision: 1 },
              turn_result: {
                turn_id: delivered.turnId,
                status: "failed",
                error: {
                  code: "provider_rate_limited",
                  retry_after_ms: 120000,
                },
              },
            });
            expect(await conversations.dispatchQueue(release)).toEqual(
              delivered,
            );
            expect(await generations()).toBe(all);
            expect(
              (await readFile(join(root, "funded-refusals"), "utf8")).trim(),
            ).toBe("429");
            return;
          }
          expect(count).toBeGreaterThanOrEqual(initial + 20);
          expect(await readUsage()).toMatchObject({
            tokens: { charged: String(count + 28) },
          });
          expect(await usage()).toMatchObject({ used_tokens: count + 28 });
          await expect
            .poll(() => service?.result(assignmentId), { timeout: 15000 })
            .toMatchObject({
              result: {
                outcome: "completed",
                report: "Offline task delivered",
                acknowledged: true,
              },
            });
          expect(await conversations.dispatchQueue(release)).toEqual(delivered);
          if (viaCli) expect(dispatchCli()).toEqual(delivered);
          expect(await generations()).toBe(all);
          return;
        }
        if (variant === "funded OpenRouter mixed group") {
          const mixed = {
            ...group,
            spendingLimit: { tokens: 70 },
            assignments: [
              ...group.assignments,
              ...["two", "three"].map((name) => ({
                provider: "codex" as const,
                environmentId: codexEnvironmentId,
                cwd: workspace,
                objective: `metered:assignment-${name}`,
              })),
            ],
          };
          const first = await service.assignGroup(mixed);
          expect(first.members[0], JSON.stringify(first)).toMatchObject({
            status: "completed",
            turnId: expect.any(String),
          });
          const timeout = process.platform === "win32" ? 60000 : 20000;
          await expect
            .poll(readUsage, { timeout })
            .toMatchObject({ tokens: { reserved: "0" } });
          const log = await generations();
          const router = log.trim().split("\n").length * 10;
          expect(router).toBeGreaterThanOrEqual(20);
          const second = await service.assignGroup(mixed);
          expect(second.members.filter((member) => member.turnId)).toHaveLength(
            2,
          );
          await expect.poll(readUsage, { timeout }).toMatchObject({
            tokens: { charged: String(router + 28), reserved: "0" },
          });
          const settled = await service.assignGroup(mixed);
          expect(
            settled.members.filter((member) => member.turnId),
          ).toHaveLength(2);
          expect(
            settled.members.some(
              (member) =>
                member.error?.code === "delegation_group_tokens_exhausted",
            ),
          ).toBe(true);
          expect(await usage()).toMatchObject({ used_tokens: router + 28 });
          expect(await generations()).toBe(log);
          expect(
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(1);
          return;
        }
        const credits = join(root, "remaining-router-credits");
        if (lowCredits) {
          await writeFile(credits, "0.5");
          const denied = await service.assignGroup(group);
          expect(denied.members[0], JSON.stringify(denied)).toMatchObject({
            status: "failed",
            error: { code: "policy_denied" },
          });
          expect(await readUsage()).toMatchObject({
            tokens: { charged: "0", reserved: "0" },
          });
          await expect(generations()).rejects.toMatchObject({ code: "ENOENT" });
          return;
        }
        if (variant === "funded OpenRouter key rotation") {
          const dispatch = ManagerHost.prototype.delegateConversation;
          const replaceKey = vi
            .spyOn(ManagerHost.prototype, "delegateConversation")
            .mockImplementationOnce(async function (this: ManagerHost, input) {
              expect(input.spendReservationId).toBeTruthy();
              await writeFile(
                join(root, "fixture-openrouter-key"),
                "rotated-key",
              );
              return dispatch.call(this, input);
            });
          try {
            const refused = await service.assignGroup(group);
            expect(refused.members[0], JSON.stringify(refused)).toMatchObject({
              status: "failed",
              error: { code: "delegation_spend_required" },
            });
            await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
              tokens: { charged: "0", reserved: "0" },
            });
            await expect(generations()).rejects.toMatchObject({
              code: "ENOENT",
            });
          } finally {
            replaceKey.mockRestore();
          }
          return;
        }
        if (poolFloor) runWorkflowFixture("pool-floor");
        else if (sharedWait) runWorkflowFixture("pool-workflow");
        else if (workflowWait && failedInitialProbe)
          runWorkflowFixture("workflow");
        else if (failedInitialProbe)
          await deplete(variant.endsWith("key") ? "key" : "credits");
        const admitted = await service.assignGroup(group);
        expect(admitted.members[0], JSON.stringify(admitted)).toMatchObject({
          status: "completed",
          turnId: expect.any(String),
        });
        if (variant === "funded OpenRouter restricted question") {
          // A timer must never enable the question tool on a report-only worker.
          const member = admitted.members[0];
          if (!member?.childConversationId || !member.turnId)
            throw new Error(JSON.stringify(admitted));
          const { childConversationId, turnId } = member;
          const worker = await ManagerHost.connect(descriptor);
          await expect
            .poll(() => worker.result(childConversationId, turnId), {
              timeout: 20000,
            })
            .toMatchObject({
              status: "completed",
            });
          expect(
            await worker.result(childConversationId, turnId),
          ).not.toHaveProperty("request_expiry");
          expect(await worker.inspect(childConversationId)).toMatchObject({
            requests: [],
            active_turn: null,
          });
          const rows = (await generations())
            .trim()
            .split("\n")
            .map((line) => JSON.parse(line));
          expect(rows.length).toBeGreaterThan(1);
          for (const row of rows) expect(row.tools).not.toContain("question");
          const tokens = rows.length * 10;
          await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
            tokens: { charged: String(tokens), reserved: "0" },
          });
          expect(await usage()).toMatchObject({ used_tokens: tokens });
          return;
        }
        if (variant === "funded OpenRouter missing usage") {
          const sealed = () =>
            execFileSync(
              python,
              [
                "-c",
                "import sqlite3, sys; print(sqlite3.connect(sys.argv[1]).execute('SELECT sealed FROM openrouter_token_stages').fetchone()[0])",
                join(
                  root,
                  "orchestration",
                  "delegation-openrouter",
                  "usage.sqlite3",
                ),
              ],
              { encoding: "utf8" },
            ).trim();
          await expect.poll(sealed, { timeout: 30000 }).toBe("1");
          expect(await readUsage()).toMatchObject({
            tokens: { charged: "0", reserved: "40" },
          });
          expect((await generations()).trim().split("\n")).toHaveLength(1);
          return;
        }
        if (!initialSteering)
          await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
            tokens: { reserved: "0" },
          });
        if (
          variant === "funded OpenRouter provider refusal" ||
          variant === "funded OpenRouter provider rate limit" ||
          variant === "funded OpenRouter second refusal"
        ) {
          const rate = variant.endsWith("rate limit");
          const prior = variant.endsWith("second refusal") ? 10 : 0;
          const refused = () => readFile(join(root, "funded-refusals"), "utf8");
          expect((await refused()).trim()).toBe(rate ? "429" : "402");
          const receipt = JSON.parse(
            execFileSync(
              sentinelPython,
              [
                "-c",
                `import sqlite3, sys
print(sqlite3.connect(sys.argv[1]).execute("SELECT evidence FROM delegation_attempt_spend WHERE state='settled'").fetchone()[0])`,
                join(root, "sentinel.sqlite3"),
              ],
              { encoding: "utf8" },
            ),
          );
          expect(receipt).toMatchObject({
            status: "failed",
            provider_rejection: rate
              ? "provider_rate_limited"
              : "provider_quota_exhausted",
          });
          expect(receipt.capture_retry_at_ms).toBeGreaterThan(Date.now());
          runWorkflowFixture("worker");
          expect(await readUsage()).toMatchObject({
            tokens: { charged: String(prior), reserved: "0" },
          });
          expect(await usage()).toMatchObject({ used_tokens: prior });
          if (!prior) {
            const id = admitted.members[0]?.assignmentId;
            if (!id) throw new Error("Missing funded assignment");
            await expect
              .poll(() => service?.inspect(id), { timeout: 10000 })
              .toMatchObject({
                status: "failed",
                reportAccepted: false,
                turnFailure: {
                  code: rate
                    ? "provider_rate_limited"
                    : "provider_quota_exhausted",
                  retryAfterMs: rate ? 120000 : 12000,
                },
              });
          }
          const again = { ...group, operationId: "same-route" };
          const previousProbes = await probeLog();
          const next = await service.assignGroup(again);
          expect(await probeLog()).toBe(previousProbes);
          expect(next.members[0], JSON.stringify(next)).toMatchObject({
            status: "queued",
            assignmentId: null,
            error: {
              code: "delegation_provider_retry_waiting",
              message: expect.stringMatching(/in [1-9]\d* seconds/),
            },
          });
          expect(
            await service.groupUsage({ groupId: "same-route" }),
          ).toMatchObject({ tokens: { reserved: "0", charged: "0" } });
          expect((await refused()).trim()).toBe(rate ? "429" : "402");
          if (prior)
            expect((await generations()).trim().split("\n")).toHaveLength(1);
          else
            await expect(generations()).rejects.toMatchObject({
              code: "ENOENT",
            });
          if (variant.endsWith("provider refusal")) {
            await writeFile(join(root, "funded-scenario"), "funded OpenRouter");
            // Reuse the same queued operation after the real retry deadline.
            await expect
              .poll(
                async () => (await service?.assignGroup(again))?.members[0],
                { interval: 1000, timeout: 55000 },
              )
              .toMatchObject({
                status: "completed",
                operationId: next.members[0]?.operationId,
                assignmentId: expect.any(String),
              });
            await expect
              .poll(() => service?.groupUsage({ groupId: again.operationId }), {
                timeout: 30000,
              })
              .toMatchObject({ tokens: { reserved: "0" } });
            expect((await refused()).trim()).toBe("402");
            // Include auxiliary completions such as session titles.
            const resumed = await generations();
            const charged = resumed.trim().split("\n").length * 10;
            expect(charged).toBeGreaterThanOrEqual(20);
            expect(
              await service.groupUsage({ groupId: again.operationId }),
            ).toMatchObject({
              tokens: { charged: String(charged), reserved: "0" },
            });
            expect(await usage()).toMatchObject({ used_tokens: charged });
            await service.assignGroup(again);
            expect(await generations()).toBe(resumed);
            expect((await probeLog()).length).toBeGreaterThan(
              previousProbes.length,
            );
          }
          return;
        }
        if (firstRefusal || failedInitialProbe) {
          if (failedInitialProbe) confirmQuotaDenial();
          if (sharedWait) {
            expect(
              (await readFile(join(root, "funded-refusals"), "utf8")).trim(),
            ).toBe("429");
            await service.assignGroup(group);
            expect(
              (await readFile(join(root, "funded-refusals"), "utf8")).trim(),
            ).toBe("429");
          }
          const checks = reviews();
          expect(checks.length).toBeGreaterThan(0);
          expect(
            checks.every(
              ([, effect, tokens]) => effect === "DENY" && tokens === 0,
            ),
          ).toBe(true);
          await expect(generations()).rejects.toMatchObject({ code: "ENOENT" });
          expect(await readUsage()).toMatchObject({
            tokens: { charged: "0", reserved: "0" },
          });
          expect(await usage()).toMatchObject({ used_tokens: 0 });
          return;
        }
        const log = initialSteering ? "" : await generations();
        const rows = log
          ? log
              .trim()
              .split("\n")
              .map((line) => JSON.parse(line))
          : [];
        if (capturedFollowup) {
          const initial = admitted.members[0];
          const conversationId = initial?.childConversationId;
          if (!conversationId || !initial.assignmentId)
            throw new Error("Expected a captured assignment");
          const assignmentId = initial.assignmentId;
          const charged = 10 * rows.length;
          expect(await readUsage()).toMatchObject({
            tokens: { charged: String(charged) },
          });
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE", "40");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_ACTOR", "fixture-meter");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_TOKEN", sentinel.meter);
          conversations = await openLocalConversationService();
          const followup = {
            conversationId,
            operationId: "fresh-prompt",
            text: "Submit the final funded report now",
          };
          if (capturedSteering) {
            const instruction = "Wait for my next instruction";
            const active = initialSteering
              ? initial
              : variant.endsWith("during review")
                ? await conversations.control({
                    action: "command",
                    commandName: "review",
                    arguments: instruction,
                    operationId: "steered-review",
                    conversationId,
                  })
                : await conversations.send({ ...followup, text: instruction });
            if (!active.turnId) throw new Error(JSON.stringify(active));
            if (initialSteering) {
              await expect(
                conversations.control({
                  action: "queue",
                  mode: "next_tool_completion",
                  operationId: "report-only-tools",
                  conversationId,
                  turnId: active.turnId,
                  text: followup.text,
                }),
              ).rejects.toMatchObject({ code: "not_found" });
            }
            const input = {
              action: "steer" as const,
              conversationId,
              operationId: "funded-steering",
              turnId: active.turnId,
              text: followup.text,
            };
            try {
              await expect
                .poll(
                  () =>
                    readFile(join(root, "steering-ready"), "utf8").catch(
                      () => null,
                    ),
                  { timeout: 20000 },
                )
                .toBe("");
              const manager = await ManagerHost.connect(descriptor);
              expect(
                await manager.control(conversationId, "unfunded-steering", {
                  action: "steer",
                  turnId: active.turnId,
                  text: "Do not submit this unreserved message",
                }),
              ).toMatchObject({ status: "failed" });
              await expect(
                conversations.control({ ...input, turnId: "not-current" }),
              ).rejects.toHaveProperty("code");
              expect(await readUsage()).toMatchObject({
                tokens: { reserved: "40", charged: String(charged) },
              });
              const accepted = await conversations.control(input);
              expect(accepted, JSON.stringify(accepted)).toMatchObject({
                status: "completed",
              });
              conversations.close();
              conversations = await openLocalConversationService();
              expect(await conversations.control(input)).toEqual(accepted);
              await expect(
                conversations.control({ ...input, text: "changed guidance" }),
              ).rejects.toHaveProperty("code");
              expect(await readUsage()).toMatchObject({
                tokens: { reserved: "80", charged: String(charged) },
              });
              await expect(
                conversations.control({ ...input, operationId: "over-limit" }),
              ).rejects.toMatchObject({
                code: "delegation_group_tokens_exhausted",
              });
            } finally {
              await writeFile(join(root, "release-delegated-turns"), "");
            }
            await expect
              .poll(readUsage, { timeout: 30000 })
              .toMatchObject({ tokens: { reserved: "0" } });
            expect(
              await readFile(join(root, "steering-observed"), "utf8"),
            ).toBe("1");
            const all = await generations();
            const total = all.trim().split("\n").length * 10;
            expect(total).toBeGreaterThanOrEqual(charged + 20);
            expect(await readUsage()).toMatchObject({
              tokens: { charged: String(total), reserved: "0" },
            });
            expect(await usage()).toMatchObject({ used_tokens: total });
            expect(new Set(reviews().map(([hold]) => hold)).size).toBe(
              initialSteering ? 1 : 2,
            );
            return;
          }
          if (capturedCommand) {
            const commandName = variant.slice(
              "funded OpenRouter command ".length,
            );
            const input = {
              action: "command" as const,
              commandName,
              operationId: "funded-command",
              conversationId,
              ...(commandName === "review" && {
                arguments: "Submit the final funded report now",
              }),
            };
            const manager = await ManagerHost.connect(descriptor);
            expect(
              await manager.control(conversationId, "unfunded-command", {
                action: "command",
                commandName,
              }),
            ).toMatchObject({ status: "failed" });
            expect(await generations()).toBe(log);
            const original = ManagerHost.prototype.control;
            const stale = vi
              .spyOn(ManagerHost.prototype, "control")
              .mockImplementationOnce(function (
                this: ManagerHost,
                id,
                key,
                command,
              ) {
                if (command.action !== "command")
                  throw new Error("Expected command");
                return original.call(this, id, key, {
                  ...command,
                  expectedMcpInventory: `sha256:${"0".repeat(64)}`,
                });
              });
            try {
              const current = conversations;
              await checkCatalogRefusal(
                () =>
                  current.control({ ...input, operationId: "stale-command" }),
                charged,
              );
            } finally {
              stale.mockRestore();
            }
            if (commandName === "review") {
              const changed = vi
                .spyOn(ManagerHost.prototype, "control")
                .mockImplementationOnce(function (
                  this: ManagerHost,
                  id,
                  key,
                  command,
                ) {
                  if (command.action !== "command")
                    throw new Error("Expected command");
                  return original.call(this, id, key, {
                    ...command,
                    arguments: "different review",
                  });
                });
              try {
                expect(
                  await conversations.control({
                    ...input,
                    operationId: "different-arguments",
                  }),
                ).toMatchObject({
                  status: "failed",
                  error: { code: "delegation_spend_required" },
                });
                await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
                  tokens: { charged: String(charged), reserved: "0" },
                });
                expect(await generations()).toBe(log);
              } finally {
                changed.mockRestore();
              }
            }
            const sent = await conversations.control(input);
            expect(sent, JSON.stringify(sent)).toMatchObject({
              status: "accepted",
              turnId: expect.any(String),
            });
            expect(sent.turnId).not.toBe(initial.turnId);
            conversations.close();
            conversations = await openLocalConversationService();
            await expect
              .poll(readUsage, { timeout: 30000 })
              .toMatchObject({ tokens: { reserved: "0" } });
            const all = await generations();
            const total = all.trim().split("\n").length * 10;
            expect(total).toBeGreaterThan(charged);
            expect(await readUsage()).toMatchObject({
              tokens: { charged: String(total), reserved: "0" },
            });
            expect(await usage()).toMatchObject({ used_tokens: total });
            expect(new Set(reviews().map(([hold]) => hold)).size).toBe(2);
            expect(await conversations.control(input)).toEqual(sent);
            await expect(
              conversations.control({ ...input, commandName: "other" }),
            ).rejects.toHaveProperty("code");
            expect(await generations()).toBe(all);
            return;
          }
          if (refusedFollowup) {
            const sent = await conversations.send(followup);
            expect(sent).toMatchObject({
              status: "accepted",
              turnId: expect.any(String),
            });
            await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
              tokens: { charged: String(charged), reserved: "0" },
            });
            const receipt = refusalReceipt(String(sent.turnId));
            expect(receipt).toMatchObject({
              status: "failed",
              provider_rejection: "provider_quota_exhausted",
              capture_retry_at_ms: expect.any(Number),
              input_tokens: 0,
              output_tokens: 0,
            });
            runWorkflowFixture("worker");
            const manager = await ManagerHost.connect(descriptor);
            expect(
              await manager.result(conversationId, String(sent.turnId)),
            ).toMatchObject({
              status: "failed",
              error: {
                code: "provider_quota_exhausted",
                retry_after_ms: 120000,
              },
            });
            const probes = await probeLog();
            const retrySignal = {
              code: "delegation_provider_retry_waiting",
              retryAfterSeconds: expect.any(Number),
            };
            const cli = fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            );
            const retry = { ...followup, operationId: "waiting-prompt" };
            await expect(conversations.send(retry)).rejects.toMatchObject(
              retrySignal,
            );
            const attempt = spawnSync(process.execPath, [cli, "send"], {
              input: JSON.stringify(retry),
              encoding: "utf8",
              timeout: 15000,
            });
            expect(attempt.status).toBe(1);
            expect(
              JSON.parse(attempt.stderr.trim().split("\n").at(-1) ?? ""),
            ).toMatchObject(retrySignal);
            const client = new Client({
              name: "waiting-worker",
              version: "1.0.0",
            });
            try {
              await client.connect(
                new StdioClientTransport({
                  command: process.execPath,
                  args: [
                    fileURLToPath(
                      new URL(
                        "../packages/mcps/dist/index.js",
                        import.meta.url,
                      ),
                    ),
                  ],
                  env: Object.fromEntries(
                    Object.entries(process.env).filter(
                      (pair): pair is [string, string] => pair[1] !== undefined,
                    ),
                  ),
                }),
              );
              expect(
                await client.callTool({
                  name: "send_conversation_message",
                  arguments: retry,
                }),
              ).toMatchObject({
                isError: true,
                structuredContent: retrySignal,
              });
            } finally {
              await client.close();
            }
            expect(await probeLog()).toBe(probes);
            expect(await readUsage()).toMatchObject({
              tokens: { charged: String(charged), reserved: "0" },
            });
            expect(await conversations.send(followup)).toEqual(sent);
            expect(await generations()).toBe(log);
            expect(
              (await readFile(join(root, "funded-refusals"), "utf8")).trim(),
            ).toBe("402");
            return;
          }
          if (deniedFollowup) {
            if (workflowWait) runWorkflowFixture("workflow");
            else if (failedFollowupProbe) await deplete("credits");
            else
              execFileSync(sentinelPython, [
                "-c",
                `import sys
from sentinel import Sentinel
db = Sentinel(sys.argv[1])
policy = dict(schema_version=1, id="stop-workers", scope=dict(type="project", id="fixture-project"),
              operation="delegation.openrouter.complete",
              rules=[dict(id="pause", effect="DENY", reason="Stop the next model request.",
                          when=dict(field="resource_id", op="exists"))])
saved = db.save_draft(policy)
db.publish(policy["id"], expected_generation=saved["draft_generation"])`,
                join(root, "sentinel.sqlite3"),
              ]);
            const sent = await conversations.send(followup);
            expect(sent).toMatchObject({
              status: "accepted",
              turnId: expect.any(String),
            });
            await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
              tokens: { charged: String(charged), reserved: "0" },
            });
            const checks = reviews();
            expect(new Set(checks.map(([hold]) => hold)).size).toBe(2);
            expect(checks.at(-1)).toEqual([expect.any(String), "DENY", 0]);
            if (failedFollowupProbe) {
              confirmQuotaDenial();
              const terminal = refusalReceipt(String(sent.turnId));
              expect(terminal).toMatchObject({
                status: "failed",
                input_tokens: 0,
                output_tokens: 0,
              });
              expect(terminal).not.toHaveProperty("provider_rejection");
            }
            expect(await conversations.send(followup)).toEqual(sent);
            expect(await generations()).toBe(log);
            return;
          }
          const unrelated = {
            ...followup,
            conversationId: "not-an-assignment",
            operationId: "unrelated",
          };
          await expect(conversations.send(unrelated)).rejects.toMatchObject({
            code: "not_found",
          });
          vi.stubEnv("CONDUCTOR_AUTHORITY", "another-workspace-authority");
          const otherScope = await openLocalConversationService();
          try {
            await expect(otherScope.send(followup)).rejects.toMatchObject({
              code: "not_found",
            });
          } finally {
            otherScope.close();
            vi.stubEnv("CONDUCTOR_AUTHORITY", undefined);
          }
          const manager = await ManagerHost.connect(descriptor);
          expect(
            await manager.send({ ...followup, operationId: "unfunded-direct" }),
          ).toMatchObject({
            status: "failed",
            error: { code: "delegation_spend_required" },
          });
          const original = ManagerHost.prototype.inspect;
          const mismatch = vi
            .spyOn(ManagerHost.prototype, "inspect")
            .mockImplementation(async function (this: ManagerHost, id) {
              const state = (await original.call(this, id)) as {
                delegation_spend?: Record<string, string>;
              };
              return {
                ...state,
                delegation_spend: {
                  ...state.delegation_spend,
                  assignment_attempt_id: "different-attempt",
                },
              };
            });
          try {
            await expect(
              conversations.send({ ...followup, operationId: "mismatch" }),
            ).rejects.toMatchObject({ code: "delegation_spend_required" });
          } finally {
            mismatch.mockRestore();
          }
          const key = join(root, "fixture-openrouter-key");
          // A changed key cannot supply the required account observation.
          // A valid but low balance must also fail before owner dispatch.
          const originalSend = ManagerHost.prototype.send;
          for (const [field, path, value, restore, reason] of [
            [
              "key",
              key,
              "different-provider-key",
              "disposable-funded-key",
              "invalid_request_context",
            ],
            ["credits", credits, "0.5", "3", "no_matching_allow"],
          ] as const) {
            if (field === "credits" && !checkCredits) continue;
            if (checkCredits) {
              await writeFile(path, value);
              const probe = vi.spyOn(ManagerHost.prototype, "send");
              try {
                await expect(
                  conversations.send({
                    ...followup,
                    operationId: `insufficient-${field}`,
                  }),
                ).rejects.toMatchObject({
                  code: "policy_denied",
                  decision: { reason },
                });
                expect(probe).not.toHaveBeenCalled();
              } finally {
                probe.mockRestore();
                await writeFile(path, restore);
              }
            }
            // Repeat the change after admission to exercise the private
            // owner's comparison with the reviewed fingerprint.
            const drift = vi
              .spyOn(ManagerHost.prototype, "send")
              .mockImplementationOnce(async function (
                this: ManagerHost,
                input,
              ) {
                await writeFile(path, field === "credits" ? "2" : value);
                return originalSend.call(this, input);
              });
            try {
              const refusal = await conversations.send({
                ...followup,
                operationId: `changed-${field}`,
              });
              expect(refusal, JSON.stringify(refusal)).toMatchObject({
                status: "failed",
                error: { code: "delegation_spend_required" },
              });
              await expect.poll(readUsage, { timeout: 30000 }).toMatchObject({
                tokens: { charged: String(charged), reserved: "0" },
              });
              expect(await generations()).toBe(log);
            } finally {
              drift.mockRestore();
              await writeFile(path, restore);
            }
          }
          const deliver = ManagerHost.prototype.send;
          const staleCatalog = vi
            .spyOn(ManagerHost.prototype, "send")
            .mockImplementationOnce(function (this: ManagerHost, input) {
              return deliver.call(this, {
                ...input,
                expectedMcpInventory: `sha256:${"0".repeat(64)}`,
              });
            });
          try {
            const attempt = { ...followup, operationId: "stale-catalog" };
            const current = conversations;
            await checkCatalogRefusal(() => current.send(attempt), charged);
          } finally {
            staleCatalog.mockRestore();
          }
          const sent = await conversations.send(followup);
          expect(sent, JSON.stringify(sent)).toMatchObject({
            status: "accepted",
            turnId: expect.any(String),
          });
          expect(sent.turnId).not.toBe(initial.turnId);
          await expect
            .poll(readUsage, { timeout: 30000 })
            .toMatchObject({ tokens: { reserved: "0" } });
          const all = await generations();
          const total = all.trim().split("\n").length * 10;
          expect(total).toBeGreaterThanOrEqual(charged + 20);
          if (creditFollowup) {
            const checks = reviews();
            const holds = [...new Set(checks.map(([hold]) => hold))];
            expect(holds).toHaveLength(2);
            // Each fixture generation spends ten tokens. Closing the listener
            // can stop an auxiliary request after review but before dispatch.
            // Only that final check may lack a corresponding generation.
            for (const [index, spent] of [charged, total - charged].entries()) {
              const approved = checks
                .filter(
                  ([hold, effect]) =>
                    hold === holds[index] && effect === "ALLOW",
                )
                .map(([, , prior]) => prior);
              const expected = Array.from(
                { length: spent / 10 },
                (_, i) => i * 10,
              );
              if (approved.at(-1) === spent) expected.push(spent);
              expect(approved).toEqual(expected);
            }
          }
          expect(await readUsage()).toMatchObject({
            tokens: { charged: String(total), reserved: "0" },
          });
          expect(await usage()).toMatchObject({ used_tokens: total });
          await expect
            .poll(() => service?.result(assignmentId), { timeout: 15000 })
            .toMatchObject({
              result: {
                outcome: "completed",
                report: "Offline task delivered",
                acknowledged: true,
              },
            });
          conversations.close();
          conversations = await openLocalConversationService();
          expect(await conversations.send(followup)).toEqual(sent);
          // A reported worker has no live listener to attest credits.
          // With key-only policy, admission reaches the group budget check.
          await expect(
            conversations.send({ ...followup, operationId: "excess-prompt" }),
          ).rejects.toMatchObject(
            checkCredits
              ? {
                  code: "policy_denied",
                  decision: { reason: "invalid_request_context" },
                }
              : { code: "delegation_group_tokens_exhausted" },
          );
          expect(await generations()).toBe(all);
          return;
        }
        if (depleted) {
          expect(rows).toHaveLength(1);
          const balances = await readFile(
            join(root, "funded-credit-reads"),
            "utf8",
          );
          expect(balances.trim().split("\n").map(Number)).toContain(
            poolFloor ? 1.5 : completionFloor ? 0.5 : 0,
          );
          if (!completionFloor) confirmQuotaDenial();
          const checks = reviews();
          expect(checks[0]).toEqual([expect.any(String), "ALLOW", 0]);
          expect(checks.slice(1)).toContainEqual([checks[0]?.[0], "DENY", 10]);
          expect(await readUsage()).toMatchObject({
            tokens: { charged: "10", reserved: "0" },
          });
          expect(await usage()).toMatchObject({ used_tokens: 10 });
          return;
        }
        if (variant === "funded OpenRouter exhausted") {
          expect(rows).toHaveLength(1);
          expect(await readUsage()).toMatchObject({
            tokens: { charged: "41", overage: "1" },
          });
          return;
        }
        expect(rows.length).toBeGreaterThanOrEqual(2);
        const probes = await readFile(join(root, "funded-quota-reads"), "utf8");
        expect(probes.trim().split("\n").length).toBeGreaterThanOrEqual(
          rows.length + 2,
        );
        expect(new Set(rows.map((row) => row.session)).size).toBe(1);
        expect(
          rows.some((row) =>
            row.tools.some((name: string) =>
              name.endsWith("submit_task_result"),
            ),
          ),
        ).toBe(true);
        if (capturedInvoice) {
          const member = admitted.members[0];
          if (
            !member?.assignmentId ||
            !member.childConversationId ||
            !member.turnId
          )
            throw new Error("The captured assignment is missing its receipt.");
          const assignmentId = member.assignmentId;
          await expect
            .poll(() => service?.result(assignmentId), { timeout: 15000 })
            .toMatchObject({
              result: {
                outcome: "completed",
                report: "Offline task delivered",
                carrierMessageId: expect.any(Number),
                acknowledged: true,
              },
            });
          expect(await readUsage()).toMatchObject({
            cost: { charged: "0.00", reserved: "0.04", remaining: "0.02" },
          });
          const manager = await ManagerHost.connect(descriptor);
          const turn = (await manager.result(
            member.childConversationId,
            member.turnId,
          )) as {
            observed_usage?: {
              native_session_id: string;
              native_input_id: string;
            };
          };
          if (!turn.observed_usage)
            throw new Error("Missing the captured native turn identity.");
          const invoice = {
            schema_version: 1,
            receipt_id: "funded-openrouter-bill",
            amount: "0.05",
            currency: "USD",
            native_thread_id: turn.observed_usage.native_session_id,
            native_turn_id: turn.observed_usage.native_input_id,
          };
          const posted = await post("conversation-turn-spend/cost", invoice);
          expect(posted).toMatchObject({
            status: 200,
            body: { amount: "0.05", decision_id: member.policyDecisionId },
          });
          expect(await post("conversation-turn-spend/cost", invoice)).toEqual(
            posted,
          );
          expect(
            await post("conversation-turn-spend/cost", {
              ...invoice,
              receipt_id: "second-router-bill",
            }),
          ).toMatchObject({ status: 409 });
          expect(await readUsage()).toMatchObject({
            cost: { charged: "0.05", reserved: "0.00", remaining: "0.01" },
          });
          const correct = (revision: number, amount: string) =>
            post("cost-usage/corrections", {
              schema_version: 1,
              receipt_id: invoice.receipt_id,
              decision_id: requireDecisionId(posted.body),
              currency: invoice.currency,
              correction_id: `router-bill-${revision}`,
              expected_revision: revision,
              amount,
              reason: "Reconcile the captured assignment invoice.",
              source_ref: "fixture-openrouter-invoice",
            });
          expect(await correct(0, "0.07")).toMatchObject({ status: 200 });
          expect(await readUsage()).toMatchObject({
            cost: { charged: "0.07", remaining: "0.00", overage: "0.01" },
          });
          expect(await correct(1, "0.03")).toMatchObject({ status: 200 });
        }
        const charged = String(10 * rows.length);
        expect(await readUsage()).toMatchObject({
          tokens: { charged, reserved: "0" },
        });
        service.close();
        service = await openLocalDelegationService();
        const replayed = await service.assignGroup(group);
        expect(replayed.members[0]?.turnId).toBe(admitted.members[0]?.turnId);
        expect(await readUsage()).toMatchObject({
          ...(capturedInvoice && {
            cost: {
              charged: "0.03",
              reserved: "0.00",
              remaining: "0.03",
              overage: "0.00",
            },
          }),
          tokens: { charged, reserved: "0" },
        });
        expect(await generations()).toBe(log);
        return;
      }
      if (noAgents) {
        const configure = (...flags: string[]) =>
          admin(
            "budget",
            "delegation-spend",
            "set",
            "fixture-project",
            "--group-tokens",
            nativePrompt ? "100" : "70",
            "--turn-tokens",
            "40",
            "--meter",
            "fixture-meter",
            "--reason",
            "Restrict opaque native child usage",
            ...flags,
          );
        expect(
          JSON.parse(
            configure(
              "--require-no-background-agents",
              ...(noGoals ? ["--require-no-goals"] : []),
              ...(nativeForecasts
                ? [
                    "--estimate-source",
                    "plan",
                    "--turn-cost",
                    "0.04",
                    "--group-cost",
                    "0.15",
                    "--currency",
                    "USD",
                  ]
                : []),
            ),
          ),
        ).toMatchObject({
          require_no_background_agents: true,
          ...(noGoals && { require_no_goals: true }),
        });
        const target = request.assignments[0];
        if (!target) throw new Error("Expected a native assignment target.");
        const single = (
          operationId: string,
          limit?: number,
          restricted = noGoals,
        ) => ({
          operationId,
          concurrency: 1,
          assignments: [
            {
              ...target,
              ...(limit !== undefined && { maxBackgroundAgents: limit }),
              ...(restricted && { disableGoals: true as const }),
            },
          ],
        });
        if (nativePrompt) {
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE", "40");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_ACTOR", "fixture-meter");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_TOKEN", sentinel.meter);
          const group = {
            ...single("native-prompt", 0),
            assignments: [
              {
                ...target,
                model: "gpt-5.4",
                maxBackgroundAgents: 0,
                disableGoals: true as const,
                objective: "Check the retained assignment",
              },
            ],
          };
          const groupUsage = () =>
            service?.groupUsage({ groupId: group.operationId });
          const file = join(root, "model-requests.jsonl");
          const requests = async () =>
            (await readFile(file, "utf8"))
              .trim()
              .split("\n")
              .map((line) => JSON.parse(line));
          const observed = (name: string) =>
            expect
              .poll(
                () => readFile(join(root, name), "utf8").catch(() => null),
                { timeout: 15000 },
              )
              .toBe("");
          const hold = join(root, "hold-launch-turn");
          await writeFile(join(root, "check-launch-inputs"), "");
          let promptReceipt:
            | { childConversationId: string; turnId: string }
            | undefined;
          await writeFile(join(root, "check-assignment-steering"), "");
          if (nativeTool)
            await writeFile(join(root, "check-assignment-tool"), "");
          if (nativeForecasts) {
            vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE", "0.05");
            vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_CURRENCY", "USD");
            const waiting = await service.assignGroup(group);
            const initial = waiting.members[0]?.error?.estimateSubject;
            expect(initial).toMatchObject({
              operation: "delegation.assign",
              source: "plan",
              estimate: {
                tokens: 40,
                cost: { amount: "0.04", currency: "USD" },
              },
            });
            if (!initial?.estimate)
              throw new Error("Missing assignment forecast.");
            expect(
              await attest("initial-prompt", initial, windowStart),
            ).toMatchObject({ status: 200 });
          }
          await writeFile(hold, "");
          try {
            const member = (await service.assignGroup(group)).members[0];
            if (!member?.childConversationId || !member.turnId)
              throw new Error(JSON.stringify(member));
            await expect
              .poll(() => requests().catch(() => []), { timeout: 20000 })
              .toHaveLength(1);
            conversations = await openLocalConversationService();
            const guide = {
              action: "steer" as const,
              operationId: "guide-native",
              turnId: member.turnId,
              conversationId: member.childConversationId,
              text: "Include the original assignment evidence",
            };
            promptReceipt = {
              childConversationId: guide.conversationId,
              turnId: guide.turnId,
            };
            const dispatch = {
              conversationId: guide.conversationId,
              queueOperationId: guide.operationId,
              operationId: "dispatch-native-guide",
            };
            if (nativeTool) {
              const observer = await ManagerHost.connect(descriptor);
              await vi.waitFor(
                async () =>
                  expect(
                    await observer.inspect(guide.conversationId),
                  ).toMatchObject({
                    queue: { running_tools: [expect.anything()] },
                  }),
                { timeout: process.platform === "win32" ? 25_000 : 8_000 },
              );
              if (nativeMcp) await observed("assignment-mcp-started");
              const pending = await conversations.control({
                ...guide,
                action: "queue",
                mode: "next_tool_completion",
              });
              expect(pending, JSON.stringify(pending)).toMatchObject({
                status: "accepted",
                queueId: expect.any(String),
              });
              await expect(
                conversations.dispatchQueue(dispatch),
              ).rejects.toMatchObject({ code: "queue_waiting_tools" });
              expect(await groupUsage()).toMatchObject({
                tokens: { charged: "0", reserved: "40" },
              });
              expect(await requests()).toHaveLength(1);
              await writeFile(join(workspace, ".tool-ready"), "");
            }
            await observed("assignment-output-started");
            if (nativeForecasts) {
              const subject = await requireForecast(
                conversations.dispatchQueue(dispatch),
              );
              expect(subject).toMatchObject({
                operation: "conversation.queue_dispatch",
                source: "plan",
                estimate: {
                  tokens: 40,
                  cost: { amount: "0.05", currency: "USD" },
                },
              });
              expect(
                await attest(
                  "other-price",
                  {
                    ...subject,
                    estimate: {
                      tokens: 40,
                      cost: { amount: "0.04", currency: "USD" },
                    },
                  },
                  windowStart,
                ),
              ).toMatchObject({ status: 200 });
              expect(
                await requireForecast(conversations.dispatchQueue(dispatch)),
              ).toEqual(subject);
              expect(await groupUsage()).toMatchObject({
                tokens: { charged: "0", reserved: "40" },
                cost: { charged: "0.00", reserved: "0.04", remaining: "0.11" },
              });
              expect(await requests()).toHaveLength(2);
              expect(
                await attest("queued-prompt", subject, windowStart),
              ).toMatchObject({ status: 200 });
              conversations.close();
              conversations = await openLocalConversationService();
            }
            const deliver = () =>
              nativeTool
                ? conversations?.dispatchQueue(dispatch)
                : conversations?.control(guide);
            const result = await deliver();
            expect(result, JSON.stringify(result)).toMatchObject({
              status: nativeTool ? "accepted" : "completed",
            });
            conversations.close();
            conversations = await openLocalConversationService();
            expect(await deliver()).toEqual(result);
            expect(await groupUsage()).toMatchObject({
              tokens: { charged: "0", reserved: "80" },
            });
            if (nativeForecasts)
              expect(await groupUsage()).toMatchObject({
                cost: { charged: "0.00", reserved: "0.09", remaining: "0.06" },
              });
            const excess = { ...guide, operationId: "excess-native" };
            if (nativeForecasts) {
              const subject = await requireForecast(
                conversations.control(excess),
              );
              expect(
                await attest("excess-prompt", subject, windowStart),
              ).toMatchObject({ status: 200 });
            }
            await expect(conversations.control(excess)).rejects.toMatchObject({
              code: "delegation_group_tokens_exhausted",
            });
            // Codex cancels the interrupted stream before it receives a usage event.
            await observed("prompt-cancelled");
            await observed("guided-output-started");
            const received = readFile(join(root, "completed-usage"), "utf8");
            if (nativeTool) expect(await received).toBe("26\n");
            else
              await expect(received).rejects.toHaveProperty("code", "ENOENT");
          } finally {
            await unlink(hold);
          }
          await expect
            .poll(groupUsage, { timeout: 30000 })
            .toMatchObject({ tokens: { reserved: "0" } });
          expect(await readFile(join(root, "completed-usage"), "utf8")).toBe(
            nativeTool ? "26\n26\n" : "26\n",
          );
          if (nativeTool)
            expect((await requests())[1]).toMatchObject({
              toolCompleted: true,
            });
          if (nativeForecasts) {
            if (!promptReceipt)
              throw new Error("Missing native assignment receipt.");
            expect(await groupUsage()).toMatchObject({
              cost: { charged: "0.00", reserved: "0.09", remaining: "0.06" },
            });
            const nativeOwner = await ManagerHost.connect(descriptor);
            const invoice = await bill(
              nativeOwner,
              promptReceipt,
              "guided-prompt",
              "0.07",
            );
            expect(await groupUsage()).toMatchObject({
              cost: { charged: "0.07", reserved: "0.00", remaining: "0.08" },
            });
            await invoice.correct(0, "0.06");
            expect(await groupUsage()).toMatchObject({
              cost: { charged: "0.06", reserved: "0.00", remaining: "0.09" },
            });
          }
          const total = nativeTool ? 52 : 26;
          expect(await groupUsage()).toMatchObject({
            tokens: { charged: String(total), reserved: "0" },
          });
          expect(await usage()).toMatchObject({ used_tokens: total });
          expect((await requests()).map((entry) => entry.guidance)).toEqual(
            nativeTool ? [0, 0, 1] : [0, 1],
          );
          return;
        }
        if (nativeRefusal) {
          const group = {
            operationId: "native-refusal",
            concurrency: 1,
            assignments: [
              {
                ...target,
                maxBackgroundAgents: 0,
                disableGoals: true as const,
                model: "gpt-5.4",
                objective: "capacity-worker",
              },
              {
                ...target,
                maxBackgroundAgents: 0,
                disableGoals: true as const,
                model: "gpt-5.4",
                objective: "second review",
              },
            ],
          };
          const admitted = await service.assignGroup(group);
          expect(admitted.members[0], JSON.stringify(admitted)).toMatchObject({
            status: "completed",
            turnId: expect.any(String),
          });
          await expect
            .poll(
              async () => service?.groupUsage({ groupId: group.operationId }),
              { timeout: 30000 },
            )
            .toMatchObject({
              requireNoBackgroundAgents: true,
              requireNoGoals: true,
              tokens: { charged: "78", reserved: "0", overage: "8" },
            });
          expect(
            JSON.parse(
              await readFile(join(root, "capacity-worker.json"), "utf8"),
            ),
          ).toEqual([
            expect.stringContaining("unsupported call"),
            expect.stringContaining("unsupported call"),
          ]);
          expect(await usage()).toMatchObject({ used_tokens: 78 });
          service.close();
          service = await openLocalDelegationService();
          const replayed = await service.assignGroup(group);
          expect(replayed.members[0]?.turnId).toBe(admitted.members[0]?.turnId);
          expect(replayed.members[1]).toMatchObject({
            status: "failed",
            error: { code: "delegation_group_tokens_exhausted" },
          });
          expect(await service.assignGroup(group)).toEqual(replayed);
          expect(agentChecks).toEqual([0, 0, 0]);
          expect(goalChecks).toEqual([true, true, true]);
          return;
        }
        for (const limited of [single("no-pin"), single("allow-one", 1)]) {
          await expect(service.assignGroup(limited)).rejects.toMatchObject({
            code: "policy_denied",
            decision: {
              reason: "delegation_group_background_agents_must_be_disabled",
            },
          });
        }
        if (noGoals)
          await expect(
            service.assignGroup(single("unrestricted-goals", 0, false)),
          ).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "delegation_group_goals_must_be_disabled" },
          });
        expect(agentChecks).toEqual([]);
        await expect(
          readFile(join(native, "creations.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        const refused = single("changed-prompt", 0);
        changeLimit = "replace";
        const result = await service.assignGroup(refused);
        expect(result.members[0]).toMatchObject({
          status: "failed",
          error: { code: "funded_initial_send_unsubmitted" },
        });
        expect(agentChecks).toEqual([0, 0, 0]);
        await expect(
          readFile(join(native, "turns.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        await vi.waitFor(
          async () => {
            expect(
              await service?.groupUsage({ groupId: refused.operationId }),
            ).toMatchObject({
              requireNoBackgroundAgents: true,
              tokens: { charged: "0", reserved: "0" },
            });
          },
          { timeout: 14000 },
        );
        changeLimit = undefined;
        const guarded = single("guarded", 0);
        const accepted = await service.assignGroup(guarded);
        expect(accepted.members[0]).toMatchObject({
          status: "completed",
          turnId: expect.any(String),
        });
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 14000 },
        );
        configure();
        service.close();
        service = await openLocalDelegationService();
        expect(await service.assignGroup(guarded)).toEqual(accepted);
        expect(
          await service.groupUsage({ groupId: guarded.operationId }),
        ).toMatchObject({
          requireNoBackgroundAgents: true,
          ...(noGoals && { requireNoGoals: true }),
          tokens: { charged: "28", reserved: "0", remaining: "42" },
        });
        expect(agentChecks).toEqual([0, 0, 0, 0, 0, 0]);
        if (noGoals) expect(goalChecks).toEqual(Array(6).fill(true));
        expect(
          (await readFile(join(native, "multi-agent.jsonl"), "utf8"))
            .trim()
            .split(/\r?\n/),
        ).toEqual(["false", "false"]);
        if (!noGoals) {
          // This group has no project-wide restriction. The assignment still
          // opted into a zero limit and the owner must prove it at the prompt.
          changeLimit = "omit";
          const optional = single("voluntary-zero", 0);
          const denied = await service.assignGroup(optional);
          expect(denied.members[0]).toMatchObject({
            status: "failed",
            error: { code: "funded_initial_send_unsubmitted" },
          });
          expect(agentChecks.slice(6)).toEqual([0, 0, 0]);
          await vi.waitFor(
            async () => {
              const balance = await service?.groupUsage({
                groupId: optional.operationId,
              });
              expect(balance?.requireNoBackgroundAgents).toBeUndefined();
              expect(balance?.tokens).toMatchObject({
                charged: "0",
                reserved: "0",
              });
            },
            { timeout: 14_000 },
          );
        }
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split(/\r?\n/),
        ).toHaveLength(1);
        return;
      }
      if (nativePayerFence) {
        const target = request.assignments[0];
        if (!target) throw new Error("Expected a native assignment target.");
        const only = { ...request, concurrency: 1, assignments: [target] };
        const { scope } = await openWorkspaceScope(workspace);
        const scopeId = hash(scope);
        const statuses: number[] = [];
        let attemptStandaloneFirst = false;
        checkEnrollment = async (proof, phase) => {
          if (phase !== (attemptStandaloneFirst ? "before" : "after")) return;
          const enrolled = await fetch(
            `${sentinel.url}/v1/conversation-turn-spend/payer/enroll`,
            {
              method: "POST",
              headers: {
                authorization: `Bearer ${sentinel.operator}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({
                payer_owner_id: proof.payer_owner_id,
                scope: scopeId,
                expected_project_id: "fixture-project",
                ...proof.native_binding,
              }),
            },
          );
          statuses.push(enrolled.status);
          await enrolled.text();
        };
        const first = await service.assignGroup(only);
        expect(first.members[0]).toMatchObject({
          status: "completed",
          turnId: expect.any(String),
        });
        expect(statuses).toEqual([409]);
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 14_000 },
        );
        attemptStandaloneFirst = true;
        const later = { ...only, operationId: "competing-native-payer" };
        const refused = await service.assignGroup(later);
        expect(statuses).toEqual([409, 200]);
        expect(refused.members[0]).toMatchObject({
          status: "failed",
          error: { code: "funded_initial_send_unsubmitted" },
        });
        const nativeOwner = await ManagerHost.connect(descriptor);
        const policy = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "fixture-actor",
          token: sentinel.client,
        });
        await vi.waitFor(
          async () =>
            expect(
              await policy.pendingDelegationSpend(
                scopeId,
                nativeOwner.routeId,
                "",
              ),
            ).toMatchObject({ reservations: [] }),
          { timeout: 14_000 },
        );
        expect(await service.assignGroup(later)).toEqual(refused);
        expect(await usage()).toMatchObject({ used_tokens: 28 });
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        return;
      }
      if (requestedLimit) {
        let approvalId: string | undefined;
        try {
          await service.assignGroup(request);
        } catch (error) {
          if (!(error instanceof SentinelPolicyError)) throw error;
          expect(error.code).toBe("policy_approval_required");
          approvalId = error.decision?.approval_id;
        }
        if (!approvalId)
          throw new Error("Expected review of the group's token cap.");
        expect(await usage()).toMatchObject({ used_tokens: 0 });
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
        service.close();
        vi.stubEnv(
          "CONDUCTOR_SENTINEL_APPROVAL_OPERATION",
          request.operationId,
        );
        vi.stubEnv("CONDUCTOR_SENTINEL_APPROVAL_ID", approvalId);
        service = await openLocalDelegationService();
        await expect(
          service.assignGroup({ ...request, spendingLimit: { tokens: 61 } }),
        ).rejects.toBeInstanceOf(SentinelPolicyError);
      }
      if (replacementRecovery) {
        const target = request.assignments[0];
        if (!target) throw new Error("Expected a funded replacement target.");
        const { assignmentId, attemptId } =
          (await service.assignGroup(request)).members[0] ?? {};
        if (!assignmentId || !attemptId)
          throw new Error("Expected a metered assignment.");
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 14_000 },
        );
        const nativeOwner = await ManagerHost.connect(descriptor);
        const original = (await nativeOwner.inspectDelegation(
          assignmentId,
        )) as {
          control_revision: string;
        };
        expect(original.control_revision).toMatch(/^sha256:[a-f0-9]{64}$/u);
        expect(
          await service.cancelAssignment({
            operationId: "settle-before-replacement",
            assignmentId,
            attemptId,
          }),
        ).toMatchObject({ status: "completed", assignmentStatus: "cancelled" });
        expect(await nativeOwner.inspectDelegation(assignmentId)).toMatchObject(
          {
            control_revision: expect.not.stringMatching(
              original.control_revision,
            ),
          },
        );

        const replacement = {
          ...target,
          assignmentId,
          attemptId,
          operationId: "funding-replacement",
        };
        const { scope } = await openWorkspaceScope(workspace);
        const policy = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "fixture-actor",
          token: sentinel.client,
        });
        const pending = () =>
          policy.pendingDelegationSpend(hash(scope), nativeOwner.routeId, "");
        if (lineage) {
          const turns = async () =>
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n");
          const previous = (await nativeOwner.inspectDelegation(
            assignmentId,
          )) as {
            execution_id: string;
            turn_id: string;
            control_revision: string;
          };
          // Funding is optional for new assignments here. An existing funded
          // worker must still carry its own group's allowance into a retry.
          for (const spendReservationId of [undefined, "wrong-hold"]) {
            const attempt = {
              ...target,
              operationId: spendReservationId ? "copied" : "omitted",
              spendReservationId,
              replacement: {
                assignmentId,
                attemptId,
                conversationId: previous.execution_id,
                turnId: previous.turn_id,
                expectedControlRevision: previous.control_revision,
              },
            };
            const refused = await nativeOwner.delegateConversation(attempt);
            expect(refused).toMatchObject({
              status: "failed",
              error: { code: "delegation_spend_required" },
            });
            expect(await nativeOwner.delegateConversation(attempt)).toEqual(
              refused,
            );
          }
          expect(await turns()).toHaveLength(1);
          const accepted = await service.reassign(replacement);
          expect(accepted).toMatchObject({ status: "completed" });
          service.close();
          service = await openLocalDelegationService();
          expect(await service.reassign(replacement)).toEqual(accepted);
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({ used_tokens: 56 }),
            { timeout: 14_000 },
          );
          expect(await turns()).toHaveLength(2);
          expect(await pending()).toMatchObject({ reservations: [] });
          return;
        }
        let expectedError: string;
        let originalRefusal:
          | Awaited<ReturnType<typeof service.reassign>>
          | undefined;
        if (interruptedReservation) {
          expectedError = "authority_revoked";
          const reserve = SentinelPolicy.prototype.reserveDelegationCapacity;
          let original:
            | Parameters<SentinelPolicy["reserveDelegationCapacity"]>[0]
            | undefined;
          const interrupted = vi
            .spyOn(SentinelPolicy.prototype, "reserveDelegationCapacity")
            .mockImplementationOnce(async function (
              this: SentinelPolicy,
              input,
            ) {
              original = input;
              if (!delayedReservation)
                expect(await reserve.call(this, input)).toMatchObject({
                  state: "reserved",
                });
              throw new SentinelPolicyError(
                "policy_unavailable",
                "Fixture interrupted the reservation response.",
              );
            });
          const handoff = vi.spyOn(
            ManagerHost.prototype,
            "delegateConversation",
          );
          try {
            await expect(
              service.reassign(replacement, () => true),
            ).rejects.toMatchObject({ code: "policy_unavailable" });
            expect((await pending())?.reservations).toHaveLength(
              delayedReservation ? 0 : 1,
            );
            service.close();
            service = await openLocalDelegationService();
            originalRefusal = await service.reassign(replacement, () => false);
            expect(handoff).not.toHaveBeenCalled();
            if (delayedReservation) {
              if (!original)
                throw new Error("Expected a retained reserve request.");
              expect(await reserve.call(policy, original)).toMatchObject({
                state: "unsubmitted",
              });
            }
          } finally {
            interrupted.mockRestore();
            handoff.mockRestore();
          }
        } else if (revokedHandoff) {
          expectedError = "authority_revoked";
          const reserve = SentinelPolicy.prototype.reserveDelegationCapacity;
          let canDispatch = true;
          const afterReserve = vi
            .spyOn(SentinelPolicy.prototype, "reserveDelegationCapacity")
            .mockImplementationOnce(async function (
              this: SentinelPolicy,
              input,
            ) {
              const reservation = await reserve.call(this, input);
              expect(reservation).toMatchObject({
                state: "reserved",
                spend_reservation_id: expect.any(String),
              });
              if (classified) await writeFile(routeFile, '{"workspaces":[]}');
              else canDispatch = false;
              return reservation;
            });
          const settle = SentinelPolicy.prototype.settleDelegationCapacity;
          const interrupted = vi
            .spyOn(SentinelPolicy.prototype, "settleDelegationCapacity")
            .mockImplementation(async function (this: SentinelPolicy, input) {
              if (input.before_dispatch)
                throw new SentinelPolicyError(
                  "policy_unavailable",
                  "Fixture stopped before sending the seal.",
                );
              return settle.call(this, input);
            });
          const handoff = vi.spyOn(
            ManagerHost.prototype,
            "delegateConversation",
          );
          try {
            await expect(
              service.reassign(
                replacement,
                classified ? undefined : () => canDispatch,
              ),
            ).rejects.toMatchObject({
              code: classified
                ? "data_classification_denied"
                : "authority_revoked",
            });
            expect(afterReserve).toHaveBeenCalledOnce();
            expect(interrupted).toHaveBeenCalledWith(
              expect.objectContaining({ before_dispatch: true }),
            );
            expect(handoff).not.toHaveBeenCalled();
            expect((await pending())?.reservations).toHaveLength(1);
          } finally {
            afterReserve.mockRestore();
            interrupted.mockRestore();
            handoff.mockRestore();
          }
        } else {
          expectedError = "state_changed";
          const inspect = ManagerHost.prototype.inspectDelegation;
          const stale = vi
            .spyOn(ManagerHost.prototype, "inspectDelegation")
            .mockImplementation(async function (this: ManagerHost, id, signal) {
              const task = await inspect.call(this, id, signal);
              return id === assignmentId && task && typeof task === "object"
                ? { ...task, control_revision: original.control_revision }
                : task;
            });
          const launch = ManagerHost.prototype.delegateConversation;
          let fundedAttempt:
            | { sourceOperationId: string; reservationId: string }
            | undefined;
          const handoff = vi
            .spyOn(ManagerHost.prototype, "delegateConversation")
            .mockImplementationOnce(async function (this: ManagerHost, input) {
              if (!input.spendReservationId)
                throw new Error("Expected the replacement to reserve funding.");
              fundedAttempt = {
                sourceOperationId: input.operationId,
                reservationId: input.spendReservationId,
              };
              expect(await pending()).toMatchObject({
                reservations: [
                  {
                    id: input.spendReservationId,
                    attempt_key: input.operationId,
                  },
                ],
              });
              return launch.call(this, input);
            });
          const refusal = await service.reassign(replacement).finally(() => {
            stale.mockRestore();
            handoff.mockRestore();
          });
          originalRefusal = refusal;
          expect(refusal).toMatchObject({
            status: "failed",
            error: { code: "state_changed" },
          });
          if (!fundedAttempt)
            throw new Error("Expected the exact refused reservation.");
          expect(
            await nativeOwner.inspectDelegationSpend(fundedAttempt),
          ).toMatchObject({
            status: "unsubmitted",
            attempt_key: fundedAttempt.sourceOperationId,
            reservation_id: fundedAttempt.reservationId,
          });
        }
        service.close();
        service = await openLocalDelegationService();
        await vi.waitFor(
          async () =>
            expect(await pending()).toMatchObject({ reservations: [] }),
          { timeout: 14_000 },
        );
        const recovered = await service.reassign(replacement);
        expect(recovered).toMatchObject({
          status: "failed",
          error: { code: expectedError },
        });
        if (originalRefusal) expect(recovered).toEqual(originalRefusal);
        expect(await service.reassign(replacement)).toEqual(recovered);
        expect(await usage()).toMatchObject({ used_tokens: 28 });
        expect(
          (await readFile(join(native, "creations.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        if (classified) await restoreRoute();
        const fresh = await service.assignGroup({
          ...request,
          operationId: "reuse-refused-funding",
        });
        expect(fresh.members[0]).toMatchObject({ status: "completed" });
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 56 }),
          { timeout: 14_000 },
        );
        return;
      }
      if (initialForecasts) {
        const target = request.assignments[0];
        if (!target) throw new Error("Expected a funded forecast target.");
        const group = {
          ...request,
          operationId: "forecast-group",
          assignments: [target],
        };
        const waiting = await service.assignGroup(group);
        const forecast = waiting.members[0]?.error?.estimateSubject;
        expect(waiting.members[0]).toMatchObject({
          status: "queued",
          error: {
            code: "budget_estimate_unverified",
            estimateSubject: {
              source: "plan",
              operation: "delegation.assign",
              intent_digest: expect.any(String),
              estimate: {
                tokens: 40,
                cost: { amount: "0.04", currency: "USD" },
              },
            },
          },
        });
        if (!forecast?.estimate)
          throw new Error("Missing the exact assignment forecast.");
        expect(
          await attest(
            "different-cost",
            {
              ...forecast,
              estimate: {
                tokens: 40,
                cost: { amount: "0.05", currency: "USD" },
              },
            },
            windowStart,
          ),
        ).toMatchObject({ status: 200 });
        service.close();
        service = await openLocalDelegationService();
        expect(await service.assignGroup(group)).toEqual(waiting);
        await expect(
          readFile(join(native, "creations.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        expect(
          await attest("original-assignment", forecast, windowStart),
        ).toMatchObject({ status: 200 });
        replaceForecast = async () => {
          await writeFile(advanceWindow, "");
          expect(
            await attest(
              "newer-report-for-old-reservation",
              forecast,
              windowStart + 61_000,
            ),
          ).toMatchObject({ status: 200 });
        };
        const dispatch = ManagerHost.prototype.delegateConversation;
        const delay = vi
          .spyOn(ManagerHost.prototype, "delegateConversation")
          .mockImplementationOnce(function (this: ManagerHost, input) {
            cutoffKey = input.operationId;
            return dispatch.call(this, input);
          });
        const refused = await service.assignGroup(group);
        delay.mockRestore();
        expect(refused.members[0]).toMatchObject({
          status: "failed",
          error: { code: "funded_initial_send_unsubmitted" },
        });
        expect(cutoffChecks).toBe(3);
        expect(cutoffStatus).toBe(409);
        expect(cutoffCode).toBe("budget_estimate_invalidated");
        await expect(
          readFile(join(native, "turns.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        const { scope } = await openWorkspaceScope(workspace);
        const nativeOwner = await ManagerHost.connect(descriptor);
        const policy = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "fixture-actor",
          token: sentinel.client,
        });
        await vi.waitFor(
          async () =>
            expect(
              await policy.pendingDelegationSpend(
                hash(scope),
                nativeOwner.routeId,
                "",
              ),
            ).toMatchObject({ reservations: [] }),
          { timeout: 14_000 },
        );
        expect(await service.assignGroup(group)).toEqual(refused);
        const retry = { ...group, operationId: "new-forecast-group" };
        const next = await service.assignGroup(retry);
        const nextForecast = next.members[0]?.error?.estimateSubject;
        if (!nextForecast?.estimate)
          throw new Error("Expected a new forecast subject.");
        expect(nextForecast.intent_digest).not.toBe(forecast.intent_digest);
        expect(
          await attest("fresh-assignment", nextForecast, windowStart + 61_000),
        ).toMatchObject({ status: 200 });
        const pending = policy.pendingDelegationSpend.bind(policy);
        const sweep = vi
          .spyOn(SentinelPolicy.prototype, "pendingDelegationSpend")
          .mockResolvedValue({ reservations: [], next_after: "" });
        resumeSpendSweep = () => sweep.mockRestore();
        const admitted = await service.assignGroup(retry);
        expect(admitted.members[0]).toMatchObject({
          status: "completed",
          turnId: expect.any(String),
        });
        const {
          assignmentId,
          attemptId,
          childConversationId: conversationId,
          turnId,
        } = admitted.members[0] ?? {};
        if (!assignmentId || !attemptId || !conversationId || !turnId)
          throw new Error("Expected the settled assignment identity.");
        await vi.waitFor(
          async () =>
            expect(
              await nativeOwner.result(conversationId, turnId),
            ).toMatchObject({
              status: "completed",
            }),
          { timeout: 14_000 },
        );
        expect(await service.assignGroup(retry)).toEqual(admitted);
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);

        expect(
          await service.cancelAssignment({
            operationId: "settle-unreported-assignment",
            assignmentId,
            attemptId,
          }),
        ).toMatchObject({
          status: "completed",
          assignmentStatus: "cancelled",
          executionOutcome: "completed",
        });
        const replacement = {
          ...target,
          operationId: "forecast-replacement",
          assignmentId,
          attemptId,
        };
        const replacementForecast = await requireForecast(
          service.reassign(replacement),
        );
        expect(replacementForecast.operation).toBe("delegation.reassign");
        expect(replacementForecast.intent_digest).not.toBe(
          nextForecast.intent_digest,
        );
        expect(replacementForecast.estimate).toEqual(nextForecast.estimate);
        expect(
          await attest(
            "replacement",
            replacementForecast,
            windowStart + 61_000,
          ),
        ).toMatchObject({ status: 200 });
        const before = await pending(hash(scope), nativeOwner.routeId, "");
        const original = before?.reservations[0];
        if (!original || before.reservations.length !== 1)
          throw new Error("Expected one unsettled predecessor reservation.");
        const inspect = ManagerHost.prototype.inspectDelegationSpend;
        const unavailable = vi
          .spyOn(ManagerHost.prototype, "inspectDelegationSpend")
          .mockImplementation(function (this: ManagerHost, input) {
            return input
              ? Promise.resolve({
                  schema: "orchestration-mcp/delegated-token-usage-1",
                  status: "pending",
                })
              : inspect.call(this, input);
          });
        try {
          await expect(service.reassign(replacement)).rejects.toMatchObject({
            code: "delegation_spend_waiting",
          });
          expect(unavailable).toHaveBeenCalledWith({
            sourceOperationId: original.attempt_key,
            reservationId: original.id,
          });
        } finally {
          unavailable.mockRestore();
        }
        expect(await pending(hash(scope), nativeOwner.routeId, "")).toEqual(
          before,
        );
        expect(await usage()).toMatchObject({ used_tokens: 0 });
        service.close();
        service = await openLocalDelegationService();
        const replaced = await service.reassign(replacement);
        expect(replaced).toMatchObject({
          status: "completed",
          previousAssignmentId: assignmentId,
          previousAttemptId: attemptId,
        });
        expect(await usage()).toMatchObject({ used_tokens: 28 });
        resumeSpendSweep();
        resumeSpendSweep = undefined;
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 56 }),
          { timeout: 14_000 },
        );
        expect(await service.reassign(replacement)).toEqual(replaced);
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(2);
        return;
      }
      if (queuedPrompt) {
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE", "40");
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_ACTOR", "fixture-meter");
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_TOKEN", sentinel.meter);
        const groupUsage = () =>
          service?.groupUsage({ groupId: request.operationId });
        const sent = () => readFile(join(native, "steering.jsonl"), "utf8");
        try {
          const result = await service.assignGroup(request);
          const member = result.members[0];
          if (!member?.childConversationId || !member.turnId)
            throw new Error(JSON.stringify(result));
          const conversationId = member.childConversationId;
          const target = { conversationId, turnId: member.turnId };
          const observer = await ManagerHost.connect(descriptor);
          await vi.waitFor(
            async () =>
              expect(await observer.inspect(conversationId)).toMatchObject({
                active_turn: { turn_id: member.turnId },
                queue: { running_tools: [expect.anything()] },
              }),
            { timeout: 8000 },
          );
          conversations = await openLocalConversationService();
          const queueOperationId = "assignment-guidance";
          const pending = await conversations.control({
            ...target,
            action: "queue",
            mode: "next_tool_completion",
            operationId: queueOperationId,
            text: "Review the tool output before reporting",
          });
          expect(pending, JSON.stringify(pending)).toMatchObject({
            status: "accepted",
            queueId: expect.any(String),
          });
          const queueId = pending.queueId;
          if (!queueId) throw new Error("Missing guarded queue receipt");
          const dispatch = {
            conversationId,
            queueOperationId,
            operationId: "guide-after-tool",
          };
          await expect(
            conversations.dispatchQueue(dispatch),
          ).rejects.toMatchObject({ code: "queue_waiting_tools" });
          expect(await groupUsage()).toMatchObject({
            tokens: { reserved: "40" },
          });
          await expect(sent()).rejects.toMatchObject({ code: "ENOENT" });
          await writeFile(join(root, "complete-first-tool"), "");
          await vi.waitFor(
            async () =>
              expect(
                await observer.inspectQueueAdmission(conversationId, queueId),
              ).toMatchObject({
                ready: true,
                tool_completion: { turn_id: member.turnId },
              }),
            { timeout: 8000 },
          );
          const delivered = await conversations.dispatchQueue(dispatch);
          expect(delivered, JSON.stringify(delivered)).toMatchObject({
            status: "accepted",
            turnId: member.turnId,
          });
          conversations.close();
          conversations = await openLocalConversationService();
          expect(await conversations.dispatchQueue(dispatch)).toEqual(
            delivered,
          );
          expect(await groupUsage()).toMatchObject({
            tokens: { charged: "0", reserved: "80" },
          });
          expect((await sent()).trim().split("\n")).toHaveLength(1);
        } finally {
          await writeFile(join(root, "release-first-turn"), "");
        }
        await expect
          .poll(groupUsage, { timeout: 20000 })
          .toMatchObject({ tokens: { charged: "35", reserved: "0" } });
        expect(await usage()).toMatchObject({ used_tokens: 35 });
        return;
      }
      if (steeringForecasts) {
        const waiting = await service.assignGroup(request);
        const initial = waiting.members[0]?.error?.estimateSubject;
        if (!initial?.estimate)
          throw new Error("Expected the assignment forecast.");
        expect(await attest("initial", initial, windowStart)).toMatchObject({
          status: 200,
        });
        const assignment = (await service.assignGroup(request)).members[0];
        const conversationId = assignment?.childConversationId;
        if (!conversationId)
          throw new Error("Expected the funded conversation.");
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 14_000 },
        );

        const nativeOwner = await ManagerHost.connect(descriptor);
        const { scope } = await openWorkspaceScope(workspace);
        const policy = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "fixture-actor",
          token: sentinel.client,
        });
        const open = () =>
          ConversationService.open({
            owner: nativeOwner,
            workspace,
            stateDirectory: join(root, "steering-conductor"),
            scopedConversationOwner: true,
            policy,
            turnSpend: {
              policy,
              estimateTokens: 40,
              estimateCost: { amount: "0.04", currency: "USD" },
              meterActor: "fixture-meter",
              meterToken: sentinel.meter,
            },
          });
        conversations = await open();
        const start = {
          conversationId,
          operationId: "active-root",
          text: "metered:first",
        };
        const sendForecast = await requireForecast(conversations.send(start));
        expect(await attest("root", sendForecast, windowStart)).toMatchObject({
          status: 200,
        });
        const active = await conversations.send(start);
        if (!active.turnId) throw new Error("Expected an active metered turn.");
        const steer = {
          action: "steer" as const,
          conversationId,
          operationId: "expired-steer",
          turnId: active.turnId,
          text: "metered:guide",
        };
        const estimate = await requireForecast(conversations.control(steer));
        expect(estimate).toMatchObject({
          source: "plan",
          operation: "conversation.steer",
        });
        expect(
          await attest("first-steer", estimate, windowStart),
        ).toMatchObject({ status: 200 });
        const pending = policy.pendingConversationTurns.bind(policy);
        const pause = vi
          .spyOn(policy, "pendingConversationTurns")
          .mockResolvedValue(undefined);
        const control = ManagerHost.prototype.control;
        const expire = vi
          .spyOn(ManagerHost.prototype, "control")
          .mockImplementationOnce(async function (this: ManagerHost, ...args) {
            await writeFile(advanceWindow, "");
            return control.call(this, ...args);
          });
        const refused = await conversations.control(steer);
        expire.mockRestore();
        expect(refused).toMatchObject({
          status: "failed",
          error: { code: "budget_estimate_invalidated" },
        });
        await expect(
          readFile(join(native, "steering.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        const reservations = () =>
          pending(hash(scope), nativeOwner.routeId, "", true);
        expect(await reservations()).toMatchObject({
          reservations: expect.arrayContaining([
            expect.objectContaining({
              owner_operation_id: active.ownerOperationId,
            }),
            expect.objectContaining({
              owner_operation_id: refused.ownerOperationId,
              steering: true,
            }),
          ]),
        });
        const fresh = { ...steer, operationId: "fresh-steer" };
        const freshEstimate = await requireForecast(
          conversations.control(fresh),
        );
        expect(
          await attest("fresh-steer", freshEstimate, windowStart + 61_000),
        ).toMatchObject({ status: 200 });
        await expect(conversations.control(fresh)).rejects.toMatchObject({
          code: "delegation_group_tokens_exhausted",
        });
        conversations.close();
        pause.mockRestore();
        conversations = await open();
        await vi.waitFor(
          async () =>
            expect(await reservations()).toMatchObject({
              reservations: [
                expect.objectContaining({
                  owner_operation_id: active.ownerOperationId,
                }),
              ],
            }),
          { timeout: 14_000 },
        );
        expect(await conversations.control(steer)).toEqual(refused);
        const accepted = await conversations.control(fresh);
        expect(accepted).toMatchObject({ status: "completed" });
        expect(await conversations.control(fresh)).toEqual(accepted);
        expect(await usage()).toMatchObject({ used_tokens: 28 });
        expect(
          (await readFile(join(native, "steering.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        await writeFile(join(root, "release-first-turn"), "");
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 63 }),
          { timeout: 14_000 },
        );
        return;
      }
      if (initialCosts) {
        const nativeOwner = await ManagerHost.connect(descriptor);
        const target = request.assignments[0];
        if (!target) throw new Error("Expected an initial funded assignment.");
        const single = (operationId: string) => ({
          ...request,
          operationId,
          assignments: [target],
        });
        const unpriced = await service.assignGroup(
          single("without-cost-estimate"),
        );
        expect(unpriced.admissionStatus).toBe("pending");
        await expect(
          readFile(join(native, "creations.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        admin(
          "budget",
          "delegation-spend",
          "set",
          "fixture-project",
          "--group-tokens",
          "70",
          "--turn-tokens",
          "40",
          "--turn-cost",
          "0.06",
          "--currency",
          "USD",
          "--meter",
          "fixture-meter",
          "--reason",
          "Reserve the projected initial turn cost.",
        );
        const first = await service.assignGroup(single("priced-assignment"));
        const receipt = first.members[0];
        if (!receipt?.childConversationId || !receipt.turnId)
          throw new Error(JSON.stringify(first));
        const conversationId = receipt.childConversationId;
        const turnId = receipt.turnId;
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 14_000 },
        );
        const waiting = single("waiting-for-billing");
        const blocked = await service.assignGroup(waiting);
        expect(blocked.admissionStatus).toBe("pending");
        const turns = async () =>
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n");
        expect(await turns()).toHaveLength(1);
        const { metered_usage } = (await nativeOwner.result(
          conversationId,
          turnId,
        )) as {
          metered_usage?: { native_thread_id: string; native_turn_id: string };
        };
        if (!metered_usage)
          throw new Error("The initial native turn has no billing identity.");
        const bill = {
          schema_version: 1,
          receipt_id: "initial-native-bill",
          native_thread_id: metered_usage.native_thread_id,
          native_turn_id: metered_usage.native_turn_id,
          currency: "USD",
          amount: "0.03",
        };
        const charged = await post("conversation-turn-spend/cost", bill);
        expect(charged).toMatchObject({
          status: 200,
          body: { amount: "0.03", decision_id: receipt.policyDecisionId },
        });
        expect(await post("conversation-turn-spend/cost", bill)).toEqual(
          charged,
        );
        expect(
          await post("conversation-turn-spend/cost", {
            ...bill,
            receipt_id: "duplicate-bill",
          }),
        ).toMatchObject({ status: 409 });
        const correct = (revision: number, amount: string) =>
          post("cost-usage/corrections", {
            schema_version: 1,
            receipt_id: bill.receipt_id,
            decision_id: requireDecisionId(charged.body),
            currency: bill.currency,
            correction_id: `initial-bill-${revision}`,
            expected_revision: revision,
            amount,
            reason: "Reconcile the final project invoice.",
            source_ref: "fixture-invoice",
          });
        expect(await correct(0, "0.05")).toMatchObject({ status: 200 });
        expect((await service.assignGroup(waiting)).admissionStatus).toBe(
          "pending",
        );
        expect(await turns()).toHaveLength(1);
        expect(await correct(1, "0.04")).toMatchObject({ status: 200 });
        service.close();
        service = await openLocalDelegationService();
        const admitted = await service.assignGroup(waiting);
        expect(admitted.members[0]).toMatchObject({
          status: "completed",
          operationId: blocked.members[0]?.operationId,
        });
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 56 }),
          { timeout: 14_000 },
        );
        expect(await service.assignGroup(waiting)).toEqual(admitted);
        expect(await turns()).toHaveLength(2);
        return;
      }
      if (fundingGates) {
        const nativeOwner = await ManagerHost.connect(descriptor);
        const target = request.assignments[0];
        if (!target) throw new Error("Expected a funded assignment target.");
        expect(
          await nativeOwner.delegateConversation({
            ...target,
            operationId: "omitted-funding",
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "delegation_spend_required" },
        });
        const dispatch = ManagerHost.prototype.delegateConversation;
        const changed = vi
          .spyOn(ManagerHost.prototype, "delegateConversation")
          .mockImplementationOnce(async function (this: ManagerHost, input) {
            expect(input.spendReservationId).toEqual(expect.any(String));
            expect(
              await dispatch.call(this, {
                ...input,
                operationId: "copied-attempt",
              }),
            ).toMatchObject({
              status: "failed",
              error: { code: "delegation_spend_required" },
            });
            return dispatch.call(this, {
              ...input,
              objective: "metered:changed-objective",
            });
          });
        const refused = await service.assignGroup({
          ...request,
          operationId: "changed-group",
          assignments: [target],
        });
        changed.mockRestore();
        expect(refused.members[0]).toMatchObject({
          status: "failed",
          error: { code: "delegation_spend_required" },
        });
        await expect(
          readFile(join(native, "creations.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });

        const { scope } = await openWorkspaceScope(workspace);
        const policy = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "fixture-actor",
          token: sentinel.client,
        });
        const waitForReleasedHold = () =>
          vi.waitFor(
            async () =>
              expect(
                await policy.pendingDelegationSpend(
                  hash(scope),
                  nativeOwner.routeId,
                  "",
                ),
              ).toMatchObject({
                reservations: [],
              }),
            { timeout: 15_000 },
          );
        await waitForReleasedHold();
        admin(
          "budget",
          "delegation-provider-starts",
          "set",
          "fixture-project",
          "--window-seconds",
          "60",
          "--max-starts",
          "1",
          "--reason",
          "Distinguish refused launches from refused first prompts.",
        );
        const stopAtCheck = (check: 2 | 3, loseReply = false) => {
          cutoffAt = check;
          cutoffChecks = 0;
          cutoffStatus = undefined;
          return vi
            .spyOn(ManagerHost.prototype, "delegateConversation")
            .mockImplementationOnce(async function (this: ManagerHost, input) {
              expect(input.expectedStartRoute).toBeDefined();
              cutoffKey = input.operationId;
              const receipt = await dispatch.call(this, input);
              expect(receipt.status).toBe("failed");
              if (check === 2)
                expect(receipt.provider_start).toBe("unsubmitted");
              if (loseReply)
                throw new ManagerHostError(
                  "host_unavailable",
                  "The launch result was lost.",
                  true,
                );
              return receipt;
            });
        };
        const beforeStart = {
          ...request,
          operationId: "before-start-cutoff",
          assignments: [target],
        };
        const pauseBeforeStart = stopAtCheck(2);
        const refusedStart = await service.assignGroup(beforeStart);
        pauseBeforeStart.mockRestore();
        expect(refusedStart.members[0]).toMatchObject({ status: "failed" });
        expect(cutoffChecks).toBe(2);
        expect(cutoffStatus).toBe(409);
        await expect(
          readFile(join(native, "creations.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        await waitForReleasedHold();

        const pauseFirstSend = stopAtCheck(3, true);
        const cutoffGroup = {
          ...request,
          operationId: "cutoff-group",
          assignments: [target],
        };
        const interrupted = await service.assignGroup(cutoffGroup);
        pauseFirstSend.mockRestore();
        expect(interrupted.members[0]).toMatchObject({ status: "uncertain" });
        service.close();
        service = await openLocalDelegationService();
        const stopped = await service.assignGroup(cutoffGroup);
        expect(stopped.members[0]).toMatchObject({
          status: "failed",
          error: { code: "funded_initial_send_unsubmitted" },
        });
        expect(cutoffChecks).toBe(3);
        expect(cutoffStatus).toBe(409);
        expect(
          (await readFile(join(native, "creations.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        await expect(
          readFile(join(native, "turns.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        await waitForReleasedHold();
        expect(await service.assignGroup(cutoffGroup)).toEqual(stopped);
        const fresh = {
          ...request,
          operationId: "fresh-funded-group",
          assignments: [target],
        };
        const waiting = await service.assignGroup(fresh);
        expect(waiting.admissionStatus).toBe("pending");
        expect(waiting.members[0]).toMatchObject({
          status: "queued",
          assignmentId: null,
        });
        await expect(
          readFile(join(native, "turns.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        await writeFile(advanceWindow, "");
        const accepted = await service.assignGroup(fresh);
        expect(accepted.members[0]).toMatchObject({
          status: "completed",
          operationId: waiting.members[0]?.operationId,
          turnId: expect.any(String),
        });
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 12_000 },
        );
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        expect(await service.assignGroup(fresh)).toEqual(accepted);
        return;
      }
      if (followupForecasts) {
        const pending = await service.assignGroup(request);
        for (const member of pending.members) {
          const subject = member.error?.estimateSubject;
          if (!subject?.estimate)
            throw new Error("Expected an initial forecast.");
          expect(
            await attest(member.operationId, subject, windowStart),
          ).toMatchObject({ status: 200 });
        }
      }
      let lostContinuation = false;
      let continuationHold: string | undefined;
      if (automatic) {
        if (rejected)
          await writeFile(
            join(native, "reject-last-continuation"),
            "usageLimitExceeded",
          );
        const settle = SentinelPolicy.prototype.settleDelegationSpend;
        const drop = vi
          .spyOn(SentinelPolicy.prototype, "settleDelegationSpend")
          .mockImplementation(async function (
            this: SentinelPolicy,
            token,
            evidence,
          ) {
            const receipt = await settle.call(this, token, evidence);
            if (evidence.external_index === 1 && !lostContinuation) {
              continuationHold = evidence.reservation_id;
              lostContinuation = true;
              throw new Error("Lost the first provider usage acknowledgment");
            }
            return receipt;
          });
        resumeSpendSweep = () => drop.mockRestore();
      }
      const admitted = await service.assignGroup(request);
      const groupUsage = () => {
        if (!service) throw new Error("Expected an open delegation service.");
        return service.groupUsage({ groupId: request.operationId });
      };
      if (automatic) {
        expect(admitted.members[0]).toMatchObject({
          status: "completed",
          turnId: expect.any(String),
        });
        await vi.waitFor(() => expect(lostContinuation).toBe(true), {
          timeout: 20000,
        });
        service.close();
        service = await openLocalDelegationService();
        await vi.waitFor(
          async () =>
            expect(await groupUsage()).toMatchObject({
              tokens: {
                limit: "70",
                reserved: "0",
                charged: "84",
                overage: "14",
              },
            }),
          { timeout: 20000 },
        );
        expect(await usage()).toMatchObject({ used_tokens: 84 });
        const refusals = await turnRejections(sentinel, continuationHold);
        if (rejected)
          expect(refusals).toMatchObject([
            {
              kind: "delegation_external_turn_settled",
              payload: {
                status: "failed",
                external_index: 2,
                provider_rejection: "provider_quota_exhausted",
                input_tokens: 23,
                output_tokens: 5,
              },
            },
          ]);
        else expect(refusals).toEqual([]);
        expect(await service.assignGroup(request)).toEqual(admitted);
        const next = await service.assignGroup({
          ...request,
          operationId: "next-group",
        });
        expect(next.members[0]?.assignmentId).toBeNull();
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split(/\r?\n/),
        ).toHaveLength(1);
        return;
      }
      const policy = new SentinelPolicy({
        url: sentinel.url,
        project: "fixture-project",
        actor: "fixture-actor",
        token: sentinel.client,
      });
      const adjust = async (
        change_key: string,
        metric: "tokens" | "cost",
        prior: string,
        limit: string,
        effective = windowStart,
      ) => {
        const groupDecision = admitted.policyDecisionId;
        if (!groupDecision)
          throw new Error("Expected a funded group decision.");
        const target = {
          kind: "delegation_group" as const,
          group_decision_id: groupDecision,
          metric,
        };
        const current = await policy.currentBudgetChange({ target });
        if (!current)
          throw new Error("Expected the group's current allowance.");
        expect(current.settings).toEqual({ limit: prior });
        const change = await policy.proposeBudgetChange({
          change_key,
          target,
          expected_revision: current.revision,
          replacement:
            metric === "cost" ? { limit, currency: "USD" } : { limit },
          effective_at: new Date(effective).toISOString(),
          reason: "Review the live allowance for this funded group.",
        });
        if (!change?.approval_id)
          throw new Error("Expected an independent allowance review.");
        expect(change).toMatchObject({ state: "pending", target });
        expect(
          await policy.scheduleBudgetChange(change.id, change.approval_id),
        ).toMatchObject({ state: "pending" });
        expect(
          await fetch(
            `${sentinel.url}/v1/approvals/${change.approval_id}/review`,
            {
              method: "POST",
              headers: {
                authorization: `Bearer ${sentinel.operator}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({ resolution: "approved" }),
            },
          ),
        ).toMatchObject({ status: 200 });
        return policy.scheduleBudgetChange(change.id, change.approval_id);
      };

      if (followups) {
        const [sender, recipient] = admitted.members;
        if (
          !sender?.assignmentId ||
          !sender.attemptId ||
          !recipient?.assignmentId ||
          !recipient.attemptId ||
          !recipient.childConversationId
        )
          throw new Error(JSON.stringify(admitted));
        const conversationId = recipient.childConversationId;
        let delegation = service;
        const { scope } = await openWorkspaceScope(workspace);
        const scopeId = hash(scope);
        const parties = {
          senderAssignmentId: sender.assignmentId,
          senderAttemptId: sender.attemptId,
          recipientAssignmentId: recipient.assignmentId,
          recipientAttemptId: recipient.attemptId,
        };
        const nativeOwner = await ManagerHost.connect(descriptor);
        const ownerState = (await nativeOwner.inspect(conversationId)) as {
          payer_binding: { owner_id: string; native_thread_id: string };
          delegation_spend: {
            reservation_id: string;
            assignment_id: string;
            assignment_attempt_id: string;
          };
        };
        expect(ownerState.delegation_spend).toMatchObject({
          assignment_id: recipient.assignmentId,
          assignment_attempt_id: recipient.attemptId,
        });
        expect(ownerState.payer_binding.owner_id).toBe(payerOwnerId);
        // Exercise the direct guard with a reservation on the original owner route.
        const reserveDirect = async (operationId: string) => {
          const text = "metered:direct with café";
          const basis = {
            owner_operation_id: operationId,
            native_thread_id: ownerState.payer_binding.native_thread_id,
            meter_actor_id: "fixture-meter",
            estimate_tokens: 40,
            delegation: ownerState.delegation_spend,
            ...(followupForecasts && {
              cost_estimate: { amount: "0.05", currency: "USD" },
            }),
          };
          const deliveryDigest = hash(["send", [conversationId, text]]);
          const decision = await policy.authorize({
            operation: "conversation.send",
            operationKey: operationId,
            scope: scopeId,
            route: nativeOwner.routeId,
            target: conversationId,
            intentDigest: hash([basis, deliveryDigest]),
            parameters: { native_delivery_digest: deliveryDigest },
            context: {
              model: "fixture-model",
              quota_state: "unconfigured",
              conversation_turn_basis: basis,
            },
          });
          if (!decision) throw new Error("Expected a funded send decision.");
          expect(
            await policy.reserveConversationTurn({
              decision_id: decision,
              scope: scopeId,
              route: nativeOwner.routeId,
              conversation_id: conversationId,
              ...basis,
              delivery_digest: deliveryDigest,
            }),
          ).toMatchObject({ state: "reserved" });
          return {
            conversationId,
            operationId,
            text,
            expectedNativeThread: basis.native_thread_id,
            expectedDelegatedSpend: basis.delegation,
          };
        };
        expect(
          await nativeOwner.send({
            conversationId,
            operationId: "unfunded-child-send",
            text: "metered:unfunded",
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "delegation_spend_required" },
        });
        if (!recipient.turnId)
          throw new Error("Missing initial recipient turn.");
        expect(
          await nativeOwner.control(conversationId, "unfunded-child-queue", {
            action: "queue",
            mode: "after_turn",
            turnId: recipient.turnId,
            text: "metered:unfunded-queued",
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "delegation_spend_required" },
        });
        const send = (operationId: string) =>
          delegation.sendPeerMessage({
            groupId: request.operationId,
            operationId,
            ...parties,
            text: `metered:${operationId}`,
          });
        if (peerLimits) {
          admin(
            "budget",
            "peer-messages",
            "set",
            "fixture-project",
            "--window-seconds",
            "60",
            "--per-sender",
            "3",
            "--per-recipient",
            "1",
            "--per-group",
            "4",
            "--max-bytes",
            "24",
            "--reason",
            "Limit guidance per recipient.",
          );
          const settings = JSON.parse(
            admin("budget", "peer-messages", "show", "fixture-project"),
          );
          expect(settings.settings).toEqual({
            window_seconds: 60,
            max_per_sender: 3,
            max_per_recipient: 1,
            max_per_group: 4,
            max_bytes: 24,
          });
          const response = await fetch(
            `${sentinel.url}/v1/peer-message-limits`,
            {
              headers: { authorization: `Bearer ${sentinel.operator}` },
            },
          );
          expect(await response.json()).toEqual(settings);
          await expect(
            delegation.sendPeerMessage({
              groupId: request.operationId,
              operationId: "oversized",
              ...parties,
              text: "界".repeat(9),
            }),
          ).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "peer_message_too_large" },
          });
        }
        if (classified) {
          await writeFile(routeFile, '{"workspaces":[]}');
          await expect(send("excluded-guidance")).rejects.toMatchObject({
            code: "data_classification_denied",
          });
          await restoreRoute();
        }
        const guidance = await send("funded-guidance");
        if (peerLimits) {
          const denial = {
            code: "policy_denied",
            decision: { reason: "peer_message_recipient_rate_exhausted" },
          };
          await expect(send("next-guidance")).rejects.toMatchObject(denial);
          service.close();
          service = await openLocalDelegationService();
          delegation = service;
          expect((await send("funded-guidance")).queueId).toBe(
            guidance.queueId,
          );
          await expect(send("next-guidance")).rejects.toMatchObject(denial);
          // Leave the HTTP client free to process idle socket closure while
          // each peer tool starts in a separate Python process.
          const runTool = promisify(execFile);
          const peerTool = async (
            tool: string,
            args: Record<string, unknown>,
          ) => {
            const sending = tool === "send_task_peer_message";
            const command = runTool(
              python,
              [
                "-c",
                `
import asyncio, json, sys
from orchestration_mcp.task_reports import ReportBackend
from orchestration_mcp.errors import OrchestrationError
try:
    result = asyncio.run(ReportBackend(sys.argv[1]).execute(sys.argv[2], json.load(sys.stdin), "test"))
except OrchestrationError as error:
    result = error.to_dict()
print(json.dumps(result))
`,
                join(
                  root,
                  "orchestration",
                  "task-reports",
                  sending
                    ? parties.senderAssignmentId
                    : parties.recipientAssignmentId,
                  sending
                    ? parties.senderAttemptId
                    : parties.recipientAttemptId,
                  "submit.json",
                ),
                tool,
              ],
              { encoding: "utf8" },
            );
            command.child.stdin?.end(JSON.stringify(args));
            return JSON.parse((await command).stdout);
          };
          const inbox = (text: string, approval_id?: string) =>
            peerTool("send_task_peer_message", {
              operation_id: "child-guidance",
              recipient_task_id: parties.recipientAssignmentId,
              recipient_attempt_id: parties.recipientAttemptId,
              text,
              approval_id,
            });
          expect(await inbox("界".repeat(9))).toMatchObject({
            code: "policy_denied",
            uncertain: false,
            details: { reason: "peer_message_too_large" },
          });
          const message = "Carrier peer guidance";
          expect(await inbox(message)).toMatchObject({
            code: "policy_denied",
            uncertain: false,
            details: { reason: "peer_message_recipient_rate_exhausted" },
          });
          await writeFile(advanceWindow, "");
          const approve = async (
            request: ReturnType<typeof peerTool>,
            field = "approval_id",
          ) => {
            const review = await request;
            expect(review).toMatchObject({
              message: expect.stringContaining(`with ${field} after`),
              code: "policy_approval_required",
              uncertain: false,
              details: { approval_id: expect.any(String) },
            });
            const approvalId = review.details.approval_id;
            expect(
              await fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
                method: "POST",
                headers: {
                  authorization: `Bearer ${sentinel.operator}`,
                  "content-type": "application/json",
                },
                body: JSON.stringify({ resolution: "approved" }),
              }),
            ).toMatchObject({ status: 200 });
            return approvalId as string;
          };
          const approvalId = await approve(inbox(message));
          expect(await inbox("changed", approvalId)).toMatchObject({
            code: "policy_denied",
          });
          const published = await inbox(message, approvalId);
          expect(published).toMatchObject({
            status: "published",
            carrier_message_id: expect.any(Number),
          });
          expect(await inbox(message)).toEqual(published);
          const read = (approval_id?: string) =>
            peerTool("read_task_peer_messages", { approval_id });
          const readApproval = await approve(read());
          expect(await read(readApproval)).toMatchObject({
            messages: [
              {
                text: message,
                carrier_message_id: published.carrier_message_id,
                sender_task_id: parties.senderAssignmentId,
                recipient_task_id: parties.recipientAssignmentId,
              },
            ],
          });
          const acknowledge = (
            read_approval_id?: string,
            approval_id?: string,
          ) =>
            peerTool("acknowledge_task_peer_message", {
              carrier_message_id: published.carrier_message_id,
              read_approval_id,
              approval_id,
            });
          const originalRead = await approve(acknowledge(), "read_approval_id");
          const ackApproval = await approve(acknowledge(originalRead));
          expect((await read(readApproval)).messages).toHaveLength(1);
          const acknowledged = await acknowledge(originalRead, ackApproval);
          expect(acknowledged).toMatchObject({
            status: "acknowledged",
            carrier_message_id: published.carrier_message_id,
          });
          expect(await read(readApproval)).toMatchObject({
            code: "policy_denied",
          });
          expect(await read(await approve(read()))).toMatchObject({
            messages: [],
          });
          await expect(send("next-guidance")).rejects.toMatchObject(denial);
          admin(
            "budget",
            "peer-messages",
            "set",
            "fixture-project",
            "--window-seconds",
            "60",
            "--per-sender",
            "3",
            "--per-recipient",
            "2",
            "--per-group",
            "4",
            "--max-bytes",
            "24",
            "--reason",
            "Permit a second delivery.",
          );
        }
        const competing = await send("next-guidance");
        if (peerLimits) {
          expect(competing.queueId).not.toBe(guidance.queueId);
          await expect(send("third-guidance")).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "peer_message_recipient_rate_exhausted" },
          });
        }
        expect(guidance, JSON.stringify(guidance)).toMatchObject({
          status: "accepted",
          queueId: expect.any(String),
        });
        expect(competing, JSON.stringify(competing)).toMatchObject({
          status: "accepted",
        });
        if (!guidance.queueId) throw new Error("Missing peer queue identity.");
        const queueId = guidance.queueId;
        const release = {
          conversationId,
          operationId: "release-guidance",
          queueOperationId: guidance.operationId,
        };
        const openConversation = () =>
          openLocalConversationService({
            followupAuthority: (id) => delegation.authorizeFollowupDispatch(id),
          });
        await releaseInitial();
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 56 }),
          { timeout: 14_000 },
        );
        if (variant === "peer follow-ups" || classified) {
          // Simulate an incomplete task restore while the original worker is live.
          const alterFunding = (reservation: string) =>
            execFileSync(python, [
              "-c",
              `import json, sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    task, reservation = sys.argv[2:]
    row = json.loads(db.execute("SELECT body FROM delegated_tasks WHERE id=?", (task,)).fetchone()[0])
    if reservation:
        row["spend_reservation_id"] = reservation
    else:
        del row["spend_reservation_id"]
    db.execute("UPDATE delegated_tasks SET body=? WHERE id=?", (json.dumps(row), task))`,
              join(root, "orchestration", "execution-associations.sqlite3"),
              parties.recipientAssignmentId,
              reservation,
            ]);
          try {
            for (const reservation of ["", "another-reservation"]) {
              alterFunding(reservation);
              expect(
                await nativeOwner.send({
                  conversationId,
                  operationId: `damaged-funding-${reservation || "missing"}`,
                  text: "metered:unfunded",
                }),
              ).toMatchObject({
                status: "failed",
                error: { code: "authority_revoked" },
              });
            }
          } finally {
            alterFunding(ownerState.delegation_spend.reservation_id);
          }
          expect(await nativeOwner.inspect(conversationId)).toMatchObject({
            delegation_spend: ownerState.delegation_spend,
          });
        }
        expect(
          await nativeOwner.send({
            conversationId,
            operationId: "copied-funding",
            text: "metered:copied",
            expectedNativeThread: ownerState.payer_binding.native_thread_id,
            expectedDelegatedSpend: ownerState.delegation_spend,
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "delegation_spend_required" },
        });
        await vi.waitFor(
          async () =>
            expect(
              await nativeOwner.inspectQueueAdmission(conversationId, queueId),
            ).toMatchObject({ ready: true }),
          { timeout: 9_000 },
        );
        conversations = await openConversation();
        await expect(
          conversations.dispatchQueue(release),
        ).rejects.toMatchObject({ code: "turn_budget_unavailable" });
        conversations.close();
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE", "40");
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_ACTOR", "fixture-meter");
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_TOKEN", sentinel.meter);
        if (groupAmendments) {
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE", "0.05");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_CURRENCY", "USD");
          conversations = await openConversation();
          await expect(
            conversations.dispatchQueue(release),
          ).rejects.toMatchObject({
            code: "delegation_group_tokens_exhausted",
          });
          expect(
            await adjust("expand-tokens", "tokens", "80", "110"),
          ).toMatchObject({ state: "applied" });
          await expect(
            conversations.dispatchQueue(release),
          ).rejects.toMatchObject({
            code: "delegation_group_cost_exhausted",
          });
          const scheduled = await adjust(
            "expand-cost",
            "cost",
            "0.08",
            "0.14",
            windowStart + 61_000,
          );
          expect(scheduled).toMatchObject({ state: "scheduled" });
          expect(await groupUsage()).toMatchObject({
            tokens: { limit: "110", charged: "56", remaining: "54" },
            cost: { limit: "0.08", reserved: "0.08", remaining: "0.00" },
          });
          await expect(
            conversations.dispatchQueue(release),
          ).rejects.toMatchObject({
            code: "delegation_group_cost_exhausted",
          });
          await writeFile(advanceWindow, "");
          expect(await groupUsage()).toMatchObject({
            cost: { limit: "0.14", remaining: "0.06" },
          });
          const dispatch = ManagerHost.prototype.dispatchQueue;
          const reduceBeforeSend = vi
            .spyOn(ManagerHost.prototype, "dispatchQueue")
            .mockImplementationOnce(async function (this: ManagerHost, input) {
              expect(
                await adjust("reduce-cost", "cost", "0.14", "0.08"),
              ).toMatchObject({ state: "applied" });
              expect(await groupUsage()).toMatchObject({
                cost: {
                  limit: "0.08",
                  reserved: "0.13",
                  remaining: "0.00",
                  overage: "0.05",
                },
              });
              return dispatch.call(this, input);
            });
          const refused = await conversations
            .dispatchQueue(release)
            .finally(() => {
              reduceBeforeSend.mockRestore();
            });
          expect(refused).toMatchObject({
            status: "failed",
            error: { code: "delegation_group_cost_changed" },
          });
          const turns = async () =>
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n");
          expect(await turns()).toHaveLength(2);
          expect(await conversations.dispatchQueue(release)).toEqual(refused);
          expect(await usage()).toMatchObject({ used_tokens: 56 });
          await vi.waitFor(
            async () =>
              expect(
                await policy.pendingConversationTurns(
                  scopeId,
                  nativeOwner.routeId,
                  "",
                ),
              ).toMatchObject({ reservations: [] }),
            { timeout: 14_000 },
          );
          expect(
            await adjust("restore-cost", "cost", "0.08", "0.14"),
          ).toMatchObject({ state: "applied" });
          conversations.close();
          conversations = await openConversation();
          const retry = {
            ...release,
            operationId: "release-after-reviewed-amendment",
          };
          const released = await conversations.dispatchQueue(retry);
          expect(released).toMatchObject({ status: "accepted" });
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({ used_tokens: 84 }),
            { timeout: 14_000 },
          );
          expect(await turns()).toHaveLength(3);
          expect(await conversations.dispatchQueue(retry)).toEqual(released);
          expect(await service.assignGroup(request)).toEqual(admitted);
          return;
        }
        if (followupForecasts) {
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE", "0.05");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_CURRENCY", "USD");
          conversations = await openConversation();
          const queued = await requireForecast(
            conversations.dispatchQueue(release),
          );
          expect(queued).toMatchObject({
            source: "plan",
            operation: "conversation.queue_dispatch",
            estimate: { tokens: 40, cost: { amount: "0.05", currency: "USD" } },
          });
          expect(
            await attest("queued-follow-up", queued, windowStart),
          ).toMatchObject({ status: 200 });
          const dispatch = ManagerHost.prototype.dispatchQueue;
          const expire = vi
            .spyOn(ManagerHost.prototype, "dispatchQueue")
            .mockImplementationOnce(async function (this: ManagerHost, input) {
              await writeFile(advanceWindow, "");
              expect(
                await attest("later-forecast", queued, windowStart + 61_000),
              ).toMatchObject({ status: 200 });
              return dispatch.call(this, input);
            });
          const refused = await conversations.dispatchQueue(release);
          expire.mockRestore();
          expect(refused).toMatchObject({
            status: "failed",
            error: { code: "budget_estimate_invalidated" },
          });
          const turns = async () =>
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n");
          expect(await turns()).toHaveLength(2);
          await vi.waitFor(
            async () =>
              expect(
                await policy.pendingConversationTurns(
                  scopeId,
                  nativeOwner.routeId,
                  "",
                ),
              ).toMatchObject({ reservations: [] }),
            { timeout: 14_000 },
          );
          conversations.close();
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED", "1");
          vi.stubEnv(
            "CONDUCTOR_SENTINEL_TURN_ESTIMATE_SOURCE",
            "standalone-plan",
          );
          conversations = await openConversation();
          expect(await conversations.dispatchQueue(release)).toEqual(refused);
          const retry = {
            ...release,
            operationId: "release-with-fresh-forecast",
          };
          const fresh = await requireForecast(
            conversations.dispatchQueue(retry),
          );
          expect(fresh.source).toBe("plan");
          expect(fresh.intent_digest).not.toBe(queued.intent_digest);
          expect(
            await attest("fresh-follow-up", fresh, windowStart + 61_000),
          ).toMatchObject({ status: 200 });
          const accepted = await conversations.dispatchQueue(retry);
          expect(accepted.status).toBe("accepted");
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({ used_tokens: 84 }),
            { timeout: 14_000 },
          );
          expect(await conversations.dispatchQueue(retry)).toEqual(accepted);

          const directKey = "funded-direct-forecast";
          const directForecast = await requireForecast(
            reserveDirect(directKey),
          );
          expect(directForecast.operation).toBe("conversation.send");
          expect(
            await attest(
              "direct-follow-up",
              directForecast,
              windowStart + 61_000,
            ),
          ).toMatchObject({ status: 200 });
          const direct = await reserveDirect(directKey);
          const sent = await nativeOwner.send(direct);
          expect(sent.status).toBe("completed");
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({ used_tokens: 112 }),
            { timeout: 14_000 },
          );
          expect(await nativeOwner.send(direct)).toEqual(sent);
          expect(await turns()).toHaveLength(4);
          return;
        }
        if (groupCosts || projectCosts) {
          const unpriced = { ...release, operationId: "release-without-cost" };
          if (groupCosts) {
            conversations = await openConversation();
            await expect(
              conversations.dispatchQueue(unpriced),
            ).rejects.toMatchObject({
              code: "budget_estimate_required",
            });
            conversations.close();
          }
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE", "0.05");
          vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_CURRENCY", "USD");
          conversations = await openConversation();
          // A retry of the unpriced claim cannot adopt a different meter estimate.
          if (groupCosts)
            await expect(
              conversations.dispatchQueue(unpriced),
            ).rejects.toMatchObject({ code: "turn_budget_unavailable" });
          await expect(
            conversations.dispatchQueue(release),
          ).rejects.toMatchObject({
            code: groupCosts
              ? "delegation_group_cost_exhausted"
              : "budget_usage_exhausted",
          });
          const assigned = await bill(
            nativeOwner,
            sender,
            "initial-sender",
            groupCosts ? "0.03" : "0.02",
          );
          await bill(
            nativeOwner,
            recipient,
            "initial-recipient",
            groupCosts ? "0.04" : "0.02",
          );
          const dispatch = ManagerHost.prototype.dispatchQueue;
          const raiseBeforeDispatch = vi
            .spyOn(ManagerHost.prototype, "dispatchQueue")
            .mockImplementationOnce(async function (this: ManagerHost, input) {
              await assigned.correct(0, groupCosts ? "0.05" : "0.04");
              expect(await groupUsage()).toMatchObject({
                tokens: { charged: "56", reserved: "40", remaining: "44" },
                cost: {
                  currency: "USD",
                  charged: groupCosts ? "0.09" : "0.06",
                  reserved: "0.05",
                  limit: groupCosts ? "0.12" : null,
                  remaining: groupCosts ? "0.00" : null,
                  overage: groupCosts ? "0.02" : null,
                },
              });
              return dispatch.call(this, input);
            });
          const denied = await conversations.dispatchQueue(release);
          raiseBeforeDispatch.mockRestore();
          expect(denied).toMatchObject({
            status: "failed",
            error: {
              code: groupCosts
                ? "delegation_group_cost_changed"
                : "turn_budget_changed",
            },
          });
          const turns = async () =>
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n");
          expect(await turns()).toHaveLength(2);
          const { scope } = await openWorkspaceScope(workspace);
          const policy = new SentinelPolicy({
            url: sentinel.url,
            project: "fixture-project",
            actor: "fixture-actor",
            token: sentinel.client,
          });
          await vi.waitFor(
            async () =>
              expect(
                await policy.pendingConversationTurns(
                  hash(scope),
                  nativeOwner.routeId,
                  "",
                ),
              ).toMatchObject({ reservations: [] }),
            { timeout: 14_000 },
          );
          await assigned.correct(1, "0.02");
          conversations.close();
          conversations = await openConversation();
          const retry = {
            ...release,
            operationId: "release-after-group-correction",
          };
          const admitted = await conversations.dispatchQueue(retry);
          expect(admitted.status).toBe("accepted");
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({ used_tokens: 84 }),
            { timeout: 14_000 },
          );
          if (projectCosts) {
            expect(await conversations.dispatchQueue(release)).toEqual(denied);
            expect(await conversations.dispatchQueue(retry)).toEqual(admitted);
            expect(await turns()).toHaveLength(3);
            return;
          }
          const next = {
            ...release,
            operationId: "next-priced-guidance",
            queueOperationId: competing.operationId,
          };
          await expect(conversations.dispatchQueue(next)).rejects.toMatchObject(
            {
              code: "delegation_group_cost_exhausted",
            },
          );
          const queuedBill = await bill(
            nativeOwner,
            { childConversationId: conversationId, turnId: admitted.turnId },
            "first-guidance",
            "0.02",
          );
          await expect(conversations.dispatchQueue(next)).rejects.toMatchObject(
            {
              code: "delegation_group_cost_exhausted",
            },
          );
          await queuedBill.correct(0, "0.01");
          expect(await groupUsage()).toMatchObject({
            cost: {
              charged: "0.07",
              reserved: "0.00",
              remaining: "0.05",
              overage: "0.00",
            },
          });
          const accepted = await conversations.dispatchQueue(next);
          expect(accepted.status).toBe("accepted");
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({ used_tokens: 112 }),
            { timeout: 14_000 },
          );
          expect(await conversations.dispatchQueue(next)).toEqual(accepted);
          expect(await turns()).toHaveLength(4);
          expect(await groupUsage()).toMatchObject({
            tokens: { charged: "112", reserved: "0", remaining: "28" },
            cost: { charged: "0.07", reserved: "0.05", remaining: "0.00" },
          });
          return;
        }
        conversations = await openConversation();
        if (classified) {
          await writeFile(routeFile, '{"workspaces":[]}');
          await expect(
            conversations.dispatchQueue(release),
          ).rejects.toMatchObject({ code: "data_classification_denied" });
          expect(
            await nativeOwner.inspectQueueAdmission(conversationId, queueId),
          ).toMatchObject({ ready: true });
          expect(await usage()).toMatchObject({ used_tokens: 56 });
          await restoreRoute();
        }
        const delivered = await conversations.dispatchQueue(release);
        expect(delivered, JSON.stringify(delivered)).toMatchObject({
          status: "accepted",
          turnId: expect.any(String),
        });
        conversations.close();
        conversations = await openConversation();
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 84 }),
          { timeout: 14_000 },
        );
        expect(await conversations.dispatchQueue(release)).toEqual(delivered);
        const nativeTurns = async () =>
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n");
        if (peerLimits) {
          expect(await nativeTurns()).toHaveLength(3);
          const next = {
            ...release,
            operationId: "release-next-guidance",
            queueOperationId: competing.operationId,
          };
          const secondDelivery = await conversations.dispatchQueue(next);
          expect(secondDelivery.status).toBe("accepted");
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({ used_tokens: 112 }),
            { timeout: 14_000 },
          );
          expect(await conversations.dispatchQueue(next)).toEqual(
            secondDelivery,
          );
          expect(await nativeTurns()).toHaveLength(4);
          expect(await groupUsage()).toMatchObject({
            tokens: { charged: "112", reserved: "0", remaining: "28" },
          });
          return;
        }
        const direct = await reserveDirect("altered-direct-followup");
        expect(
          await nativeOwner.send({ ...direct, text: "metered:altered" }),
        ).toMatchObject({
          status: "failed",
          error: { code: "delegation_spend_required" },
        });
        expect(await nativeTurns()).toHaveLength(3);
        await vi.waitFor(
          async () =>
            expect(
              await policy.pendingConversationTurns(
                scopeId,
                nativeOwner.routeId,
                "",
              ),
            ).toMatchObject({ reservations: [] }),
          { timeout: 14_000 },
        );
        const retry = await reserveDirect("exact-direct-followup");
        const accepted = await nativeOwner.send(retry);
        expect(accepted, JSON.stringify(accepted)).toMatchObject({
          status: "completed",
        });
        expect(await nativeOwner.send(retry)).toEqual(accepted);
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 112 }),
          { timeout: 14_000 },
        );
        await expect(
          conversations.dispatchQueue({
            ...release,
            operationId: "release-next-guidance",
            queueOperationId: competing.operationId,
          }),
        ).rejects.toMatchObject({ code: "delegation_group_tokens_exhausted" });
        expect(await nativeTurns()).toHaveLength(4);
        return;
      }
      if (unsettled) {
        expect(admitted.admissionStatus).toBe("pending");
        expect(
          admitted.members.filter((member) => member.assignmentId),
        ).toHaveLength(2);
        const pending = admitted.members.find((member) => !member.assignmentId);
        if (!pending) throw Error("Expected one waiting member");
        expect(await groupUsage()).toMatchObject({
          tokens: { limit: "40", charged: "0", reserved: "40" },
          tokenReview: null,
        });
        // Signal one specific worker without making native processes race to remove a file.
        const index = admitted.members.findIndex(
          (member) => member.assignmentId,
        );
        const name = ["one", "two", "three"][index];
        if (!name) throw new Error("Expected an admitted worker");
        await writeFile(join(root, "release-delegated-".concat(name)), "");
        await vi.waitFor(
          async () =>
            expect(await groupUsage()).toMatchObject({
              tokens: { charged: "28", reserved: "20" },
              tokenReview: null,
            }),
          { timeout: 14_000 },
        );
        const blocked = await service.assignGroup(request);
        const waiting = blocked.members.find(
          (member) => member.operationId === pending.operationId,
        );
        expect(waiting).toMatchObject({ status: "queued", assignmentId: null });
        expect(waiting?.error?.code).not.toBe(
          "delegation_group_tokens_reviewable",
        );
        await releaseInitial();
        await vi.waitFor(
          async () =>
            expect(await groupUsage()).toMatchObject({
              tokens: { charged: "56", reserved: "0" },
              tokenReview: { turnEstimate: "20", minimumLimit: "76" },
            }),
          { timeout: 14_000 },
        );
        const held = await service.assignGroup(request);
        expect(
          held.members.find(
            (member) => member.operationId === pending.operationId,
          ),
        ).toMatchObject({
          status: "queued",
          assignmentId: null,
          error: { code: "delegation_group_tokens_reviewable" },
        });
        expect(
          await adjust("after-all-receipts", "tokens", "40", "76"),
        ).toMatchObject({ state: "applied" });
        const completed = await service.assignGroup(request);
        expect(completed.admissionStatus).toBe("completed");
        expect(completed.members.map((member) => member.operationId)).toEqual(
          admitted.members.map((member) => member.operationId),
        );
        expect(await service.assignGroup(request)).toEqual(completed);
        await vi.waitFor(
          async () =>
            expect(await groupUsage()).toMatchObject({
              tokens: {
                limit: "76",
                charged: "84",
                reserved: "0",
                overage: "8",
              },
            }),
          { timeout: 14_000 },
        );
        return;
      }
      if (reviewedCost) {
        const first = admitted.members.find((member) => member.assignmentId);
        const target = request.assignments[0];
        if (
          !first?.assignmentId ||
          !first.attemptId ||
          !target ||
          !admitted.policyDecisionId
        )
          throw new Error("Expected the original priced assignment");
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 14_000 },
        );
        expect(await groupUsage()).toMatchObject({
          costReview: null,
          cost: { limit: "0.06", reserved: "0.04", charged: "0.00" },
        });
        const nativeOwner = await ManagerHost.connect(descriptor);
        const invoice = await bill(nativeOwner, first, "first-price", "0.03");
        await invoice.correct(0, "0.030001");
        const expected = {
          turnEstimate: "0.04",
          currency: "USD",
          minimumLimit: "0.070001",
        };
        const balance = await groupUsage();
        expect(balance).toMatchObject({
          tokenReview: null,
          costReview: expected,
          cost: { limit: "0.06", charged: "0.030001", reserved: "0.00" },
        });
        if (!balance.costReview || !balance.cost?.limit)
          throw new Error("Expected an exact cost review");
        const replacement = {
          ...target,
          assignmentId: first.assignmentId,
          attemptId: first.attemptId,
          operationId: "cost-replacement",
        };
        if (reviewedReplacement) {
          expect(
            await service.cancelAssignment({
              operationId: "close-priced-member",
              assignmentId: first.assignmentId,
              attemptId: first.attemptId,
            }),
          ).toMatchObject({
            status: "completed",
            assignmentStatus: "cancelled",
          });
        } else {
          const cli = fileURLToPath(
            new URL(
              "../packages/orchestration/delegation/dist/cli.js",
              import.meta.url,
            ),
          );
          expect(
            JSON.parse(
              admin(
                "budget",
                "delegation-spend",
                "usage",
                "fixture-project",
                "--group-decision",
                admitted.policyDecisionId,
              ),
            ),
          ).toMatchObject({
            cost_review: {
              currency: "USD",
              turn_estimate: "0.04",
              minimum_limit: "0.070001",
            },
          });
          const env = Object.fromEntries(
            Object.entries(process.env).filter(
              (pair): pair is [string, string] =>
                pair[1] !== undefined &&
                !pair[0].includes("METER") &&
                !pair[0].includes("APPROVAL"),
            ),
          );
          env.CONDUCTOR_SENTINEL_DELEGATION_ACCESS = "1";
          expect(
            JSON.parse(
              execFileSync(process.execPath, [cli, "group-usage"], {
                env,
                input: JSON.stringify({ groupId: request.operationId }),
                encoding: "utf8",
              }),
            ),
          ).toMatchObject({ costReview: expected });
          const client = new Client({
            name: "group-cost-review",
            version: "1.0.0",
          });
          try {
            await client.connect(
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
            expect(
              await client.callTool({
                name: "inspect_delegation_group_usage",
                arguments: { groupId: request.operationId },
              }),
            ).toMatchObject({ structuredContent: { costReview: expected } });
          } finally {
            await client.close();
          }
        }
        const turns = async () =>
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n");
        const waiting = async (minimumLimit = expected.minimumLimit) => {
          if (!service) throw new Error("Missing group owner");
          const denial = { code: "delegation_group_cost_reviewable" };
          if (reviewedReplacement) {
            await expect(service.reassign(replacement)).rejects.toMatchObject(
              denial,
            );
          } else {
            const pending = await service.assignGroup(request);
            expect(pending.admissionStatus).toBe("pending");
            expect(pending.members).toContainEqual(first);
            expect(
              pending.members.find((item) => !item.assignmentId),
            ).toMatchObject({ status: "queued", error: denial });
          }
          expect(await turns()).toHaveLength(1);
          expect(await groupUsage()).toMatchObject({
            costReview: { ...expected, minimumLimit },
            cost:
              minimumLimit === expected.minimumLimit
                ? balance.cost
                : {
                    limit: expected.minimumLimit,
                    charged: "0.030002",
                    reserved: "0.00",
                  },
          });
        };
        await waiting();
        expect(
          await adjust(
            "recover-cost-cap",
            "cost",
            balance.cost.limit,
            balance.costReview.minimumLimit,
            windowStart + 61_000,
          ),
        ).toMatchObject({ state: "scheduled" });
        service.close();
        service = await openLocalDelegationService();
        await waiting();
        // A newer bill can consume the increase while the approval is scheduled.
        await invoice.correct(1, "0.030002");
        await writeFile(advanceWindow, "");
        await waiting("0.070002");
        await invoice.correct(2, "0.030001");
        if (reviewedReplacement) {
          const receipt = await service.reassign(replacement);
          expect(receipt).toMatchObject({
            status: "completed",
            previousAssignmentId: first.assignmentId,
            previousAttemptId: first.attemptId,
          });
          expect(await service.reassign(replacement)).toEqual(receipt);
        } else {
          const recovered = await service.assignGroup(request);
          expect(recovered.admissionStatus).toBe("completed");
          expect(recovered.members).toContainEqual(first);
          expect(recovered.members.map((m) => m.operationId)).toEqual(
            admitted.members.map((m) => m.operationId),
          );
          expect(await service.assignGroup(request)).toEqual(recovered);
        }
        await vi.waitFor(
          async () =>
            expect(await groupUsage()).toMatchObject({
              costReview: null,
              cost: {
                limit: "0.070001",
                reserved: "0.04",
                charged: "0.030001",
                remaining: "0.00",
              },
              tokens: { charged: "56", reserved: "0" },
            }),
          { timeout: 14000 },
        );
        expect(await turns()).toHaveLength(2);
        return;
      }
      if (reviewedReplacement) {
        const target = request.assignments[0];
        const { assignmentId, attemptId } = admitted.members[0] ?? {};
        if (!target || !assignmentId || !attemptId)
          throw new Error("Expected the first funded assignment.");
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 14_000 },
        );
        expect(
          await service.cancelAssignment({
            operationId: "settle-before-review",
            assignmentId,
            attemptId,
          }),
        ).toMatchObject({ status: "completed", assignmentStatus: "cancelled" });
        const replacement = {
          ...target,
          assignmentId,
          attemptId,
          operationId: "reviewed-replacement",
        };
        await expect(service.reassign(replacement)).rejects.toMatchObject({
          code: "delegation_group_tokens_reviewable",
        });
        expect(
          await adjust(
            "recover-replacement",
            "tokens",
            "60",
            "68",
            windowStart + 61_000,
          ),
        ).toMatchObject({ state: "scheduled" });
        service.close();
        service = await openLocalDelegationService();
        await expect(service.reassign(replacement)).rejects.toMatchObject({
          code: "delegation_group_tokens_reviewable",
        });
        expect(await groupUsage()).toMatchObject({
          tokens: { limit: "60", charged: "28", reserved: "0" },
          tokenReview: { turnEstimate: "40", minimumLimit: "68" },
        });
        await writeFile(advanceWindow, "");
        const receipt = await service.reassign(replacement);
        expect(receipt).toMatchObject({
          status: "completed",
          previousAssignmentId: assignmentId,
          previousAttemptId: attemptId,
        });
        expect(await service.reassign(replacement)).toEqual(receipt);
        await vi.waitFor(
          async () =>
            expect(await groupUsage()).toMatchObject({
              tokenReview: null,
              tokens: {
                limit: "68",
                charged: "56",
                reserved: "0",
                remaining: "12",
              },
            }),
          { timeout: 14_000 },
        );
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(2);
        return;
      }
      expect(admitted.admissionStatus).toBe("pending");
      const launched = admitted.members.find((member) => member.assignmentId);
      expect(launched).toMatchObject({
        status: "completed",
        attemptId: expect.any(String),
      });
      expect(
        admitted.members.filter((member) => member.assignmentId),
      ).toHaveLength(1);
      service.close();
      service = await openLocalDelegationService();
      await vi.waitFor(
        async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
        { timeout: 9_000 },
      );
      const resumed = await service.assignGroup(request);
      if (requestedLimit || reviewedRecovery) {
        const { policyDecisionId } = resumed;
        if (!policyDecisionId) throw new Error("Expected a funded decision.");
        const groupId = request.operationId;
        const snapshot = {
          groupId,
          policyDecisionId,
          tokenReview: reviewedRecovery
            ? { turnEstimate: "40", minimumLimit: "68" }
            : null,
          tokens: {
            limit: "60",
            reserved: "0",
            charged: "28",
            remaining: "32",
            overage: "0",
          },
          cost: null,
        };
        expect(await groupUsage()).toMatchObject(snapshot);
        expect(
          JSON.parse(
            admin(
              "budget",
              "delegation-spend",
              "usage",
              "fixture-project",
              "--group-decision",
              policyDecisionId,
            ),
          ),
        ).toMatchObject({
          operation_key: groupId,
          group_decision: policyDecisionId,
          tokens: snapshot.tokens,
          token_review: reviewedRecovery
            ? { turn_estimate: "40", minimum_limit: "68" }
            : null,
          cost: null,
        });
        // A read requires the client credential only, even for a group whose host uses a meter.
        const env = Object.fromEntries(
          Object.entries(process.env).filter(
            (pair): pair is [string, string] =>
              pair[1] !== undefined &&
              !pair[0].includes("METER") &&
              !pair[0].includes("APPROVAL"),
          ),
        );
        env.CONDUCTOR_SENTINEL_DELEGATION_ACCESS = "1";
        const cli = fileURLToPath(
          new URL(
            "../packages/orchestration/delegation/dist/cli.js",
            import.meta.url,
          ),
        );
        expect(
          JSON.parse(
            execFileSync(process.execPath, [cli, "group-usage"], {
              env,
              input: JSON.stringify({ groupId }),
              encoding: "utf8",
            }),
          ),
        ).toMatchObject(snapshot);
        const client = new Client({
          name: "funded-group-fixture",
          version: "1.0.0",
        });
        try {
          await client.connect(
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
          expect(
            await client.callTool({
              name: "inspect_delegation_group_usage",
              arguments: { groupId },
            }),
          ).toMatchObject({ structuredContent: snapshot });
          execFileSync(sentinelPython, [
            "-c",
            `
from sentinel import Sentinel
from pathlib import Path
import sys
db = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
policy = db.get_policy("delegation.read_group_usage")
draft = policy["draft"]
draft["rules"][0]["effect"] = "DENY"
updated = db.save_draft(draft, expected_generation=policy["draft_generation"])
db.publish(draft["id"], expected_generation=updated["draft_generation"])
`,
            root,
          ]);
          const denied = await client.callTool({
            name: "inspect_delegation_group_usage",
            arguments: { groupId },
          });
          expect(denied).toMatchObject({
            isError: true,
            structuredContent: { code: "policy_denied" },
          });
          expect(denied.structuredContent).not.toHaveProperty("tokens");
          expect(denied.structuredContent).not.toHaveProperty("tokenReview");
          expect(denied.structuredContent).not.toHaveProperty("costReview");
        } finally {
          await client.close();
        }
      }
      if (reviewedRecovery) {
        expect(resumed.admissionStatus).toBe("pending");
        expect(
          resumed.members.find((member) => !member.assignmentId),
        ).toMatchObject({
          status: "queued",
          error: { code: "delegation_group_tokens_reviewable" },
        });
        const balance = await groupUsage();
        expect(balance).toMatchObject({
          tokens: {
            limit: "60",
            reserved: "0",
            charged: "28",
            remaining: "32",
          },
          tokenReview: { turnEstimate: "40", minimumLimit: "68" },
        });
        if (!balance.tokenReview)
          throw new Error("Expected a reviewable group.");
        expect(
          await adjust(
            "recover-token-cap",
            "tokens",
            balance.tokens.limit,
            balance.tokenReview.minimumLimit,
            windowStart + 61_000,
          ),
        ).toMatchObject({ state: "scheduled" });
        service.close();
        service = await openLocalDelegationService();
        const waiting = await service.assignGroup(request);
        expect(waiting.admissionStatus).toBe("pending");
        expect(waiting.policyDecisionId).toBe(admitted.policyDecisionId);
        expect(waiting.members).toContainEqual(launched);
        expect(
          waiting.members.find((member) => !member.assignmentId),
        ).toMatchObject({
          operationId: resumed.members.find((member) => !member.assignmentId)
            ?.operationId,
          status: "queued",
          error: { code: "delegation_group_tokens_reviewable" },
        });
        const turns = async () =>
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n");
        expect(await turns()).toHaveLength(1);
        await writeFile(advanceWindow, "");
        const recovered = await service.assignGroup(request);
        expect(recovered.admissionStatus).toBe("completed");
        expect(
          recovered.members.filter((member) => member.assignmentId),
        ).toHaveLength(2);
        expect(recovered.members).toContainEqual(launched);
        expect(recovered.members.map((member) => member.operationId)).toEqual(
          admitted.members.map((member) => member.operationId),
        );
        await vi.waitFor(
          async () =>
            expect(await groupUsage()).toMatchObject({
              tokenReview: null,
              tokens: {
                limit: "68",
                reserved: "0",
                charged: "56",
                remaining: "12",
              },
            }),
          { timeout: 14_000 },
        );
        expect(await service.assignGroup(request)).toEqual(recovered);
        expect(await turns()).toHaveLength(2);
        return;
      }
      if (requestedLimit) {
        expect(resumed.members.filter((member) => member.assignmentId)).toEqual(
          [launched],
        );
        expect(
          resumed.members.filter(
            ({ error }) => error?.code === "delegation_group_tokens_exhausted",
          ),
        ).toHaveLength(2);
        expect(await service.assignGroup(request)).toEqual(resumed);
        await expect(
          service.assignGroup({ ...request, spendingLimit: { tokens: 62 } }),
        ).rejects.toMatchObject({ code: "conflict" });
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        return;
      }
      expect(
        resumed.members.filter((member) => member.assignmentId),
      ).toHaveLength(2);
      expect(resumed.members).toContainEqual(launched);
      await vi.waitFor(
        async () => expect(await usage()).toMatchObject({ used_tokens: 56 }),
        { timeout: 9_000 },
      );
      const final = await service.assignGroup(request);
      expect(
        final.members.filter((member) => member.assignmentId),
      ).toHaveLength(2);
      expect(final.members).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            status: "failed",
            error: expect.objectContaining({
              code: "delegation_group_tokens_exhausted",
            }),
          }),
        ]),
      );
      expect(await service.assignGroup(request)).toEqual(final);
      expect(
        (await readFile(join(native, "turns.jsonl"), "utf8"))
          .trim()
          .split("\n"),
      ).toHaveLength(2);
      expect(await usage()).toMatchObject({
        input_tokens: 46,
        output_tokens: 10,
      });
    } finally {
      await cleanIntegrationFixture(root, cleanup);
    }
  },
  process.platform === "win32" ? 480_000 : 75_000,
);
