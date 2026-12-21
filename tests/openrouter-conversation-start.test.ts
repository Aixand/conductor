import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import {
  mkdtemp,
  readFile,
  realpath,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import {
  ManagerHost,
  ManagerHostError,
} from "../packages/integrations/manager-suite/dist/index.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import { scheduledConversation } from "../packages/orchestration/automation-host/dist/targets.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { hash } from "../packages/orchestration/conversation/dist/scope.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";
import { SupervisionService } from "../packages/orchestration/supervision/dist/index.js";
import {
  renderDigest,
  runtimeInstructions,
} from "./fixtures/runtime-instructions.js";
import {
  cleanIntegrationFixture,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const opencode = process.env.CONDUCTOR_NATIVE_OPENCODE_BINARY;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const fixtures = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
const run = promisify(execFile);
const cli = fileURLToPath(
  new URL(
    "../packages/orchestration/conversation/dist/cli.js",
    import.meta.url,
  ),
);

test("OpenCode task admission requires an exact report-only decision", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1",
    token: "fixture",
    project: "fixture-project",
    actor: "fixture-actor",
  });
  const request = {
    operation: "delegation.assign",
    operationKey: "assign",
    target: "fixture",
    scope: "scope",
    route: "a".repeat(64),
    intentDigest: "b".repeat(64),
    context: { provider: "opencode", opencode_worker_tools: "report-only" },
  };
  const allow = {
    schema_version: 1,
    decision_id: "decision",
    effect: "ALLOW",
    reason: "allowed",
  };
  const send = vi.spyOn(globalThis, "fetch");
  try {
    for (const evidence of [{}, { codex_worker_restriction: "read-only" }]) {
      send.mockResolvedValueOnce(Response.json({ ...allow, ...evidence }));
      await expect(policy.authorize(request)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    }
    send.mockResolvedValueOnce(
      Response.json({ ...allow, opencode_worker_tools: "report-only" }),
    );
    expect(await policy.authorize(request)).toBe("decision");
  } finally {
    send.mockRestore();
  }
});

test.for([
  "cap",
  "model-readback",
  "retry",
  "fallback",
  "free-fallback",
  "from-codex-fallback",
  "to-codex-fallback",
  "resume",
  "rate",
  "batch",
  "supervision",
  "group",
  "chat",
  "paired",
  "project",
  "project-queue",
  "project-prompt-queue",
  "project-retry",
  "project-auto-queue",
  "project-interrupt",
  "project-close",
  "project-background",
  "project-free-queue",
  "chat-resume",
  "paired-resume",
  "chat-queue",
  "paired-queue",
  "paired-prompt-queue",
  "chat-free-queue",
  "paired-free-queue",
] as const)(
  "enforces the managed OpenRouter %s policy on native OpenCode session creation",
  {
    timeout: process.platform === "win32" ? 420_000 : 120_000,
  },
  async (variant, context) => {
    // Each concurrent scenario must poll against its own still-running test.
    const { expect } = context;
    const freeQueue = variant.endsWith("-free-queue");
    const autoQueue = variant === "project-auto-queue";
    const fromCodex = variant === "from-codex-fallback";
    const toCodex = variant === "to-codex-fallback";
    const cross = fromCodex || toCodex;
    const fallback = variant.endsWith("fallback");
    const projectPrompt = variant === "project-prompt-queue";
    const pairedPrompt = variant === "paired-prompt-queue";
    const scenario =
      variant.startsWith("project") || pairedPrompt
        ? "paired"
        : variant.replace(/-(free-)?(queue|resume)$/, "");
    if (!python || !opencode || !suite || !sentinelPython || !fixtures)
      return context.skip();
    if (scenario === "group" && !process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE)
      return context.skip();
    const policyPython = sentinelPython;
    const root = await mkdtemp(join(await realpath(tmpdir()), "orc-"));
    const cleanup: (() => void | Promise<void>)[] = [];
    let shutdown: Promise<void> | undefined;
    const close = () => (shutdown ??= cleanIntegrationFixture(root, cleanup));
    try {
      const sentinel = await startSentinel(
        root,
        undefined,
        variant.endsWith("-queue") || scenario === "model-readback"
          ? { conversationQueue: { limit: 1, timeout: 300 } }
          : undefined,
      );
      cleanup.push(() => sentinel.close());
      const fixture = spawn(
        python,
        [
          fileURLToPath(
            new URL(
              "./fixtures/openrouter-conversation-start.py",
              import.meta.url,
            ),
          ),
          root,
          suite,
          opencode,
          dirname(fixtures),
          scenario,
          ...(freeQueue ? ["free-queue"] : []),
        ],
        { stdio: ["pipe", "pipe", "inherit"] },
      );
      await once(fixture, "spawn");
      const exited = new Promise<number | null>((resolve) =>
        fixture.once("close", resolve),
      );
      cleanup.unshift(async () => {
        fixture.stdin.end();
        expect(await exited).toBe(0);
      });
      const lines = createInterface({ input: fixture.stdout });
      cleanup.unshift(() => {
        lines.close();
      });
      if (variant.startsWith("project")) context.onTestFinished(close, 90_000);
      const first = await lines[Symbol.asyncIterator]().next();
      if (first.done)
        throw new Error("OpenCode fixture stopped before registration");
      const {
        descriptor,
        workspace,
        environmentId,
        model,
        profiles,
        modelProxy,
        projectRetryMs,
      } = JSON.parse(first.value);
      await run(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = "conversation-quota"
batch = sys.argv[2] in ("batch", "group")
if batch:
    group = s.save_draft(dict(schema_version=1, id="openrouter-batch", operation="conversation.batch",
        scope=dict(type="project", id="fixture-project"), rules=[
        dict(id="allow-batch", effect="ALLOW", reason="Apply the key window per member.",
             when=dict(field="resource_id", op="exists"))]))
    s.publish("openrouter-batch", expected_generation=group["draft_generation"])
headroom = dict(all=[
    dict(field="context.quota_evidence_source", op="eq", value="managed_conversation_launch"),
    dict(field="context.quota_spending_cap_source", op="eq", value="openrouter_current_key"),
    dict(field="context.quota_spending_cap.remaining.usd", op="gte", value=10)])
if sys.argv[2] == "to-codex-fallback":
    headroom = dict(all=[
        dict(field="context.quota_allowance.remaining.percent", op="gte", value=50),
        dict(field="context.permission_mode", op="eq", value="read-only"),
        dict(field="context.max_background_agents", op="eq", value=0)])
if sys.argv[2].endswith("fallback"):
    free = sys.argv[2] == "free-fallback"
    headroom["all"].extend([
        dict(field="context.environment_id", op="eq", value=sys.argv[6]),
        dict(field="context.startup_primary_environment_id", op="eq", value=sys.argv[5]),
        dict(field="context.startup_fallback", op="eq", value=True),
        dict(field="context.startup_fallback_position", op="eq", value=1),
        dict(field="context.startup_cost_basis", op="eq",
             value="included_allowance" if sys.argv[2] == "to-codex-fallback" else
             "openrouter_free_requests" if free else "openrouter_purchased_credits")])
    if sys.argv[2] != "to-codex-fallback":
        headroom["all"].append(dict(field="context.quota_free_model_requests.remaining.requests" if free else
             "context.quota_purchased_credits.remaining.usd", op="gte", value=2))
launch = dict(all=list(headroom['all']))
review_prompt = sys.argv[3] in ("paired-prompt-queue", "project-prompt-queue")
if review_prompt:
    launch["all"].extend([
        dict(field="context.managed_resources.instruction_count",op="eq",value=1),
        dict(field="context.managed_resources.render_digest",op="eq",value=sys.argv[4])])
draft = s.save_draft(dict(schema_version=1, id=policy, operation="conversation.start",
    scope=dict(type="project", id="fixture-project"), rules=[
    dict(id="require-cap", effect="DENY", reason="Require at least ten dollars of verified headroom.", when={"not": launch}),
    dict(id="allow-cap", effect="ALLOW", reason="Verified headroom for this member.", when=launch) if batch or (not review_prompt and sys.argv[2] in ("chat", "paired", "resume", "retry", "supervision", "model-readback")) else
    dict(id="review-spend", effect="REQUIRE_APPROVAL", independent_reviewer=True,
         reason="Approve spend on the verified key.", when=launch)]),
    expected_generation=s.get_policy(policy)["draft_generation"])
s.publish(policy, expected_generation=draft["draft_generation"])
if sys.argv[2] == "model-readback":
    key = "conversation-send-model"
    draft = s.save_draft(dict(schema_version=1, id=key, operation="conversation.send",
        scope=dict(type="project", id="fixture-project"), rules=[
        dict(id="exact-model", effect="ALLOW", reason="Require the selected native model.",
             when=dict(field="context.model", op="eq", value=sys.argv[7]))]),
        expected_generation=s.get_policy(key)["draft_generation"])
    s.publish(key, expected_generation=draft["draft_generation"])
    import json
    from importlib.resources import files
    doc = json.loads(files("sentinel").joinpath("examples", "conversation-queue-model.json").read_text())
    doc["scope"]["id"] = "fixture-project"
    doc["rules"][0]["when"]["not"]["value"] = sys.argv[7]
    draft = s.save_draft(doc)
    s.publish(doc["id"], expected_generation=draft["draft_generation"])
if sys.argv[3] in ("retry", "resume", "chat-resume", "paired-resume", "project-retry"):
    import json
    from importlib.resources import files
    for name in ("openrouter-start-retry", "openrouter-replacement-retry"):
        doc = json.loads(files("sentinel").joinpath("examples", name + ".json").read_text())
        doc["scope"]["id"] = "fixture-project"
        draft = s.save_draft(doc)
        s.publish(doc["id"], expected_generation=draft["draft_generation"])
if sys.argv[2] == "retry":
    for operation in ("conversation.start", "conversation.send"):
        floor = json.loads(files("sentinel").joinpath("examples", "openrouter-purchased-floor.json").read_text())
        floor["scope"]["id"] = "fixture-project"
        floor["id"] += "-" + operation
        floor["operation"] = operation
        draft = s.save_draft(floor)
        s.publish(floor["id"], expected_generation=draft["draft_generation"])
if sys.argv[2] in ("retry", "resume"):
    doc = json.loads(files("sentinel").joinpath("examples", "openrouter-turn-retry.json").read_text())
    doc["scope"]["id"] = "fixture-project"
    doc["id"] = "conversation-send-model"
    doc["rules"].append(dict(id="handover", effect="REQUIRE_APPROVAL", independent_reviewer=True,
        reason="Review the new paying account before using it.",
        guard=dict(field="context.quota_payer_state", op="exists"),
        when=dict(field="context.quota_payer_state", op="eq", value="changed")))
    doc["rules"].append(dict(id="headroom", effect="ALLOW", reason="Allow turns with verified key headroom.",
        when=dict(all=headroom["all"][1:])))
    draft = s.save_draft(doc, expected_generation=s.get_policy(doc["id"])["draft_generation"])
    s.publish(doc["id"], expected_generation=draft["draft_generation"])
if sys.argv[2] == "supervision":
    for action in ("launch", "pause"):
        operation = "supervision." + action
        draft = s.save_draft(dict(schema_version=1, id=operation, operation=operation,
            scope=dict(type="project", id="fixture-project"), rules=[
                dict(id="supervisor", effect="ALLOW", reason="Allow fixture supervisor controls.",
                     when=dict(field="resource_id", op="exists"))]))
        s.publish(operation, expected_generation=draft["draft_generation"])
    turn = s.save_draft(dict(schema_version=1, id="conversation-send-model", operation="conversation.send",
        scope=dict(type="project", id="fixture-project"), rules=[
            dict(id="require-key", effect="ALLOW", reason="Require the supervisor key to have headroom.",
                 when=dict(all=headroom["all"][1:]))]),
        expected_generation=s.get_policy("conversation-send-model")["draft_generation"])
    s.publish("conversation-send-model", expected_generation=turn["draft_generation"])
if sys.argv[2] in ("chat", "paired"):
    eligible = dict(all=headroom["all"][1:] + [
        dict(field="context.quota_provider_retry_state", op="eq", value="ready"),
        dict(field="context.provider", op="eq", value="opencode"),
        dict(field="context.mcp_inventory_digest", op="exists"),
        dict(field="context.runtime_capabilities.provider", op="eq", value="opencode"),
        dict(field="context.runtime_capabilities.permission_digest", op="exists"),
        dict(field="context.mcp_capabilities.missing", op="eq", value=0),
        dict(field="context.mcp_inventory_tools", op="eq", value=0),
        dict(field="context.source", op="eq", value="suite_connect_project" if sys.argv[3].startswith("project") else "suite_chat_paired" if sys.argv[2]=="paired" else "suite_chat")])
    if sys.argv[3].endswith("-free-queue"):
        eligible["all"].extend([
            dict(field="context.quota_free_model_requests.state", op="eq", value="available"),
            dict(field="context.quota_free_model_requests.remaining.requests", op="gte", value=2)])
    if review_prompt or sys.argv[3] in ("chat-queue", "chat-free-queue"):
        eligible["all"].extend([
            dict(field="context.runtime_launch_snapshot", op="exists"),
            dict(field="context.runtime_capabilities.instruction_delivery", op="eq", value="entry_readback"),
            dict(field="context.runtime_capabilities.instruction_digest", op="eq", value=sys.argv[4])])
    else:
        eligible["all"].append({"not": dict(field="context.runtime_launch_snapshot", op="exists")})
    grant = s.save_draft(dict(schema_version=1, id="conversation-send-model", operation="conversation.send",
        scope=dict(type="project", id="fixture-project"), rules=[
        dict(id="deny-unverified", effect="DENY", reason="Require Chat key headroom.", when={"not": eligible}),
        dict(id="allow-turn", effect="ALLOW", reason="Verified Chat key headroom.", when=eligible)]),
        expected_generation=s.get_policy("conversation-send-model")["draft_generation"])
    s.publish("conversation-send-model", expected_generation=grant["draft_generation"])
    queue = s.save_draft(dict(schema_version=1, id="conversation-queue-dispatch-quota", operation="conversation.queue_dispatch",
        scope=dict(type="project", id="fixture-project"), rules=[
        dict(id="deny-unverified", effect="DENY", reason="Require current Chat key headroom.", when={"not": eligible}),
        dict(id="review-queue", effect="REQUIRE_APPROVAL", independent_reviewer=True,
             reason="Review this queued revision at lower headroom.", guard=eligible,
             when=dict(field="context.quota_spending_cap.remaining.usd", op="lt", value=50)),
        dict(id="allow-delivery", effect="ALLOW", reason="Verified queue headroom.", when=eligible)]),
        expected_generation=s.get_policy("conversation-queue-dispatch-quota")["draft_generation"])
    s.publish("conversation-queue-dispatch-quota", expected_generation=queue["draft_generation"])
if sys.argv[3] == "project-background":
    import json
    from importlib.resources import files
    for name in ("inventory", "process", "stop"):
        doc = json.loads(files("sentinel").joinpath("examples", f"paired-project-background-{name}.json").read_text())
        doc["scope"]["id"] = "fixture-project"
        draft = s.save_draft(doc)
        s.publish(doc["id"], expected_generation=draft["draft_generation"])
if sys.argv[3] == "project-close":
    policy = s.save_draft(dict(schema_version=1,id="paired-close",operation="conversation.close",
        scope=dict(type="project",id="fixture-project"), rules=[dict(id="review",effect="REQUIRE_APPROVAL",
        independent_reviewer=True, reason="Review closure of this project session.",
        when={"all":[dict(field="context.source",op="eq",value="suite_connect_project"),
                     dict(field="context.provider",op="eq",value="opencode")]})]))
    s.publish("paired-close", expected_generation=policy["draft_generation"])
if sys.argv[3] == "project-interrupt":
    policy = s.save_draft(dict(schema_version=1,id="paired-interrupt",operation="conversation.interrupt",
        scope=dict(type="project",id="fixture-project"), rules=[dict(id="review",effect="REQUIRE_APPROVAL",
        independent_reviewer=True, reason="Interrupt the reviewed project turn.",
        when={"all":[dict(field="context.source",op="eq",value="suite_connect_project"),
                     dict(field="context.turn_id",op="exists")]})]))
    s.publish("paired-interrupt", expected_generation=policy["draft_generation"])
if sys.argv[3] in ("retry", "resume", "chat-resume", "paired-resume"):
    replacement = dict(field="context.resume_mode", op="eq", value="replacement")
    eligible = dict(all=headroom["all"][1:] + [
        dict(field="context.quota_evidence_source", op="eq", value="managed_conversation_resume")])
    restore = s.save_draft(dict(schema_version=1, id="router-resume", operation="conversation.resume",
        scope=dict(type="project", id="fixture-project"), rules=[
            dict(id="attach", effect="ALLOW", reason="Live session.", when=dict(field="context.resume_mode", op="eq", value="attach")),
            dict(id="require-cap", effect="DENY", reason="Require a fresh replacement cap.", guard=replacement, when={"not": eligible}),
            dict(id="allow-restore", effect="ALLOW", reason="Verified session.", guard=replacement, when=eligible)]))
    s.publish("router-resume", expected_generation=restore["draft_generation"])
if sys.argv[2] == "group":
    import json
    from importlib.resources import files
    for name in ("assign", "reassign"):
        doc = json.loads(files("sentinel").joinpath("examples", "opencode-worker-tools.json").read_text())
        doc["id"] += "-" + name
        doc["scope"]["id"] = "fixture-project"
        doc["operation"] = "delegation." + name
        draft = s.save_draft(doc)
        s.publish(doc["id"], expected_generation=draft["draft_generation"])
    for name in ("assign_group", "assign", "reassign", "inspect"):
        key = "router-" + name
        grant = s.save_draft(dict(schema_version=1, id=key, operation="delegation." + name,
            scope=dict(type="project", id="fixture-project"), rules=[
                dict(id="verified-task", effect="ALLOW", reason="Require verified headroom for each assignment.",
                     when=headroom if name in ("assign", "reassign") else dict(field="resource_id", op="exists"))]))
        s.publish(key, expected_generation=grant["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        scenario,
        variant,
        renderDigest,
        environmentId,
        profiles.backup ?? "",
        model,
      ]);
      const target = (environmentId: string, codex: boolean) => ({
        provider: codex ? "codex" : "opencode",
        environmentId,
        model: codex ? "fixture-model" : model,
      });
      const routeFile = join(root, "route.json");
      let classified = false;
      const invoke = async (
        operationId: string,
        approvalId?: string,
        selected = environmentId,
      ) => {
        const batch = scenario === "batch";
        const child = run(process.execPath, [cli, batch ? "batch" : "start"], {
          env: {
            ...process.env,
            CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
            CONDUCTOR_STATE_DIR: join(root, "state"),
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_AUTHORITY: "standalone",
            CONDUCTOR_CONNECT_FD: "",
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
            CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
            CONDUCTOR_SENTINEL_APPROVAL_OPERATION: approvalId && operationId,
            ...(classified && {
              CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE: routeFile,
            }),
            ...(fallback && {
              CONDUCTOR_CONVERSATION_START_FALLBACKS: JSON.stringify([
                target(environmentId, fromCodex),
                {
                  ...target(profiles.backup, toCodex),
                  ...(cross && { reviewTransition: true }),
                },
              ]),
            }),
          },
        });
        const launch = (environmentId: string) => ({
          ...target(environmentId, fromCodex),
          cwd: workspace,
          ...(operationId === "pinned" && { maxBackgroundAgents: 0 }),
        });
        child.child.stdin?.end(
          JSON.stringify(
            batch
              ? {
                  operationId,
                  concurrency: 2,
                  launches: [environmentId, profiles.alias, profiles.other].map(
                    (id) => ({
                      mode: "conversation",
                      ...launch(id),
                    }),
                  ),
                }
              : { operationId, ...launch(selected) },
          ),
        );
        return child.then(
          ({ stdout }) => JSON.parse(stdout),
          (error) => JSON.parse(error.stderr),
        );
      };
      const approve = async (approvalId: string) => {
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
      };
      const review = async (key: string, profile = environmentId) => {
        const pending = await invoke(key, undefined, profile);
        expect(pending, JSON.stringify(pending)).toMatchObject({
          code: "policy_approval_required",
          approvalId: expect.any(String),
        });
        await approve(pending.approvalId);
        return pending.approvalId;
      };
      const cap = (value: number) =>
        writeFile(join(workspace, "remaining"), String(value));
      const sessions = async () =>
        (await readFile(join(root, "sessions"), "utf8")).trim().split("\n");
      const setLimit = (maximum: number) =>
        run(policyPython, [
          "-c",
          `import sys
from sentinel import Sentinel
Sentinel(sys.argv[1]).set_delegation_provider_starts("fixture-project", window_seconds=600,
    max_starts=int(sys.argv[2]), reason="Check native key routing across profiles.")`,
          join(root, "sentinel.sqlite3"),
          String(maximum),
        ]);
      if (cross) {
        const manager = await ManagerHost.connect(descriptor);
        const primary = target(environmentId, fromCodex);
        const backup = target(profiles.backup, toCodex);
        const grant = async (destination: typeof primary) =>
          writeFile(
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
                      provider: destination.provider,
                      environmentId: destination.environmentId,
                    },
                  ],
                },
              ],
            }),
          );
        const rejected = join(profiles.codexHome, "quota-rejected");
        const balance = join(workspace, "offline-cap-work", "purchased");
        await setLimit(1);
        const refresh = () =>
          run(python, [
            "-c",
            `from agent_manager import Manager
from pathlib import Path
import sys
root = Path(sys.argv[1])
manager = Manager("codex", config=root/"providers.toml", root=root/"agents")
result = manager.budget("offline", refresh=True, cwd=root/"workspace")
assert result["status"] in ("ok", "partial"), result["status"]`,
            root,
          ]);
        if (fromCodex) await writeFile(rejected, "");
        await refresh();
        await writeFile(balance, fromCodex ? "5.25" : "0.25");
        expect(await invoke("unclassified")).toMatchObject({
          code: "data_classification_denied",
        });
        classified = true;
        await grant(primary);
        expect(await invoke("wrong-grant")).toMatchObject({
          code: "data_classification_denied",
        });
        await grant(backup);
        if (fromCodex)
          expect(await invoke("pinned")).toMatchObject({ code: "unsupported" });
        const pendingBudget = await review("budget");
        const budget = (limit: number) =>
          run(policyPython, [
            "-c",
            `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
project = "fixture-project"
limit = int(sys.argv[2])
s.set_daily_token_budget(project, limit)
s.set_usage_admission(project, "tokens", "enforce")
if limit == 50:
    job = s.evaluate(dict(schema_version=1, operation="job.run", project_id=project,
        actor_id="fixture-actor", resource_id="other-work", usage_estimate=dict(tokens=50),
        context=dict(conductor_operation="workflow.submit")))
    assert job["effect"] == "ALLOW", job["reason"]`,
            join(root, "sentinel.sqlite3"),
            String(limit),
          ]);
        await budget(50);
        expect(await invoke("budget", pendingBudget)).toMatchObject({
          code: "policy_denied",
        });
        await expect(sessions()).rejects.toMatchObject({ code: "ENOENT" });
        await budget(100);
        const approval = await review("switch");
        const response = await fetch(
          `${sentinel.url}/v1/approvals/${approval}`,
          {
            headers: { authorization: `Bearer ${sentinel.operator}` },
          },
        );
        const selected = (await response.json()).request.context;
        expect(selected).toMatchObject({
          provider: backup.provider,
          environment_id: backup.environmentId,
          model: backup.model,
          startup_primary_provider: primary.provider,
          startup_primary_model: primary.model,
          startup_primary_cost_basis: fromCodex
            ? "included_allowance"
            : "openrouter_purchased_credits",
          startup_cost_basis: toCodex
            ? "included_allowance"
            : "openrouter_purchased_credits",
          conversation_data: { classification: "internal" },
          ...(toCodex
            ? { permission_mode: "read-only", max_background_agents: 0 }
            : { quota_purchased_credits: { remaining: { usd: 5 } } }),
        });
        expect(selected).not.toHaveProperty("startup_exhausted_targets");
        await grant(primary);
        expect(await invoke("switch", approval)).toMatchObject({
          code: "data_classification_denied",
        });
        await expect(sessions()).rejects.toMatchObject({ code: "ENOENT" });
        await grant(backup);
        const started = await invoke("switch", approval);
        expect(started, JSON.stringify(started)).toMatchObject({
          status: "completed",
          launch: backup,
        });
        if (toCodex)
          expect(
            await readFile(join(profiles.codexHome, "access.jsonl"), "utf8"),
          ).toContain("read-only");
        const other = await review("next-switch");
        expect(await invoke("next-switch", other)).toMatchObject({
          status: "pending",
          error: { code: "provider_start_waiting" },
        });
        if (fromCodex) {
          await rm(rejected);
          await refresh();
        } else await writeFile(balance, "5.25");
        expect(await invoke("next-switch", other)).toMatchObject({
          code: "startup_target_changed",
        });
        expect(await invoke("switch", approval)).toMatchObject({
          conversationId: started.conversationId,
          launch: backup,
        });
        expect(await sessions()).toHaveLength(1);
        return;
      }
      if (fallback) {
        const free = variant === "free-fallback";
        const balance = (name: string, left: number) =>
          writeFile(
            join(
              workspace,
              `offline-cap-${name}`,
              free ? "free-requests" : "purchased",
            ),
            String(free ? left : left + 0.25),
          );
        await setLimit(1);
        await balance("backup", 5);
        // Missing primary evidence is not exhaustion. Positive but insufficient
        // headroom must reach policy, never the next target.
        expect(await invoke("unknown")).toMatchObject({
          code: "startup_quota_unavailable",
        });
        await balance("work", 1);
        expect(await invoke("low")).toMatchObject({ code: "policy_denied" });
        await balance("work", 0);
        await balance("backup", 0);
        expect(await invoke("empty")).toMatchObject({
          code: "startup_quota_exhausted",
        });
        await balance("backup", 5);
        const operationKey = free ? "recovered-primary" : "alternate";
        const approvalId = await review(operationKey);
        const response = await fetch(
          `${sentinel.url}/v1/approvals/${approvalId}`,
          {
            headers: { authorization: `Bearer ${sentinel.operator}` },
          },
        );
        expect(response.status).toBe(200);
        const selected = (await response.json()).request.context;
        expect(selected).toMatchObject({
          provider: "opencode",
          model,
          environment_id: profiles.backup,
          startup_primary_environment_id: environmentId,
          startup_fallback_position: 1,
          quota_spending_cap: { remaining: { usd: 55 } },
          ...(free
            ? { quota_free_model_requests: { remaining: { requests: 5 } } }
            : { quota_purchased_credits: { remaining: { usd: 5 } } }),
        });
        expect(selected).not.toHaveProperty("quota_connection_id");
        expect(selected).not.toHaveProperty("quota_buckets");
        expect(selected).not.toHaveProperty("startup_exhausted_targets");
        await expect(sessions()).rejects.toMatchObject({ code: "ENOENT" });
        const checkReservation = async () => {
          const policy = new SentinelPolicy({
            url: sentinel.url,
            project: "fixture-project",
            actor: "fixture-actor",
            token: sentinel.client,
            approval: { operationKey, approvalId },
          });
          const changeBudget = (mode: string) =>
            run(policyPython, [
              "-c",
              `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
s.set_daily_token_budget("fixture-project", 50)
s.set_usage_admission("fixture-project", "tokens", sys.argv[2])`,
              join(root, "sentinel.sqlite3"),
              mode,
            ]);
          const reserve = policy.reserveConversationProviderStart.bind(policy);
          vi.spyOn(
            policy,
            "reserveConversationProviderStart",
          ).mockImplementationOnce(async (input) => {
            if (!free) await changeBudget("require_estimate");
            const reservation = await reserve(input);
            if (free) {
              expect(reservation?.state).toBe("reserved");
              await balance("work", 5);
            }
            return reservation;
          });
          const service = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor),
            workspace,
            stateDirectory: join(root, "state"),
            authority: "standalone",
            policy,
            quotaMaxAge: 180,
            startFallbacks: [
              { provider: "opencode", environmentId, model },
              { provider: "opencode", environmentId: profiles.backup, model },
            ],
          });
          try {
            const held = await service.start({
              provider: "opencode",
              environmentId,
              model,
              cwd: workspace,
              operationId: operationKey,
            });
            expect(held, JSON.stringify(held)).toMatchObject(
              free
                ? {
                    status: "failed",
                    error: { code: "startup_target_changed" },
                  }
                : {
                    status: "pending",
                    error: {
                      code: "provider_start_waiting",
                      message: expect.stringMatching(/project budget/i),
                    },
                  },
            );
            await expect(sessions()).rejects.toMatchObject({ code: "ENOENT" });
          } finally {
            service.close();
            if (free) await balance("work", 0);
            else await changeBudget("advisory");
          }
        };
        await checkReservation();
        if (free) {
          expect(await invoke(operationKey, approvalId)).toMatchObject({
            status: "failed",
            error: { code: "startup_target_changed" },
          });
        }
        const approval = free ? await review("alternate") : approvalId;
        const started = await invoke("alternate", approval);
        expect(started, JSON.stringify(started)).toMatchObject({
          status: "completed",
          conversationId: expect.any(String),
          launch: {
            provider: "opencode",
            environmentId: profiles.backup,
            model,
          },
        });
        const other = await review("same-payer");
        expect(await invoke("same-payer", other)).toMatchObject({
          status: "pending",
          error: { code: "provider_start_waiting" },
        });
        await balance("work", 5);
        expect(await invoke("same-payer", other)).toMatchObject({
          code: "startup_target_changed",
        });
        expect(await invoke("alternate", approval)).toMatchObject({
          conversationId: started.conversationId,
          launch: { environmentId: profiles.backup, model },
        });
        expect(await sessions()).toHaveLength(1);
        return;
      }
      if (scenario === "supervision") {
        await setLimit(1);
        const occupied = await invoke("direct-start");
        expect(occupied, JSON.stringify(occupied)).toMatchObject({
          status: "completed",
        });
        const manager = await ManagerHost.connect(descriptor);
        const policy = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "fixture-actor",
          token: sentinel.client,
        });
        const directory = join(root, "supervisor-state");
        const open = async () => {
          const runtime = await ConversationService.open({
            owner: manager,
            workspace,
            stateDirectory: directory,
            policy,
            quotaMaxAge: 180,
          });
          return {
            runtime,
            monitors: new SupervisionService({
              directory,
              scope: "fixture-openrouter",
              conversations: runtime,
              policy,
            }),
          };
        };
        let { runtime, monitors } = await open();
        const create = async (key: string) =>
          (
            await monitors.create({
              key,
              mandate: {
                title: key,
                instruction: "Run the offline supervisor evaluation.",
                evaluateOnCreate: true,
                supervisor: {
                  launch: {
                    provider: "opencode",
                    environmentId: profiles.alias,
                    model,
                    cwd: workspace,
                  },
                },
              },
            })
          ).monitor;
        const starts = vi.spyOn(manager, "start");
        try {
          const keep = await create("waiting-supervisor");
          const stale = await create("paused-supervisor");
          const launchKey = (monitor: typeof keep) =>
            `supervision:${hash([monitor.id, "launch", String(monitor.generation)])}`;
          const key = launchKey(keep);
          await monitors.tick();
          expect(await sessions()).toHaveLength(1);
          expect(starts).not.toHaveBeenCalled();
          const waiting = async (monitor: typeof keep) => {
            expect(monitors.activity(monitor.id).items).not.toContainEqual(
              expect.objectContaining({ kind: "owner_unavailable" }),
            );
            const receipt = await runtime.inspectOperation(launchKey(monitor));
            expect(receipt).toMatchObject({
              conversationId: null,
              ownerAttemptId: null,
            });
            expect(monitors.inspect(monitor.id)).toMatchObject({
              evaluation: { phase: "launching" },
            });
            return receipt;
          };
          const pending = await waiting(keep);
          await waiting(stale);
          await monitors.applyOperatorControl({
            name: "pause",
            key: "cancel-waiting",
            monitorId: stale.id,
          });
          monitors.close();
          runtime.close();
          ({ runtime, monitors } = await open());
          await monitors.tick();
          expect(await sessions()).toHaveLength(1);
          await setLimit(2);
          await monitors.tick();
          const started = await runtime.inspectOperation(key);
          expect(started, JSON.stringify(started)).toMatchObject({
            status: "completed",
            ownerOperationId: pending.ownerOperationId,
            conversationId: expect.any(String),
          });
          expect(starts).toHaveBeenCalledTimes(1);
          expect(starts.mock.calls[0]?.[0].expectedStartRoute).toMatchObject({
            provider: "opencode",
            model,
            operation_id: pending.ownerOperationId,
            route_key: expect.stringMatching(/^native-openrouter:/),
          });
          expect(monitors.inspect(stale.id)).toMatchObject({
            monitor: { state: "paused", supervisorId: null },
            evaluation: null,
          });
          await vi.waitFor(
            async () =>
              expect(await readFile(join(root, "evaluations"), "utf8")).toBe(
                "evaluation\n",
              ),
            { timeout: 20000 },
          );
          await monitors.tick();
          expect(await invoke("over-limit")).toMatchObject({
            status: "pending",
            error: { code: "provider_start_waiting" },
          });
          expect(await sessions()).toHaveLength(2);

          // The key can lose headroom after Sentinel authorizes the slot.
          // A proved refusal before session creation must give that slot back.
          const changed = await create("cap-changed");
          const refusedKey = launchKey(changed);
          await writeFile(join(root, "drop-after-review"), "1");
          await setLimit(3);
          await monitors.tick();
          expect(await runtime.inspectOperation(refusedKey)).toMatchObject({
            status: "failed",
            error: { code: "quota_evidence_changed" },
          });
          expect(monitors.inspect(changed.id)).toMatchObject({
            monitor: { supervisorId: null },
            evaluation: null,
          });
          expect(await sessions()).toHaveLength(2);
          await rm(join(root, "drop-after-review"));
          await cap(55);
          expect(await invoke("over-limit")).toMatchObject({
            status: "completed",
          });
          expect(await sessions()).toHaveLength(3);
          expect(await readFile(join(root, "evaluations"), "utf8")).toBe(
            "evaluation\n",
          );
        } finally {
          starts.mockRestore();
          monitors.close();
          runtime.close();
        }
        return;
      }
      if (scenario === "chat" || scenario === "paired") {
        const embedded = async (
          operation:
            | "chat-create"
            | "chat-create-status"
            | "cleanup"
            | "project-relay"
            | "paired-create"
            | "paired-status"
            | "paired-cleanup"
            | "chat-queue"
            | "chat-queue-edit"
            | "catalog-sweep"
            | "queue-restore"
            | "chat-open"
            | "chat-backend-resume"
            | "chat-send",
          args: Record<string, unknown> = {},
          loseReply = false,
          dropCap: boolean | "after-read" = false,
        ) => {
          const { stdout } = await run(
            python,
            [
              fileURLToPath(
                new URL(
                  "./fixtures/suite-embedded-chat-owner.py",
                  import.meta.url,
                ),
              ),
              root,
              suite,
              operation,
              JSON.stringify(args),
            ],
            {
              signal:
                operation === "project-relay" ? context.signal : undefined,
              env: {
                ...process.env,
                ...(modelProxy && {
                  HTTPS_PROXY: modelProxy,
                  https_proxy: modelProxy,
                  NO_PROXY: "127.0.0.1,localhost",
                  no_proxy: "127.0.0.1,localhost",
                  NODE_EXTRA_CA_CERTS: join(root, "model.pem"),
                  SSL_CERT_FILE: join(root, "model.pem"),
                }),
                SUITE_CONDUCTOR_CHAT_ROUTE: "1",
                SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE: "1",
                AIXAND_CONNECT_MANAGED_OPENCODE: "1",
                ...((pairedPrompt || projectPrompt) && {
                  AIXAND_CONNECT_PROJECT_PROMPT_STORE: join(
                    workspace,
                    "runtime-prompts",
                  ),
                }),
                CONVERSATION_MANAGER_OPENCODE_MCP_INVENTORY: "1",
                CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1",
                CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY: "1",
                CONDUCTOR_FIXTURE_DROP_OPENROUTER_CAP:
                  dropCap === "after-read" ? dropCap : dropCap ? "1" : "0",
                CONDUCTOR_FIXTURE_ROUTER_QUEUE: variant.endsWith("-queue")
                  ? "1"
                  : "0",
                ...(variant === "project-background" && {
                  CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: "1",
                }),
                CONDUCTOR_FIXTURE_PROBE_RESUME:
                  variant === "paired-resume" ? "1" : "0",
                CONDUCTOR_FIXTURE_DROP_CHAT_COMPANION_REPLY:
                  operation === "catalog-sweep" && loseReply ? "1" : "0",
                CONDUCTOR_FIXTURE_STRIP_PROJECT_SNAPSHOT: args.stripSnapshot
                  ? "1"
                  : "0",
                CONDUCTOR_FIXTURE_DROP_COMPANION_START_REPLY: loseReply
                  ? "1"
                  : "0",
                SUITE_CONDUCTOR_CLI: cli,
                SUITE_CONDUCTOR_PROJECT_AUTO_RELEASE: "1",
                CONDUCTOR_WORKSPACE: workspace,
                CONDUCTOR_STATE_DIR: join(root, "embedded-conductor"),
                CONDUCTOR_SENTINEL_URL: sentinel.url,
                CONDUCTOR_SENTINEL_MODE: "enforce",
                CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
                CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
                CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
                CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
                CONDUCTOR_FIXTURE_DROP_SUITE_START_REPLY: loseReply ? "1" : "0",
              },
            },
          );
          return JSON.parse(stdout);
        };
        const confirmLateSpend = async () => {
          const counter = join(
            workspace,
            freeQueue ? "free-requests" : "remaining",
          );
          expect(await readFile(counter, "utf8")).toBe("1");
          await expect(
            readFile(join(workspace, "spend-after-read")),
          ).rejects.toMatchObject({
            code: "ENOENT",
          });
          await writeFile(counter, freeQueue ? "5" : "55");
        };
        if (variant.startsWith("project")) {
          // On timeout the bridge may still be awaiting a model reply. Release
          // the held prompt before stopping workers through a fresh connection.
          cleanup.unshift(
            () => rm(join(workspace, "hold"), { force: true }),
            async () => {
              await embedded("paired-cleanup");
            },
          );
          const project = (
            profile: string,
            command: Record<string, unknown>,
            lost = false,
            drift: boolean | "after-read" = false,
          ) =>
            embedded(
              "project-relay",
              { provider: "opencode", model, profile, command },
              lost,
              drift,
            );
          const launch = (profile: string, operationId: string) => ({
            name: "start",
            provider: "opencode",
            model,
            environmentId: profiles[profile],
            operationId,
          });
          try {
            if (variant === "project-background") {
              await writeFile(join(root, "seed-terminal"), "");
              const open = await project(
                "other",
                launch("other", "terminal-session"),
              );
              expect(open, JSON.stringify(open)).toMatchObject({
                response: { status: "completed" },
              });
              const conversationId = open.response.conversationId;
              const reviewRead = async (
                command: Record<string, unknown>,
                loseReply = false,
              ) => {
                const pending = await project("other", command);
                expect(pending, JSON.stringify(pending)).toMatchObject({
                  error: { code: "policy_approval_required" },
                });
                expect(JSON.stringify(pending)).not.toContain(
                  "fixture-terminal-ready",
                );
                const approval = pending.recovery.sentinel.approvalId;
                await approve(approval);
                return embedded("project-relay", {
                  provider: "opencode",
                  profile: "other",
                  model,
                  command,
                  approval,
                  loseReply,
                });
              };
              const activity = await reviewRead({
                name: "background",
                conversationId,
              });
              expect(activity, JSON.stringify(activity)).toMatchObject({
                response: {
                  processesAvailability: "ready",
                  processes: [{ id: expect.any(String), canStop: true }],
                },
              });
              const processId = activity.response.processes[0].id;
              const output = await reviewRead({
                name: "background-process",
                conversationId,
                processId,
              });
              expect(output).toMatchObject({
                response: {
                  text: expect.stringContaining("fixture-terminal-ready"),
                },
              });
              await cap(0);
              const stop = {
                name: "background-stop",
                conversationId,
                processId,
                operationId: "stop-terminal",
              };
              const lost = await reviewRead(stop, true);
              expect(lost, JSON.stringify(lost)).toMatchObject({
                response: { status: "uncertain" },
              });
              const recovered = await project("other", stop);
              expect(recovered, JSON.stringify(recovered)).toMatchObject({
                response: {
                  status: "completed",
                  conversationId,
                  policyDecisionId: lost.response.policyDecisionId,
                },
              });
              expect((await project("other", stop)).response).toEqual(
                recovered.response,
              );
              return;
            }
            if (variant === "project-retry") {
              const opened = await project(
                "other",
                launch("other", "retry-session"),
              );
              expect(opened).toMatchObject({
                response: { status: "completed" },
              });
              const conversationId = opened.response.conversationId;
              const send = (operationId: string) =>
                project("other", {
                  name: "send",
                  conversationId,
                  operationId,
                  text: "offline project retry",
                });
              const result = (turnId: string) =>
                expect.poll(
                  async () =>
                    (
                      await project("other", {
                        name: "result",
                        conversationId,
                        turnId,
                      })
                    ).response,
                  { timeout: 30_000, interval: 500 },
                );
              const reject = join(root, "reject");
              await writeFile(reject, "1");
              const first = await send("refused");
              expect(first, JSON.stringify(first)).toMatchObject({
                response: { status: "accepted", turnId: expect.any(String) },
              });
              await result(first.response.turnId).toMatchObject({
                status: "failed",
                error: {
                  code: "provider_rate_limited",
                  retry_after_ms: projectRetryMs,
                },
              });
              const observed = Date.now();
              await rm(reject);
              // The fixture records the attempt before returning its 429. Check
              // admission inside that window, before starting another owner.
              const refusedAt = (await stat(join(root, "attempts"))).mtimeMs;
              const early = await send("too-early");
              expect(Date.now()).toBeLessThan(refusedAt + projectRetryMs);
              expect(early, JSON.stringify(early)).toMatchObject({
                error: { code: "policy_denied" },
              });
              // Each paired session has its own store. The native lease blocks a
              // second owner independently of the first session's retry timer.
              const secondOwner = () =>
                project("other", launch("other", "held-start"));
              const busy = { error: { code: "environment_busy" } };
              const held = await secondOwner();
              expect(held, JSON.stringify(held)).toMatchObject(busy);
              expect((await send("refused")).response.turnId).toBe(
                first.response.turnId,
              );
              const attempts = () => readFile(join(root, "attempts"), "utf8");
              expect(await attempts()).toBe("attempt\n");
              await new Promise((resolve) =>
                setTimeout(
                  resolve,
                  Math.max(0, observed + projectRetryMs - Date.now()),
                ),
              );
              const retry = await send("retry");
              expect(retry, JSON.stringify(retry)).toMatchObject({
                response: { status: "accepted", turnId: expect.any(String) },
              });
              await result(retry.response.turnId).toMatchObject({
                status: "completed",
                final_text: "Offline result",
              });
              expect(await attempts()).toBe("attempt\nattempt\n");
              expect(await secondOwner()).toMatchObject(busy);
              return;
            }
            if (
              variant.endsWith("-queue") ||
              variant === "project-interrupt" ||
              variant === "project-close"
            ) {
              const start = launch("other", "queue-session");
              const openWithPrompt = async () => {
                const {
                  publisher,
                  package: pkg,
                  prompt,
                  revision,
                } = await runtimeInstructions(python, workspace);
                const instructions = {
                  publisher,
                  package: pkg,
                  prompt,
                  revision,
                };
                const command = {
                  ...start,
                  projectResources: { instructions },
                };
                const pending = await project("other", command);
                expect(pending, JSON.stringify(pending)).toMatchObject({
                  error: { code: "policy_approval_required" },
                });
                const approval = pending.recovery.sentinel.approvalId;
                const details = await fetch(
                  `${sentinel.url}/v1/approvals/${approval}`,
                  {
                    headers: { authorization: `Bearer ${sentinel.operator}` },
                  },
                );
                const review = (await details.json()).request.context
                  .managed_resources;
                expect(review).toMatchObject({
                  instructions: [instructions],
                  instruction_count: 1,
                  skill_count: 0,
                  render_digest: renderDigest,
                  snapshot_digest: expect.stringMatching(/^sha256:/u),
                });
                expect(JSON.stringify([pending, review])).not.toMatch(
                  /private-instructions|runtime-prompts/u,
                );
                await approve(approval);
                const target = {
                  provider: "opencode",
                  model,
                  profile: "other",
                };
                const lost = await embedded(
                  "project-relay",
                  { ...target, command, approval },
                  true,
                );
                expect(lost, JSON.stringify(lost)).toMatchObject({
                  response: { status: "uncertain" },
                });
                const lookup = {
                  name: "operation",
                  operationId: start.operationId,
                };
                const stripped = await embedded("project-relay", {
                  ...target,
                  command: lookup,
                  stripSnapshot: true,
                });
                expect(stripped, JSON.stringify(stripped)).toMatchObject({
                  error: { code: "receipt_mismatch" },
                });
                const accepted = await project("other", lookup);
                expect(accepted, JSON.stringify(accepted)).toMatchObject({
                  response: {
                    status: "completed",
                    resourceSnapshotRef: review.snapshot_digest,
                  },
                });
                expect((await project("other", command)).response).toEqual(
                  accepted.response,
                );
                return accepted;
              };
              const opened = projectPrompt
                ? await openWithPrompt()
                : await project("other", start);
              expect(opened, JSON.stringify(opened)).toMatchObject({
                response: { status: "completed" },
              });
              const conversationId = opened.response.conversationId;
              expect(
                await project("other", {
                  name: "capabilities",
                  conversationId,
                }),
              ).toMatchObject({
                response: {
                  operations: {
                    close_session: { supported: true },
                    queue_update: { supported: true, actions: ["enqueue"] },
                  },
                  queue_modes: { after_turn: { supported: true } },
                },
              });
              const hold = join(workspace, "hold");
              await writeFile(hold, "");
              const first = await project("other", {
                name: "send",
                conversationId,
                operationId: "active-turn",
                text: "hold offline Chat",
              });
              expect(first, JSON.stringify(first)).toMatchObject({
                response: { status: "accepted" },
              });
              const turnId = first.response.turnId;
              await expect
                .poll(
                  () =>
                    readFile(join(workspace, "running"), "utf8").then(
                      () => true,
                      () => false,
                    ),
                  { timeout: 20000 },
                )
                .toBe(true);
              if (variant === "project-close") {
                const close = {
                  name: "close",
                  conversationId,
                  operationId: "close-idle",
                };
                const reviewed = async (
                  operationId: string,
                  loseReply = false,
                ) => {
                  const command = { ...close, operationId };
                  const pending = await project("other", command);
                  expect(pending, JSON.stringify(pending)).toMatchObject({
                    error: { code: "policy_approval_required" },
                  });
                  const approval = pending.recovery.sentinel.approvalId;
                  const info = await fetch(
                    `${sentinel.url}/v1/approvals/${approval}`,
                    {
                      headers: { authorization: `Bearer ${sentinel.operator}` },
                    },
                  );
                  expect((await info.json()).request.context).toMatchObject({
                    source: "suite_connect_project",
                    provider: "opencode",
                    environment_id: profiles.other,
                    device_instance_id: expect.any(String),
                  });
                  await approve(approval);
                  return embedded("project-relay", {
                    provider: "opencode",
                    model,
                    profile: "other",
                    command,
                    approval,
                    loseReply,
                  });
                };
                try {
                  await cap(0);
                  const busy = await reviewed("close-while-running");
                  expect(busy, JSON.stringify(busy)).toMatchObject({
                    response: { status: "failed", error: { code: "busy" } },
                  });
                } finally {
                  await rm(hold, { force: true });
                }
                const result = { name: "result", conversationId, turnId };
                await expect
                  .poll(
                    async () =>
                      (await project("other", result)).response?.final_text,
                    { timeout: 30000, interval: 500 },
                  )
                  .toBe("Offline result");
                const lost = await reviewed(close.operationId, true);
                expect(lost, JSON.stringify(lost)).toMatchObject({
                  response: { status: "uncertain" },
                });
                const lookup = {
                  name: "operation",
                  operationId: close.operationId,
                };
                const changed = await embedded("project-relay", {
                  provider: "opencode",
                  model,
                  profile: "other",
                  command: lookup,
                  changeUsage: true,
                });
                expect(changed, JSON.stringify(changed)).toMatchObject({
                  catalogChangedAtHandoff: true,
                  response: { status: "uncertain" },
                });
                const recovered = await project("other", lookup);
                expect(recovered, JSON.stringify(recovered)).toMatchObject({
                  response: { status: "completed", conversationId },
                });
                expect((await project("other", close)).response).toEqual(
                  recovered.response,
                );
                expect(
                  await project("other", { name: "inspect", conversationId }),
                ).toMatchObject({
                  response: { closed: true, active_turn: null },
                });
                expect(await project("other", result)).toMatchObject({
                  response: {
                    status: "completed",
                    final_text: "Offline result",
                  },
                });
                return;
              }
              if (variant === "project-interrupt") {
                try {
                  await cap(0);
                  const stop = {
                    name: "interrupt",
                    conversationId,
                    turnId,
                    operationId: "stop-project-turn",
                  };
                  const pending = await project("other", stop);
                  expect(pending, JSON.stringify(pending)).toMatchObject({
                    error: { code: "policy_approval_required" },
                  });
                  const approval = pending.recovery.sentinel.approvalId;
                  const info = await fetch(
                    `${sentinel.url}/v1/approvals/${approval}`,
                    {
                      headers: { authorization: `Bearer ${sentinel.operator}` },
                    },
                  );
                  expect((await info.json()).request.context).toMatchObject({
                    turn_id: turnId,
                    source: "suite_connect_project",
                    provider: "opencode",
                    environment_id: profiles.other,
                  });
                  await approve(approval);
                  const submitted = await embedded("project-relay", {
                    provider: "opencode",
                    model,
                    profile: "other",
                    command: stop,
                    approval,
                  });
                  expect(submitted, JSON.stringify(submitted)).toMatchObject({
                    response: {
                      turnId,
                      status: expect.stringMatching(/^(accepted|completed)$/),
                    },
                  });
                  await expect
                    .poll(
                      async () =>
                        (
                          await project("other", {
                            name: "operation",
                            operationId: stop.operationId,
                          })
                        ).response,
                      { timeout: 30000, interval: 400 },
                    )
                    .toMatchObject({ turnId, status: "completed" });
                  expect(
                    await project("other", {
                      name: "result",
                      conversationId,
                      turnId,
                    }),
                  ).toMatchObject({ response: { status: "cancelled" } });
                  expect(await project("other", stop)).toMatchObject({
                    response: { status: "completed", turnId },
                  });
                } finally {
                  await writeFile(join(workspace, "interrupted"), "");
                  await rm(hold, { force: true });
                }
                return;
              }
              const enqueue = {
                name: "queue",
                operationId: "project-followup",
                ...(autoQueue && { autoRelease: true }),
                conversationId,
                turnId,
                mode: "after_turn",
                text: "offline queued follow-up",
              };
              const unseen = await embedded("project-relay", {
                provider: "opencode",
                model,
                profile: "other",
                command: enqueue,
                loseReply: true,
              });
              expect(unseen, JSON.stringify(unseen)).toMatchObject({
                response: { status: "uncertain" },
              });
              const queued = await project("other", {
                name: "operation",
                operationId: enqueue.operationId,
              });
              expect(queued, JSON.stringify(queued)).toMatchObject({
                response: { status: "accepted" },
              });
              const { queueRelease, ...enqueueReceipt } = queued.response;
              expect((await project("other", enqueue)).response).toEqual(
                enqueueReceipt,
              );
              const full = await project("other", {
                ...enqueue,
                operationId: "over-capacity",
              });
              expect(full, JSON.stringify(full)).toMatchObject({
                response: {
                  status: "failed",
                  error: { code: "queue_capacity" },
                },
              });
              if (autoQueue) {
                const failed = await project("other", {
                  name: "operation",
                  operationId: "over-capacity",
                });
                expect(failed.response.status).toBe("failed");
                expect(failed.response).not.toHaveProperty("queueRelease");
              }
              const deliver = {
                name: "queue-dispatch",
                operationId: "project-release",
                conversationId,
                queueOperationId: enqueue.operationId,
              };
              const scan = { name: "project-queue-scan" };
              if (autoQueue) {
                expect(queueRelease).toMatchObject({
                  state: "waiting",
                });
                expect(await project("alias", scan)).toMatchObject({
                  checked: 0,
                });
              } else {
                expect(await project("other", scan)).toMatchObject({
                  checked: 0,
                });
                expect(await project("other", deliver)).toMatchObject({
                  error: { code: "busy" },
                });
              }
              await rm(hold);
              await expect
                .poll(
                  async () =>
                    (
                      await project("other", {
                        name: "result",
                        conversationId,
                        turnId,
                      })
                    ).response?.final_text,
                  { timeout: 30000, interval: 500 },
                )
                .toBe("Offline result");
              if (freeQueue)
                await writeFile(join(workspace, "free-requests"), "1");
              else await cap(2);
              if (autoQueue) {
                const inspect = async () =>
                  (
                    await project("other", {
                      name: "operation",
                      operationId: enqueue.operationId,
                    })
                  ).response.queueRelease;
                const advance = async (loseReply = false) => {
                  const receipt = await inspect();
                  await new Promise((resolve) =>
                    setTimeout(
                      resolve,
                      Math.max(0, receipt.nextCheckAt - Date.now() + 40),
                    ),
                  );
                  const step = await embedded("project-relay", {
                    provider: "opencode",
                    model,
                    profile: "other",
                    command: scan,
                    loseReply,
                  });
                  expect(step, JSON.stringify(step)).toMatchObject({
                    checked: 1,
                  });
                  return inspect();
                };
                const deliveries = join(workspace, "deliveries");
                const denied = await advance();
                expect(denied, JSON.stringify(denied)).toMatchObject({
                  state: "waiting",
                  detail: "deny_rule_matched",
                });
                await cap(45);
                const review = await advance();
                expect(review).toMatchObject({
                  state: "review",
                  approvalId: expect.any(String),
                });
                await expect(readFile(deliveries)).rejects.toMatchObject({
                  code: "ENOENT",
                });
                const inspection = await fetch(
                  `${sentinel.url}/v1/approvals/${review.approvalId}`,
                  { headers: { authorization: `Bearer ${sentinel.operator}` } },
                );
                const summary = (await inspection.json()).request.context;
                expect(summary).toMatchObject({
                  project_auto_release: true,
                  source: "suite_connect_project",
                  provider: "opencode",
                  environment_id: profiles.other,
                  model,
                  queue_id: queued.response.queueId,
                  queue_revision: 1,
                  queue_text_digest: expect.stringMatching(
                    /^sha256:[0-9a-f]{64}$/,
                  ),
                });
                expect(JSON.stringify(summary)).not.toContain(enqueue.text);
                await approve(review.approvalId);
                const lost = await advance(true);
                expect(lost, JSON.stringify(lost)).toMatchObject({
                  state: "checking_receipt",
                });
                const recovered = await advance();
                expect(recovered).toMatchObject({
                  state: "dispatched",
                  dispatchKey: lost.dispatchKey,
                });
                expect(await project("other", scan)).toMatchObject({
                  checked: 0,
                });
                expect(await readFile(deliveries, "utf8")).toBe("original\n");
                return;
              }
              const denied = await project("other", deliver);
              expect(denied, JSON.stringify(denied)).toMatchObject({
                error: { code: "policy_denied" },
              });
              if (freeQueue)
                await writeFile(join(workspace, "free-requests"), "5");
              await cap(55);
              const changed = await project(
                "other",
                { ...deliver, operationId: "cap-change" },
                false,
                true,
              );
              expect(changed, JSON.stringify(changed)).toMatchObject({
                response: {
                  status: "failed",
                  error: { code: "quota_evidence_changed" },
                },
              });
              await cap(55);
              const late = await project(
                "other",
                { ...deliver, operationId: "late-quota-change" },
                false,
                "after-read",
              );
              expect(late, JSON.stringify(late)).toMatchObject({
                response: {
                  status: "failed",
                  error: { code: "quota_evidence_changed" },
                },
              });
              await confirmLateSpend();
              const deliveries = join(workspace, "deliveries");
              await expect(readFile(deliveries)).rejects.toMatchObject({
                code: "ENOENT",
              });
              await cap(45);
              const pending = await project("other", deliver);
              expect(pending, JSON.stringify(pending)).toMatchObject({
                error: { code: "policy_approval_required" },
                recovery: { sentinel: { approvalId: expect.any(String) } },
              });
              await expect(readFile(deliveries)).rejects.toMatchObject({
                code: "ENOENT",
              });
              const approval = pending.recovery.sentinel.approvalId;
              if (projectPrompt) {
                const response = await fetch(
                  `${sentinel.url}/v1/approvals/${approval}`,
                  {
                    headers: { authorization: `Bearer ${sentinel.operator}` },
                  },
                );
                expect((await response.json()).request.context).toMatchObject({
                  runtime_launch_snapshot: opened.response.resourceSnapshotRef,
                  runtime_capabilities: {
                    instruction_digest: renderDigest,
                    instruction_delivery: "entry_readback",
                  },
                });
              }
              await approve(approval);
              const lost = await embedded("project-relay", {
                approval,
                provider: "opencode",
                model,
                profile: "other",
                command: deliver,
                loseReply: true,
              });
              expect(lost, JSON.stringify(lost)).toMatchObject({
                response: { status: "uncertain" },
              });
              const recovered = await project("other", {
                name: "operation",
                operationId: deliver.operationId,
              });
              expect(recovered, JSON.stringify(recovered)).toMatchObject({
                response: { status: "accepted", turnId: expect.any(String) },
              });
              expect((await project("other", deliver)).response).toEqual(
                recovered.response,
              );
              await expect
                .poll(
                  async () =>
                    (
                      await project("other", {
                        name: "result",
                        conversationId,
                        turnId: recovered.response.turnId,
                      })
                    ).response?.final_text,
                  { timeout: 30000, interval: 500 },
                )
                .toBe("Offline result");
              expect(await readFile(deliveries, "utf8")).toBe("original\n");
              return;
            }
            const request = launch("alias", "project-start");
            const unmetered = launch("twin", "project-no-window");
            expect(
              await project("twin", { ...unmetered, model: "other/model" }),
            ).toMatchObject({ error: { code: "conflict" } });
            const noWindow = await project("twin", unmetered);
            expect(noWindow, JSON.stringify(noWindow)).toMatchObject({
              response: { status: "completed" },
            });
            expect((await project("twin", unmetered)).response).toEqual(
              noWindow.response,
            );
            await embedded("paired-cleanup");
            const waiting = {
              response: {
                status: "pending",
                error: { code: "provider_start_waiting" },
              },
            };
            await setLimit(1);
            expect(await invoke("direct")).toMatchObject({
              status: "completed",
            });
            const held = await project("alias", request);
            expect(held, JSON.stringify(held)).toMatchObject(waiting);
            const changed = await project(
              "other",
              launch("other", "project-drift"),
              false,
              true,
            );
            expect(changed, JSON.stringify(changed)).toMatchObject({
              response: {
                status: "failed",
                error: { code: "provider_route_changed" },
              },
            });
            expect(
              await project("other", launch("other", "low-cap")),
            ).toMatchObject({ error: { code: "policy_denied" } });
            await cap(55);
            const other = launch("other", "project-other");
            const lost = await project("other", other, true);
            expect(lost, JSON.stringify(lost)).toMatchObject({
              response: { status: "uncertain" },
            });
            const recovered = await project("other", {
              name: "operation",
              operationId: other.operationId,
            });
            expect(recovered, JSON.stringify(recovered)).toMatchObject({
              response: {
                status: "completed",
                conversationId: expect.any(String),
              },
            });
            expect((await project("other", other)).response).toEqual(
              recovered.response,
            );
            expect(
              await invoke("same-key", undefined, profiles.twin),
            ).toMatchObject(waiting.response);
            const send = {
              name: "send",
              conversationId: recovered.response.conversationId,
              operationId: "project-send",
              text: "Check project status.",
            };
            await cap(3);
            expect(await project("other", send)).toMatchObject({
              error: { code: "policy_denied" },
            });
            await cap(55);
            const sent = await project("other", send);
            expect(sent, JSON.stringify(sent)).toMatchObject({
              response: { status: "accepted", turnId: expect.any(String) },
            });
            await vi.waitFor(
              async () => {
                const result = await project("other", {
                  name: "result",
                  conversationId: send.conversationId,
                  turnId: sent.response.turnId,
                });
                expect(result, JSON.stringify(result)).toMatchObject({
                  response: { final_text: "Offline result" },
                });
              },
              { timeout: 20000, interval: 500 },
            );
            expect((await project("other", send)).response).toMatchObject({
              turnId: sent.response.turnId,
              ownerOperationId: sent.response.ownerOperationId,
            });
            expect(
              await readFile(join(workspace, "project-deliveries"), "utf8"),
            ).toBe(`${sent.response.ownerAttemptId}\n`);
            await setLimit(2);
            expect(await project("alias", request)).toMatchObject({
              response: { status: "completed" },
            });
          } finally {
            await close();
          }
          return;
        }
        if (variant === "paired-resume") {
          const chatId = randomUUID();
          const restore = (key: string, lost = false) =>
            embedded("chat-backend-resume", { chatId, key }, lost);
          try {
            await setLimit(1);
            const initial = await embedded("paired-create", {
              key: chatId,
              remoteProfile: "work",
              provider: "opencode",
              backend: "opencode-native",
              mode: "chat",
              model,
              cwd: workspace,
            });
            expect(initial, JSON.stringify(initial)).toMatchObject({
              status: "completed",
              nativeSessionId: expect.any(String),
              remoteSessionId: expect.any(String),
            });
            const live = await restore(randomUUID());
            expect(live, JSON.stringify(live)).toMatchObject({
              nativeSessionId: initial.nativeSessionId,
              remoteSessionId: initial.remoteSessionId,
            });
            await embedded("paired-cleanup");
            await cap(2);
            expect(await restore(randomUUID())).toMatchObject({
              error: { code: "policy_denied" },
            });
            await cap(55);
            const key = randomUUID();
            expect(await restore(key)).toMatchObject({
              error: { code: "provider_start_waiting" },
            });
            await setLimit(2);
            expect(await restore(key, true)).toMatchObject({
              error: { uncertain: true },
            });
            const restored = await embedded("chat-open", { chatId });
            expect(restored).toMatchObject({
              nativeSessionId: initial.nativeSessionId,
              remoteSessionId: expect.any(String),
            });
            expect(restored.remoteSessionId).not.toBe(initial.remoteSessionId);
            expect(await restore(key)).toEqual(restored);
            await embedded("paired-cleanup");
            expect(await embedded("chat-open", { chatId })).toMatchObject({
              error: { code: "provider_start_waiting" },
            });
            await setLimit(3);
            const reopened = await embedded("chat-open", { chatId });
            expect(reopened).toMatchObject({
              nativeSessionId: initial.nativeSessionId,
              remoteSessionId: expect.any(String),
            });
            expect(reopened.remoteSessionId).not.toBe(restored.remoteSessionId);
          } finally {
            await embedded("paired-cleanup");
          }
          return;
        }
        if (variant === "chat-resume") {
          const chatId = randomUUID();
          const restore = (key: string, lost = false) =>
            embedded("chat-backend-resume", { chatId, key }, lost);
          try {
            await setLimit(1);
            const initial = await embedded("chat-create", {
              key: chatId,
              profile: "work",
              provider: "opencode",
              model,
              cwd: workspace,
            });
            expect(initial, JSON.stringify(initial)).toMatchObject({
              response: { sessionConfirmed: true },
              startup: { executionId: expect.any(String) },
            });
            const conversationId = initial.startup.executionId;
            expect(await restore("live")).toMatchObject({ conversationId });
            await embedded("cleanup");
            await cap(3);
            expect(await restore("low")).toMatchObject({
              error: { code: "policy_denied" },
            });
            await cap(55);
            expect(await restore("replace")).toMatchObject({
              error: { code: "provider_start_waiting" },
            });
            await setLimit(2);
            expect(await restore("replace", true)).toMatchObject({
              error: { code: "host_unavailable" },
            });
            expect(await embedded("chat-open", { chatId })).not.toHaveProperty(
              "error",
            );
            const replay = await restore("replace");
            expect(replay).toMatchObject({
              conversationId,
              attempt: expect.any(String),
            });
            expect(await restore("replace")).toEqual(replay);
            await embedded("cleanup");
            expect(await embedded("chat-open", { chatId })).toMatchObject({
              error: { code: "provider_start_waiting" },
            });
            await setLimit(3);
            expect(await embedded("chat-open", { chatId })).not.toHaveProperty(
              "error",
            );
            expect(await restore("reattach")).toMatchObject({ conversationId });
          } finally {
            await embedded("cleanup");
          }
          return;
        }
        if (variant.endsWith("-queue")) {
          const paired = scenario === "paired";
          const prompt =
            paired && !pairedPrompt
              ? undefined
              : await runtimeInstructions(python, workspace);
          const chatId = randomUUID();
          const hold = join(workspace, "hold");
          const deliveries = async () =>
            readFile(join(workspace, "deliveries"), "utf8").catch((error) => {
              if (error.code !== "ENOENT") throw error;
              return "";
            });
          const sweep = (drop: boolean | "after-read" = false) =>
            embedded("catalog-sweep", { chatId }, false, drop);
          try {
            const createArgs = {
              key: chatId,
              provider: "opencode",
              cwd: workspace,
              model,
              ...(paired
                ? {
                    remoteProfile: "work",
                    mode: "chat",
                    backend: "opencode-native",
                    ...(prompt && {
                      projectResources: {
                        instructions: {
                          publisher: prompt.publisher,
                          package: prompt.package,
                          prompt: prompt.prompt,
                          revision: prompt.revision,
                        },
                      },
                    }),
                  }
                : {
                    profile: "work",
                    resources: {
                      instructions: {
                        mode: "replace",
                        required: true,
                        target: {
                          kind: "managed",
                          store: prompt?.store,
                          publisher_id: prompt?.publisher,
                          package_id: prompt?.package,
                          prompt: prompt?.prompt,
                        },
                      },
                    },
                  }),
            };
            const create = () =>
              embedded(paired ? "paired-create" : "chat-create", createArgs);
            const initial = await create();
            if (pairedPrompt) {
              expect(initial, JSON.stringify(initial)).toMatchObject({
                error: { code: "policy_approval_required" },
                ownerStatus: "prepared",
                approval: expect.any(String),
              });
              await approve(initial.approval);
            }
            const created = pairedPrompt ? await create() : initial;
            expect(created, JSON.stringify(created)).toMatchObject({
              response: { sessionConfirmed: true },
            });
            await writeFile(hold, "");
            const first = await embedded("chat-send", {
              chatId,
              key: randomUUID(),
              text: "hold offline Chat",
            });
            expect(first, JSON.stringify(first)).toMatchObject({
              turn: expect.any(String),
            });
            await expect
              .poll(
                () =>
                  readFile(join(workspace, "running"), "utf8").then(
                    () => true,
                    () => false,
                  ),
                { timeout: 20000 },
              )
              .toBe(true);
            const queued = await embedded("chat-queue", {
              chatId,
              key: randomUUID(),
              text: "offline queued follow-up",
              expectedTurnId: first.turn,
            });
            expect(queued, JSON.stringify(queued)).toMatchObject({
              queue: {
                messages: [
                  {
                    id: expect.any(String),
                    revision: expect.any(Number),
                    text: "offline queued follow-up",
                  },
                ],
              },
            });
            const message = queued.queue.messages[0];
            const full = await embedded("chat-queue", {
              chatId,
              key: randomUUID(),
              text: "second queued follow-up",
              expectedTurnId: first.turn,
            });
            expect(full, JSON.stringify(full)).toMatchObject({
              error: { code: "queue_capacity" },
            });
            if (freeQueue)
              await writeFile(join(workspace, "free-requests"), "1");
            else await cap(2);
            await rm(hold);
            await expect
              .poll(
                async () => (await embedded("chat-open", { chatId })).status,
                { timeout: 30000 },
              )
              .toBe("completed");
            const denied = await sweep();
            expect(denied, JSON.stringify(denied)).toMatchObject({
              releases: [["waiting", "deny_rule_matched"]],
            });
            expect(await deliveries()).toBe("");
            if (freeQueue)
              await writeFile(join(workspace, "free-requests"), "5");
            await cap(55);
            const drift = await sweep(true);
            expect(drift, JSON.stringify(drift)).toMatchObject({
              catalogChangedAtHandoff: true,
              releases: [["waiting", "quota_evidence_changed"]],
            });
            expect(await deliveries()).toBe("");
            await cap(55);
            const late = await sweep("after-read");
            expect(late, JSON.stringify(late)).toMatchObject({
              catalogChangedAtHandoff: true,
              releases: [["waiting", "quota_evidence_changed"]],
            });
            await confirmLateSpend();
            expect(await deliveries()).toBe("");
            const held = await embedded("chat-open", { chatId });
            expect(held.queue.messages).toMatchObject([
              {
                id: message.id,
                revision: message.revision,
                text: message.text,
              },
            ]);
            await cap(45);
            const review = await sweep();
            expect(review, JSON.stringify(review)).toMatchObject({
              reviews: [{ approvalId: expect.any(String) }],
            });
            const original = review.reviews[0].approvalId;
            const edited = await embedded("chat-queue-edit", {
              chatId,
              key: randomUUID(),
              messageId: message.id,
              expectedRevision: message.revision,
              text: "revised offline queued follow-up",
            });
            expect(edited, JSON.stringify(edited)).toMatchObject({
              queue: {
                messages: [{ id: message.id, revision: message.revision + 1 }],
              },
            });
            await approve(original);
            if (!paired || pairedPrompt) {
              // Require the exact reviewed launch even when the message is edited.
              const response = await fetch(
                `${sentinel.url}/v1/approvals/${original}`,
                {
                  headers: { authorization: `Bearer ${sentinel.operator}` },
                },
              );
              expect(response.status).toBe(200);
              const { request } = await response.json();
              const runtime = request.context.runtime_capabilities;
              if (pairedPrompt)
                expect(request.context.runtime_launch_snapshot).toBe(
                  initial.snapshot,
                );
              expect(runtime.instruction_digest).toBe(renderDigest);
              const file = join(root, "reviewed-runtime.json");
              await writeFile(file, JSON.stringify(runtime));
              const { stdout } = await run(sentinelPython, [
                "-m",
                "sentinel.cli",
                "policy",
                "pin-runtime",
                file,
                "--project",
                "fixture-project",
                "--operation",
                "conversation.queue_dispatch",
                "--launch-snapshot",
                request.context.runtime_launch_snapshot,
              ]);
              await run(sentinelPython, [
                "-c",
                `import sys, json
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
draft = s.save_draft(json.loads(sys.argv[2]))
s.publish(draft["policy_id"], expected_generation=draft["draft_generation"])`,
                join(root, "sentinel.sqlite3"),
                stdout,
              ]);
            }
            const retry = await sweep();
            const updated = retry.reviews?.[0]?.approvalId
              ? retry
              : await sweep();
            expect(updated, JSON.stringify(updated)).toMatchObject({
              reviews: [{ approvalId: expect.any(String) }],
            });
            expect(updated.reviews[0].approvalId).not.toBe(original);
            expect(await deliveries()).toBe("");
            await approve(updated.reviews[0].approvalId);
            if (paired) {
              const lost = await embedded("catalog-sweep", { chatId }, true);
              expect(lost, JSON.stringify(lost)).toMatchObject({
                replyDropped: true,
                releases: [["checking_receipt", expect.any(String)]],
              });
            }
            const admitted = await embedded("queue-restore", { chatId });
            expect(admitted, JSON.stringify(admitted)).toMatchObject({
              releases: [["dispatched", null]],
            });
            await expect.poll(deliveries, { timeout: 20000 }).toBe("revised\n");
            expect(await embedded("queue-restore", { chatId })).toEqual(
              admitted,
            );
            expect(
              (await embedded("chat-open", { chatId })).queue.messages,
            ).toEqual([]);
            expect(await deliveries()).toBe("revised\n");
          } finally {
            await rm(hold, { force: true });
            await embedded(paired ? "paired-cleanup" : "cleanup");
          }
          return;
        }
        const checkSend = async (chatId: string) => {
          const message = {
            chatId,
            text: "offline Chat request",
            key: randomUUID(),
          };
          await cap(2);
          const denied = await embedded("chat-send", message);
          expect(denied, JSON.stringify(denied)).toMatchObject({
            error: { code: "policy_denied" },
          });
          await cap(55);
          const approved = { ...message, key: randomUUID() };
          const allowed = await embedded("chat-send", approved);
          expect(allowed, JSON.stringify(allowed)).toMatchObject({
            turn: expect.any(String),
            status: "completed",
            result: expect.stringContaining("Offline result"),
          });
          expect(await embedded("chat-send", approved)).toEqual(allowed);
        };
        if (scenario === "paired") {
          const remote = (remoteProfile: string) => ({
            key: randomUUID(),
            remoteProfile,
            provider: "opencode",
            backend: "opencode-native",
            mode: "chat",
            model,
            cwd: workspace,
          });
          try {
            await setLimit(1);
            expect(await invoke("direct")).toMatchObject({
              status: "completed",
            });
            const waiting = remote("alias");
            const held = await embedded("paired-create", waiting);
            expect(held, JSON.stringify(held)).toMatchObject({
              error: { code: "provider_start_waiting" },
              status: "pending",
              ownerStatus: "prepared",
            });
            const drift = await embedded(
              "paired-create",
              remote("other"),
              false,
              true,
            );
            expect(drift, JSON.stringify(drift)).toMatchObject({
              status: "failed",
              ownerStatus: "failed",
              ownerFailure: {
                code: "provider_route_changed",
                provider_start: "unsubmitted",
              },
            });
            const insufficient = await embedded(
              "paired-create",
              remote("other"),
            );
            expect(insufficient, JSON.stringify(insufficient)).toMatchObject({
              error: { code: "policy_denied" },
              ownerStatus: "prepared",
            });
            await cap(55);
            const other = remote("other");
            const lost = await embedded("paired-create", other, true);
            expect(lost, JSON.stringify(lost)).toMatchObject({
              error: { code: "connection_lost", uncertain: true },
              ownerStatus: "ready",
              nativeSessionId: expect.any(String),
            });
            const recovered = await embedded("paired-status", {
              key: other.key,
            });
            expect(recovered, JSON.stringify(recovered)).toMatchObject({
              response: { sessionConfirmed: true },
              status: "completed",
              nativeSessionId: lost.nativeSessionId,
            });
            expect(
              await invoke("after-paired", undefined, profiles.twin),
            ).toMatchObject({
              status: "pending",
              error: { code: "provider_start_waiting" },
            });
            await checkSend(other.key);
            await setLimit(2);
            const resumed = await embedded("paired-create", waiting);
            expect(resumed, JSON.stringify(resumed)).toMatchObject({
              status: "completed",
              ownerStatus: "ready",
              nativeSessionId: expect.any(String),
            });
            expect(
              (await embedded("paired-create", waiting)).nativeSessionId,
            ).toBe(resumed.nativeSessionId);
          } finally {
            await embedded("paired-cleanup");
          }
          return;
        }
        const chat = {
          key: "same-key",
          profile: "alias",
          provider: "opencode",
          model,
          cwd: workspace,
        };
        try {
          await setLimit(1);
          await cap(3);
          const denied = await embedded("chat-create", {
            ...chat,
            key: "low-cap",
          });
          expect(denied, JSON.stringify(denied)).toMatchObject({
            error: { code: "policy_denied" },
            owner: null,
          });
          await cap(55);
          expect(await invoke("direct")).toMatchObject({ status: "completed" });
          const waiting = await embedded("chat-create", chat);
          expect(waiting, JSON.stringify(waiting)).toMatchObject({
            error: { code: "provider_start_waiting" },
            startup: { status: "pending", executionId: null },
            owner: null,
          });
          const other = { ...chat, profile: "other", key: "other-key" };
          const lost = await embedded("chat-create", other, true);
          expect(lost, JSON.stringify(lost)).toMatchObject({
            error: { code: "host_unavailable" },
            owner: { status: "completed", conversation_id: expect.any(String) },
          });
          const recovered = await embedded("chat-create-status", {
            key: other.key,
            provider: "opencode",
          });
          expect(recovered, JSON.stringify(recovered)).toMatchObject({
            response: { sessionConfirmed: true },
            startup: {
              status: "completed",
              executionId: lost.owner.conversation_id,
            },
          });
          expect(
            await invoke("after-chat", undefined, profiles.twin),
          ).toMatchObject({
            status: "pending",
            error: { code: "provider_start_waiting" },
          });
          await checkSend(other.key);
          await setLimit(2);
          const resumed = await embedded("chat-create", chat);
          expect(resumed, JSON.stringify(resumed)).toMatchObject({
            response: { sessionConfirmed: true },
            startup: { status: "completed", executionId: expect.any(String) },
          });
          expect((await embedded("chat-create", chat)).startup).toEqual(
            resumed.startup,
          );
          expect(await invoke("after-alias")).toMatchObject({
            status: "pending",
            error: { code: "provider_start_waiting" },
          });
          expect(await sessions()).toHaveLength(1);
        } finally {
          await embedded("cleanup");
        }
        return;
      }
      if (scenario === "group") {
        await setLimit(1);
        const service = await DelegationService.open({
          owner: await ManagerHost.connect(descriptor),
          workspace,
          stateDirectory: join(root, "tasks"),
          policy: new SentinelPolicy({
            url: sentinel.url,
            project: "fixture-project",
            actor: "fixture-actor",
            token: sentinel.client,
          }),
          quotaMaxAge: 180,
        });
        const assign = (operationId: string, environmentId: string) =>
          service.assignGroup({
            operationId,
            concurrency: 1,
            assignments: [
              {
                provider: "opencode",
                environmentId,
                cwd: workspace,
                model,
                objective: "Run the offline group request.",
              },
            ],
          });
        try {
          await cap(3);
          expect(
            (await assign("low-cap", environmentId)).members[0],
          ).toMatchObject({
            status: "failed",
            error: { code: "policy_denied" },
          });
          await cap(55);
          const accepted = await assign("first-task", environmentId);
          expect(accepted.members[0], JSON.stringify(accepted)).toMatchObject({
            status: "completed",
            childConversationId: expect.any(String),
            turnId: expect.any(String),
          });
          await vi.waitFor(
            async () =>
              expect(await readFile(join(workspace, "prompts"), "utf8")).toBe(
                "task\n",
              ),
            { timeout: 15000 },
          );
          await vi.waitFor(
            async () => {
              const result = await service.collectGroup({
                groupId: accepted.groupId,
              });
              expect(result.members[0], JSON.stringify(result)).toMatchObject({
                result: {
                  outcome: "completed",
                  report: "Offline task delivered",
                  carrierMessageId: expect.any(Number),
                },
              });
            },
            { timeout: 15000, interval: 300 },
          );
          expect((await assign("first-task", environmentId)).members).toEqual(
            accepted.members,
          );
          expect(await invoke("after-group")).toMatchObject({
            status: "pending",
            error: { code: "provider_start_waiting" },
          });
          expect(await sessions()).toHaveLength(1);
          await setLimit(2);
          // The original task's captured result tool cannot be inherited by an ordinary session.
          expect(await invoke("after-group")).toMatchObject({
            status: "failed",
            error: { code: "conflict" },
          });
          const wrongTools = await assign("other-task", environmentId);
          expect(
            wrongTools.members[0],
            JSON.stringify(wrongTools),
          ).toMatchObject({ status: "failed", error: { code: "conflict" } });
          const resumed = await invoke("alias", undefined, profiles.alias);
          expect(resumed, JSON.stringify(resumed)).toMatchObject({
            status: "completed",
          });
          expect(
            (await assign("held-task", profiles.other)).members[0],
          ).toMatchObject({
            status: "queued",
          });
          expect(await sessions()).toHaveLength(2);
          await setLimit(3);
          await writeFile(join(root, "drop-before-prompt"), "1");
          const refused = await assign("held-task", profiles.other);
          expect(refused.members[0], JSON.stringify(refused)).toMatchObject({
            status: "failed",
            error: { code: "quota_evidence_changed" },
          });
          expect(await sessions()).toHaveLength(3);
          await rm(join(root, "drop-before-prompt"));
          await cap(55);
          expect(
            await invoke("after-prompt", undefined, profiles.alias),
          ).toMatchObject({
            status: "pending",
            error: { code: "provider_start_waiting" },
          });
          expect(await readFile(join(workspace, "prompts"), "utf8")).toBe(
            "task\n",
          );
          const individual = {
            operationId: "guarded-single",
            provider: "opencode" as const,
            environmentId: profiles.guarded,
            cwd: workspace,
            model,
            objective: "Run the offline group request.",
          };
          expect(await service.assign(individual)).toMatchObject({
            status: "pending",
            error: { code: "provider_start_waiting" },
          });
          expect(await sessions()).toHaveLength(3);
          await setLimit(4);
          const admitted = await service.assign(individual);
          expect(admitted, JSON.stringify(admitted)).toMatchObject({
            status: "completed",
            childConversationId: expect.any(String),
          });
          expect(await service.assign(individual)).toEqual(admitted);
          await vi.waitFor(
            async () =>
              expect(await readFile(join(workspace, "prompts"), "utf8")).toBe(
                "task\ntask\n",
              ),
            { timeout: 15000 },
          );
          expect(await sessions()).toHaveLength(4);
          expect(
            await invoke("after-individual", undefined, profiles.alias),
          ).toMatchObject({
            status: "pending",
            error: { code: "provider_start_waiting" },
          });
          if (!admitted.assignmentId || !admitted.attemptId)
            throw new Error("The owner did not confirm the first assignment.");
          const replacement = {
            ...individual,
            operationId: "replace-single",
            assignmentId: admitted.assignmentId,
            attemptId: admitted.attemptId,
            environmentId: profiles.replacement,
          };
          await vi.waitFor(
            async () =>
              expect(
                (await service.result(replacement.assignmentId)).result,
              ).toMatchObject({
                outcome: "completed",
                report: "Offline task delivered",
                carrierMessageId: expect.any(Number),
              }),
            { timeout: 20000, interval: 350 },
          );
          await expect(
            service.reassign({ ...replacement, provider: "codex" }),
          ).rejects.toMatchObject({ code: "authority_changed" });
          // The predecessor has settled. Inspect the first admission result
          // before increasing the limit, without polling a mutating request.
          const waiting = await service.reassign(replacement);
          expect(waiting, JSON.stringify(waiting)).toMatchObject({
            status: "pending",
            error: { code: "provider_start_waiting" },
          });
          expect(await sessions()).toHaveLength(4);
          await setLimit(5);
          const replaced = await service.reassign(replacement);
          expect(replaced, JSON.stringify(replaced)).toMatchObject({
            status: "completed",
            previousAssignmentId: admitted.assignmentId,
            childConversationId: expect.any(String),
          });
          expect(replaced.childConversationId).not.toBe(
            admitted.childConversationId,
          );
          expect(await service.reassign(replacement)).toEqual(replaced);
          expect(await sessions()).toHaveLength(5);
          await vi.waitFor(
            async () =>
              expect(await readFile(join(workspace, "prompts"), "utf8")).toBe(
                "task\ntask\ntask\n",
              ),
            { timeout: 15000 },
          );
          const tools = (await readFile(join(root, "worker-tools"), "utf8"))
            .trim()
            .split("\n")
            .map((row) => JSON.parse(row));
          expect(tools).toEqual(
            Array(3).fill(["agent_manager_task_result_submit_task_result"]),
          );
          // The cap also protects individual assignments without a project start window.
          await run(sentinelPython, [
            "-c",
            `import sys
from sentinel import Sentinel
Sentinel(sys.argv[1]).remove_delegation_provider_starts("fixture-project", window_seconds=600,
    reason="Check the standalone assignment floor without a rolling window.")`,
            join(root, "sentinel.sqlite3"),
          ]);
          await writeFile(join(root, "drop-before-prompt"), "1");
          const single = await service.assign({
            operationId: "single-task",
            provider: "opencode",
            environmentId: profiles.single,
            cwd: workspace,
            model,
            objective: "Run the offline group request.",
          });
          expect(single, JSON.stringify(single)).toMatchObject({
            status: "failed",
            error: { code: "quota_evidence_changed" },
          });
          expect(await sessions()).toHaveLength(6);
          const denied = (await readFile(join(root, "denied-controls"), "utf8"))
            .trim()
            .split(/\r?\n/);
          expect(new Set(denied).size).toBe(5);
          expect(await readFile(join(workspace, "prompts"), "utf8")).toBe(
            "task\ntask\ntask\n",
          );
        } finally {
          service.close();
        }
        return;
      }
      if (scenario === "batch") {
        await setLimit(1);
        const submit = () => invoke("shared-key-batch");
        const partial = await submit();
        expect(partial, JSON.stringify(partial)).toMatchObject({
          batch: { status: "pending" },
          members: expect.arrayContaining([
            expect.objectContaining({
              status: "completed",
              conversationId: expect.any(String),
            }),
            expect.objectContaining({
              status: "pending",
              error: expect.objectContaining({
                code: "provider_start_waiting",
              }),
            }),
          ]),
        });
        expect(partial.members).toHaveLength(2);
        expect(await sessions()).toHaveLength(1);
        const retry = await submit();
        expect(retry.batch).toEqual(partial.batch);
        for (const [index, member] of partial.members.entries()) {
          // Waiting members need a fresh decision under the same owner operation.
          expect(retry.members[index]).toEqual(
            member.status === "pending"
              ? {
                  ...member,
                  policyDecisionId: expect.not.stringMatching(
                    member.policyDecisionId,
                  ),
                }
              : member,
          );
        }
        expect(await sessions()).toHaveLength(1);
        await setLimit(2);
        const resumed = await submit();
        expect(resumed.batch.status).toBe("completed");
        expect(resumed.members).toHaveLength(3);
        expect(resumed.members).toEqual(
          Array.from({ length: 3 }, () =>
            expect.objectContaining({
              status: "completed",
              conversationId: expect.any(String),
            }),
          ),
        );
        expect((await submit()).members).toEqual(resumed.members);
        expect(await sessions()).toHaveLength(3);
        expect(new Set(await sessions()).size).toBe(3);
        // A scheduler using an independent local journal sees the same two key starts.
        const service = await ConversationService.open({
          owner: await ManagerHost.connect(descriptor),
          workspace,
          stateDirectory: join(root, "scheduled"),
          policy: new SentinelPolicy({
            url: sentinel.url,
            project: "fixture-project",
            actor: "fixture-actor",
            token: sentinel.client,
          }),
          quotaMaxAge: 180,
        });
        let now = Date.now();
        const scheduler = new AutomationService({
          directory: join(root, "timer"),
          scope: "automation:openrouter-check",
          targets: { conversation: scheduledConversation(service) },
          now: () => now,
          pollMs: 1,
        });
        try {
          const timer = scheduler.create({
            key: "after-batch",
            timing: { at: now },
            target: {
              kind: "conversation",
              reference: environmentId,
              input: {
                provider: "opencode",
                environmentId,
                cwd: workspace,
                model,
              },
            },
          });
          expect(await scheduler.tick()).toBe(1);
          const occurrence = scheduler.inspect(timer.id)?.occurrences[0];
          expect(occurrence, JSON.stringify(occurrence)).toMatchObject({
            state: "uncertain",
            detail: "provider_start_waiting",
          });
          if (!occurrence) throw new Error("Missing scheduled launch");
          expect(await sessions()).toHaveLength(3);
          await setLimit(3);
          now += 1;
          expect(await scheduler.tick()).toBe(1);
          expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
            state: "admitted",
            ownerState: "settled",
            receipt: { conversationId: expect.any(String) },
          });
          now += 1;
          await scheduler.tick();
          expect(await sessions()).toHaveLength(4);
          expect(new Set(await sessions()).size).toBe(4);
        } finally {
          scheduler.close();
          service.close();
        }
        return;
      }
      if (
        scenario === "resume" ||
        scenario === "retry" ||
        scenario === "model-readback"
      ) {
        await setLimit(scenario === "retry" ? 2 : 1);
        const manager = await ManagerHost.connect(descriptor);
        const open = (approvalId?: string, checkQuota = true) =>
          ConversationService.open({
            owner: manager,
            workspace,
            stateDirectory: join(root, "standalone"),
            policy: new SentinelPolicy({
              url: sentinel.url,
              project: "fixture-project",
              actor: "fixture-actor",
              token: sentinel.client,
              ...(approvalId && {
                approval: { operationKey: "changed-account", approvalId },
              }),
            }),
            quotaMaxAge: checkQuota ? 180 : undefined,
          });
        let service = await open();
        try {
          const launch = {
            provider: "opencode" as const,
            environmentId,
            cwd: workspace,
            model,
            operationId: "initial",
          };
          const initial = await service.start(launch);
          expect(initial).toMatchObject({ status: "completed" });
          const conversationId = initial.conversationId as string;
          const reject = join(root, "reject");
          const send = (operationId: string) =>
            service.send({
              conversationId,
              operationId,
              text: "offline retry",
            });
          const finished = async (turn: string, status: string) =>
            vi.waitFor(
              async () => {
                const result = await manager.result(conversationId, turn);
                expect(result).toMatchObject({ status });
                return result;
              },
              { timeout: 20_000 },
            );
          if (scenario === "model-readback") {
            service.close();
            service = await open(undefined, false);
            const missing = vi
              .spyOn(manager, "inspectConversationTurnModel")
              .mockResolvedValueOnce({ model: null });
            await expect(send("unknown")).rejects.toMatchObject({
              code: "policy_denied",
            });
            missing.mockRestore();
            await expect(
              readFile(join(root, "attempts")),
            ).rejects.toMatchObject({
              code: "ENOENT",
            });
            const hold = join(root, "hold-model");
            await writeFile(hold, "");
            const accepted = await send("confirmed");
            if (!accepted.turnId) throw new Error(JSON.stringify(accepted));
            const queued = await service
              .control({
                action: "queue",
                mode: "after_turn",
                turnId: accepted.turnId,
                conversationId,
                operationId: "model-follow-up",
                text: "follow up under the same model",
              })
              .finally(() => rm(hold));
            const queueId = queued.queueId;
            if (!queueId) throw new Error(JSON.stringify(queued));
            await finished(accepted.turnId, "completed");
            expect(await send("confirmed")).toEqual(accepted);
            const dispatch = (operationId: string) =>
              service.dispatchQueue({
                conversationId,
                operationId,
                queueOperationId: "model-follow-up",
              });
            await vi.waitFor(
              async () =>
                expect(
                  await manager.inspectQueueAdmission(conversationId, queueId),
                ).toMatchObject({ ready: true, revision: 1 }),
              { timeout: 15000 },
            );
            service.close();
            service = await open(undefined, false);
            const unverified = vi
              .spyOn(manager, "inspectConversationTurnModel")
              .mockResolvedValueOnce({ model: null });
            await expect(dispatch("no-model")).rejects.toMatchObject({
              code: "policy_denied",
            });
            unverified.mockRestore();
            expect(
              await manager.inspectQueueAdmission(conversationId, queueId),
            ).toMatchObject({ ready: true, revision: 1 });
            expect(await readFile(join(root, "attempts"), "utf8")).toBe(
              "attempt\n",
            );
            const delivered = await dispatch("release-once");
            if (!delivered.turnId) throw new Error(JSON.stringify(delivered));
            await finished(delivered.turnId, "completed");
            expect(await dispatch("release-once")).toEqual(delivered);
            expect(await readFile(join(root, "attempts"), "utf8")).toBe(
              "attempt\nattempt\n",
            );
            return;
          }
          await writeFile(reject, "1");
          const first = await send("first");
          if (!first.turnId) throw new Error(JSON.stringify(first));
          expect(await finished(first.turnId, "failed")).toMatchObject({
            error: {
              code: "provider_rate_limited",
              retry_after_ms: process.platform === "win32" ? 16_000 : 7_000,
            },
          });
          const retryAt =
            Date.now() + (process.platform === "win32" ? 16_000 : 7_000);
          const waitForProvider = () =>
            new Promise((resolve) =>
              setTimeout(resolve, Math.max(0, retryAt - Date.now() + 100)),
            );
          await rm(reject);
          const inspect = async () =>
            (
              (await manager.inspect(conversationId)) as {
                session_ref: { session_id: string; native_session_id: string };
              }
            ).session_ref;
          const resume = (operationId: string) =>
            service.control({ action: "resume", conversationId, operationId });
          const stop = (prior: Awaited<ReturnType<typeof inspect>>) =>
            run(python, [
              "-c",
              `import asyncio,json,sys
from conversation_manager import StandaloneLauncher
ref=json.loads(sys.argv[2])["recovery"]["connection_ref"]["runtime_ref"]
asyncio.run(StandaloneLauncher(sys.argv[1]).terminate(ref, operation_id="stop-for-replacement"))`,
              join(root, "orchestration", "conversations"),
              JSON.stringify(prior),
            ]);
          if (scenario === "retry") {
            service.close();
            service = await open();
            const next = { ...launch, operationId: "after-wait" };
            await expect(service.start(next)).rejects.toMatchObject({
              code: "policy_denied",
              message: expect.stringMatching(
                /OpenRouter requested a wait until .*Z/,
              ),
            });
            expect(await sessions()).toHaveLength(1);
            await expect(send("early")).rejects.toMatchObject({
              code: "policy_denied",
              message: expect.stringMatching(
                /OpenRouter requested a wait until .*Z/,
              ),
            });
            const delegatedRoute = () =>
              manager.prepareDelegatedStartRoute({
                ...launch,
                operationId: "delegated-retry",
                maxAgeSeconds: 180,
              });
            await expect(delegatedRoute()).rejects.toMatchObject({
              code: "quota_exhausted",
            });
            expect(await send("first")).toEqual(first);
            const attempts = () => readFile(join(root, "attempts"), "utf8");
            expect(await attempts()).toBe("attempt\n");
            await waitForProvider();
            await cap(1);
            await expect(send("low")).rejects.toMatchObject({
              code: "policy_denied",
            });
            await cap(55);
            const balance = join(workspace, "purchased");
            await writeFile(balance, "5.249999");
            await expect(send("underfunded")).rejects.toMatchObject({
              code: "policy_denied",
            });
            await expect(service.start(next)).rejects.toMatchObject({
              code: "policy_denied",
            });
            expect(await attempts()).toBe("attempt\n");
            expect(await sessions()).toHaveLength(1);
            await writeFile(balance, "5.25");
            expect(await delegatedRoute()).toMatchObject({
              operation_id: "delegated-retry",
              provider: "opencode",
              model,
            });
            const retry = await send("retry");
            if (!retry.turnId) throw new Error(JSON.stringify(retry));
            expect(retry.turnId).not.toBe(first.turnId);
            await finished(retry.turnId, "completed");
            expect(await send("retry")).toEqual(retry);
            expect(await attempts()).toBe("attempt\nattempt\n");
            const beforeChange = await inspect();
            await stop(beforeChange);
            // Rotate the disposable fixture account only after the retry was
            // confirmed. The same cap and credits must not carry approval over.
            await run(python, [
              "-c",
              `import asyncio,sys
from pathlib import Path
from agent_manager import Manager
sys.path.insert(0, sys.argv[2])
from opencode_start import set_key
root = Path(sys.argv[1])
manager = Manager("opencode",config=root / "providers.toml",root=root / "agents")
asyncio.run(set_key(manager, root / "workspace", "different-disposable-key"))`,
              root,
              dirname(fixtures),
            ]);
            const restored = await resume("changed-account-restore");
            expect(restored, JSON.stringify(restored)).toMatchObject({
              status: "completed",
              conversationId,
            });
            expect((await inspect()).native_session_id).toEqual(
              beforeChange.native_session_id,
            );
            const pending = await send("changed-account").catch(
              (error) => error,
            );
            expect(pending, JSON.stringify(pending)).toMatchObject({
              code: "policy_approval_required",
              decision: { approval_id: expect.any(String) },
            });
            expect(await attempts()).toBe("attempt\nattempt\n");
            const approvalId = pending.decision.approval_id;
            const response = await fetch(
              `${sentinel.url}/v1/approvals/${approvalId}`,
              { headers: { authorization: `Bearer ${sentinel.operator}` } },
            );
            expect(response.status).toBe(200);
            const shown = (await response.json()).request.context;
            expect(shown).toMatchObject({
              quota_payer_state: "changed",
              provider: "opencode",
              model,
              quota_purchased_credits: { remaining: { usd: 5 } },
              quota_spending_cap: { remaining: { usd: 55 } },
            });
            expect(shown).not.toHaveProperty("quota_connection_id");
            expect(JSON.stringify(shown)).not.toContain("disposable");
            await approve(approvalId);
            service.close();
            service = await open(approvalId);
            const switched = await send("changed-account");
            if (!switched.turnId) throw new Error(JSON.stringify(switched));
            await finished(switched.turnId, "completed");
            expect(await send("changed-account")).toEqual(switched);
            expect(await attempts()).toBe("attempt\nattempt\nattempt\n");
            expect(
              await manager.inspectConversationTurnQuota(conversationId, 180),
            ).toMatchObject({ observation: { payer_state: "unchanged" } });
            const started = await service.start(next);
            expect(started.status).toBe("completed");
            expect(await service.start(next)).toEqual(started);
            expect(new Set(await sessions()).size).toBe(2);
            return;
          }
          const prior = await inspect();
          expect(await resume("live")).toMatchObject({
            status: "completed",
            conversationId,
          });
          expect(await inspect()).toEqual(prior);
          await stop(prior);
          const waiting = {
            status: "pending",
            error: { code: "provider_start_waiting" },
          };
          const dispatch = manager.control.bind(manager);
          const spy = vi.spyOn(manager, "control");
          await expect(resume("during-wait")).rejects.toMatchObject({
            code: "policy_denied",
            message: expect.stringMatching(
              /OpenRouter requested a wait until .*Z/,
            ),
          });
          expect(spy).not.toHaveBeenCalled();
          expect(await sessions()).toHaveLength(1);
          await waitForProvider();
          const probe = manager.inspectConversationResumeQuota.bind(manager);
          vi.spyOn(
            manager,
            "inspectConversationResumeQuota",
          ).mockImplementationOnce(async (...args) => ({
            ...((await probe(...args)) as Record<string, string>),
            provider_route: `native-codex:${"a".repeat(64)}`,
          }));
          await expect(resume("mismatched-route")).rejects.toMatchObject({
            code: "provider_start_unavailable",
          });
          await cap(3);
          await expect(resume("low")).rejects.toMatchObject({
            code: "policy_denied",
          });
          await cap(55);
          expect(await resume("restore")).toMatchObject(waiting);
          expect(spy).not.toHaveBeenCalled();
          await setLimit(2);
          spy.mockImplementationOnce(async (...args) => {
            await cap(2);
            try {
              return await dispatch(...args);
            } finally {
              await cap(55);
            }
          });
          expect(await resume("restore")).toMatchObject({
            status: "failed",
            error: { code: "quota_evidence_changed" },
          });
          spy.mockImplementationOnce(async (...args) => {
            await dispatch(...args);
            throw new ManagerHostError(
              "host_unavailable",
              "Drop a committed OpenCode restore.",
              true,
            );
          });
          expect(await resume("retry")).toMatchObject({ status: "uncertain" });
          service.close();
          service = await open();
          const recovered = await resume("retry");
          expect(recovered).toMatchObject({
            status: "completed",
            conversationId,
          });
          expect(await resume("retry")).toEqual(recovered);
          expect(spy).toHaveBeenCalledTimes(2);
          const current = await inspect();
          expect(current.session_id).not.toBe(prior.session_id);
          expect(current.native_session_id).toBe(prior.native_session_id);
          expect(await resume("reattach")).toMatchObject({
            status: "completed",
            conversationId,
          });
          expect(
            await service.start({ ...launch, operationId: "over-limit" }),
          ).toMatchObject(waiting);
          expect(await sessions()).toHaveLength(1);
        } finally {
          service.close();
        }
        return;
      }
      if (scenario === "rate") {
        await setLimit(1);
        const grant = await review("first");
        const firstStart = await invoke("first", grant);
        expect(firstStart, JSON.stringify(firstStart)).toMatchObject({
          status: "completed",
          conversationId: expect.any(String),
        });
        expect((await invoke("first", grant)).conversationId).toBe(
          firstStart.conversationId,
        );
        const shared = await review("same", profiles.alias);
        const held = await invoke("same", shared, profiles.alias);
        expect(held, JSON.stringify(held)).toMatchObject({
          status: "pending",
          error: { code: "provider_start_waiting" },
        });
        expect(await sessions()).toHaveLength(1);
        const separate = await review("another", profiles.other);
        expect(await invoke("another", separate, profiles.other)).toMatchObject(
          { status: "completed" },
        );
        expect(await sessions()).toHaveLength(2);
        await setLimit(2);
        const admitted = await invoke("same", shared, profiles.alias);
        expect(admitted, JSON.stringify(admitted)).toMatchObject({
          status: "completed",
          ownerOperationId: held.ownerOperationId,
        });
        expect(
          (await invoke("same", shared, profiles.alias)).conversationId,
        ).toBe(admitted.conversationId);
        expect(await sessions()).toHaveLength(3);
        return;
      }
      await setLimit(2);
      await cap(4);
      expect(await invoke("too-low")).toMatchObject({ code: "policy_denied" });
      await cap(55);
      const approval = await review("initial");
      const started = await invoke("initial", approval);
      expect(started, JSON.stringify(started)).toMatchObject({
        status: "completed",
        conversationId: expect.any(String),
      });
      const previous = await review("changed");
      await writeFile(join(root, "drop-after-review"), "1");
      const refused = await invoke("changed", previous);
      expect(refused, JSON.stringify(refused)).toMatchObject({
        status: "failed",
        error: { code: "quota_evidence_changed" },
      });
      expect(await sessions()).toHaveLength(1);
      await rm(join(root, "drop-after-review"));
      expect(await invoke("retained-low")).toMatchObject({
        code: "policy_denied",
      });
      await cap(30);
      const fresh = await review("recovered");
      const next = await invoke("recovered", fresh);
      expect(next).toMatchObject({
        status: "completed",
        conversationId: expect.any(String),
      });
      expect(next.conversationId).not.toBe(started.conversationId);
      expect((await invoke("initial", approval)).conversationId).toBe(
        started.conversationId,
      );
      expect(new Set(await sessions()).size).toBe(2);
      expect(await sessions()).toHaveLength(2);
    } finally {
      await close();
    }
  },
);
