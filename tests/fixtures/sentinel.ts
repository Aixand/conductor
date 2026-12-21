import { execFile, spawn } from "node:child_process";
import { rm } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

export const sentinelPython = process.env.CONDUCTOR_SENTINEL_FIXTURE_PYTHON;

export function requireDecisionId(body: unknown): string {
  if (
    !body ||
    typeof body !== "object" ||
    !("decision_id" in body) ||
    typeof body.decision_id !== "string" ||
    !body.decision_id
  ) {
    throw new Error("The Sentinel response has no decision ID.");
  }
  return body.decision_id;
}

export async function turnRejections(
  sentinel: { url: string; operator: string },
  reference: string | undefined | null,
) {
  if (reference !== null && !reference)
    throw new Error("Missing the original spending reference.");
  const query =
    reference === null ? "" : `?reference=${encodeURIComponent(reference)}`;
  const response = await fetch(`${sentinel.url}/v1/audit${query}`, {
    headers: { authorization: `Bearer ${sentinel.operator}` },
  });
  if (!response.ok) throw new Error("Could not read the turn audit.");
  const records = (await response.json()) as {
    kind: string;
    payload: Record<string, unknown>;
  }[];
  if (JSON.stringify(records).includes("private-provider-"))
    throw new Error("The turn audit exposed provider details.");
  return records.filter((row) => row.payload?.provider_rejection !== undefined);
}

export async function cleanIntegrationFixture(
  root: string,
  cleanup: (() => void | Promise<void>)[],
) {
  // Stop dependents first. One failed shutdown must not leave the other
  // fixture services running with an open database or temporary directory.
  const failures: unknown[] = [];
  for (const stop of cleanup) {
    try {
      await stop();
    } catch (error) {
      failures.push(error);
    }
  }
  try {
    await rm(root, {
      recursive: true,
      force: true,
      maxRetries: 5,
      retryDelay: 100,
    });
  } catch (error) {
    failures.push(error);
  }
  if (failures.length === 1) throw failures[0];
  if (failures.length)
    throw new AggregateError(failures, "Integration fixture cleanup failed");
}

export async function installSessionCloseReview(root: string) {
  if (!sentinelPython)
    throw new Error("Configure an interpreter with Sentinel installed.");
  await promisify(execFile)(sentinelPython, [
    "-c",
    `import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples", "standalone-session-close.json").read_text())
policy["scope"]["id"] = "fixture-project"
draft = s.save_draft(policy, expected_generation=0)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
    join(root, "sentinel.sqlite3"),
  ]);
}

export async function installScheduleReview(directory: string) {
  if (!sentinelPython)
    throw new Error("Configure an interpreter with Sentinel installed.");
  await promisify(execFile)(sentinelPython, [
    "-c",
    `import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples", "automation-revise.json").read_text())
policy["scope"]["id"] = "fixture-project"
for rule in policy["rules"]:
    actor = rule.get("guard", rule["when"])
    assert actor["field"] == "actor_id"
    actor["value"] = "fixture-actor"
current = s.get_policy(policy["id"])
draft = s.save_draft(policy, expected_generation=current["draft_generation"])
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
    join(directory, "sentinel.sqlite3"),
  ]);
}

export async function reviseWorkflowBudgetReview(
  directory: string,
  ruleId: string,
  policyId = "workflow-budget",
) {
  if (!sentinelPython)
    throw new Error("Configure an interpreter with Sentinel installed.");
  await promisify(execFile)(sentinelPython, [
    "-c",
    `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
current = sentinel.get_policy(sys.argv[3])
policy = current["draft"]
rule, = [rule for rule in policy["rules"] if rule["id"] == sys.argv[2]]
rule["reason"] = "Review the workflow under the revised budget policy."
draft = sentinel.save_draft(policy, expected_generation=current["draft_generation"])
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])`,
    join(directory, "sentinel.sqlite3"),
    ruleId,
    policyId,
  ]);
}

export async function startSentinel(
  directory: string,
  dailyTokenLimit?: number,
  options?: {
    clockGuardMarker?: string;
    clock?: {
      before: string;
      after: string;
      marker: string;
      credentialMarker?: string;
      rotateClient?: boolean;
    };
    incidentGrace?: number;
    referenceOnly?: boolean;
    jobLimit?: number;
    jobQueue?: { limit: number; timeout: number };
    estimateAgeSeconds?: number;
    conversationQueue?: { limit: number; timeout: number };
    dailyCostLimit?: string;
    periodBudget?: {
      period: "week" | "month" | "billing";
      metric: "runtime" | "tokens" | "cost";
      limit: number | string;
      billing?: { id: string; startsOn: string; endsBefore: string };
    };
    sharedPool?: {
      limit: number;
      peerGuarantee: number;
      emergencySlots?: number;
    };
    tokenEstimateRequired?: boolean;
    supervisionTargetLimit?: number;
    controlHandoff?: boolean;
    interventionReview?: boolean;
    mandateReview?: boolean;
    mandateScope?: string;
    watchScope?: { scope: string; targets: string[] };
    replay?: {
      scope: string;
      target: string;
      disclosure: "turn_results" | "message_content";
    };
    runDeadline?: { seconds: number; warnBefore?: number };
    legacyDispatchReview?: boolean;
    runUsageGuard?: "runtime" | "tokens" | "cost";
    budgetRecoveryRequired?: boolean;
    startRates?: {
      scope: "project" | "actor" | "route";
      window: number;
      max: number;
      target?: string;
    }[];
  },
) {
  if (!sentinelPython)
    throw new Error("Configure an interpreter with Sentinel installed.");
  const script = fileURLToPath(new URL("./sentinel-host.py", import.meta.url));
  const args = [script, directory];
  if (dailyTokenLimit !== undefined) args.push(String(dailyTokenLimit));
  const child = spawn(sentinelPython, args, {
    stdio: ["pipe", "pipe", "inherit"],
    env: {
      ...process.env,
      ...(options?.replay
        ? { CONDUCTOR_SENTINEL_FIXTURE_REPLAY: JSON.stringify(options.replay) }
        : {}),
      ...(options?.watchScope
        ? {
            CONDUCTOR_SENTINEL_FIXTURE_WATCH: JSON.stringify(
              options.watchScope,
            ),
          }
        : {}),
      ...(options?.mandateScope
        ? { CONDUCTOR_SENTINEL_FIXTURE_MANDATE_SCOPE: options.mandateScope }
        : {}),
      ...(options?.mandateReview
        ? { CONDUCTOR_SENTINEL_FIXTURE_MANDATE_REVIEW: "1" }
        : {}),
      ...(options?.legacyDispatchReview
        ? { CONDUCTOR_SENTINEL_FIXTURE_LEGACY_DISPATCH_REVIEW: "1" }
        : {}),
      ...(options?.clockGuardMarker
        ? { CONDUCTOR_SENTINEL_FIXTURE_CLOCK_GUARD: options.clockGuardMarker }
        : {}),
      ...(options?.clock
        ? { CONDUCTOR_SENTINEL_FIXTURE_CLOCK: JSON.stringify(options.clock) }
        : {}),
      ...(options?.incidentGrace === undefined
        ? {}
        : {
            CONDUCTOR_SENTINEL_FIXTURE_INCIDENT_GRACE: String(
              options.incidentGrace,
            ),
          }),
      ...(options?.jobLimit === undefined
        ? {}
        : { CONDUCTOR_SENTINEL_FIXTURE_JOB_LIMIT: String(options.jobLimit) }),
      ...(options?.estimateAgeSeconds === undefined
        ? {}
        : {
            CONDUCTOR_SENTINEL_FIXTURE_ESTIMATE_AGE: String(
              options.estimateAgeSeconds,
            ),
          }),
      ...(options?.jobQueue
        ? {
            CONDUCTOR_SENTINEL_FIXTURE_JOB_QUEUE: JSON.stringify(
              options.jobQueue,
            ),
          }
        : {}),
      ...(options?.conversationQueue
        ? {
            CONDUCTOR_SENTINEL_FIXTURE_CONVERSATION_QUEUE: JSON.stringify(
              options.conversationQueue,
            ),
          }
        : {}),
      ...(options?.dailyCostLimit === undefined
        ? {}
        : { CONDUCTOR_SENTINEL_FIXTURE_COST_LIMIT: options.dailyCostLimit }),
      ...(options?.periodBudget
        ? {
            CONDUCTOR_SENTINEL_FIXTURE_PERIOD_BUDGET: JSON.stringify(
              options.periodBudget,
            ),
          }
        : {}),
      ...(options?.sharedPool
        ? {
            CONDUCTOR_SENTINEL_FIXTURE_SHARED_POOL: JSON.stringify(
              options.sharedPool,
            ),
          }
        : {}),
      ...(options?.startRates
        ? {
            CONDUCTOR_SENTINEL_FIXTURE_START_RATES: JSON.stringify(
              options.startRates,
            ),
          }
        : {}),
      ...(options?.runDeadline
        ? {
            CONDUCTOR_SENTINEL_FIXTURE_RUN_DEADLINE: String(
              options.runDeadline.seconds,
            ),
            CONDUCTOR_SENTINEL_FIXTURE_RUN_WARN_BEFORE: String(
              options.runDeadline.warnBefore ?? 0,
            ),
          }
        : {}),
      ...(options?.tokenEstimateRequired
        ? { CONDUCTOR_SENTINEL_FIXTURE_REQUIRE_TOKEN_ESTIMATE: "1" }
        : {}),
      ...(options?.runUsageGuard
        ? { CONDUCTOR_SENTINEL_FIXTURE_RUN_USAGE_GUARD: options.runUsageGuard }
        : {}),
      ...(options?.budgetRecoveryRequired
        ? { CONDUCTOR_SENTINEL_FIXTURE_REQUIRE_BUDGET_RECOVERY: "1" }
        : {}),
      ...(options?.referenceOnly
        ? { CONDUCTOR_SENTINEL_FIXTURE_NOTICE_REFERENCE: "1" }
        : {}),
      ...(options?.controlHandoff
        ? { CONDUCTOR_SENTINEL_FIXTURE_CONTROL_HANDOFF: "1" }
        : {}),
      ...(options?.interventionReview
        ? { CONDUCTOR_SENTINEL_FIXTURE_INTERVENTION_REVIEW: "1" }
        : {}),
      ...(options?.supervisionTargetLimit === undefined
        ? {}
        : {
            CONDUCTOR_SENTINEL_FIXTURE_SUPERVISION_TARGET_LIMIT: String(
              options.supervisionTargetLimit,
            ),
          }),
    },
  });
  const closed = new Promise<number | null>((resolve) => {
    child.once("close", resolve);
  });
  const lines = createInterface({ input: child.stdout });
  const output = lines[Symbol.asyncIterator]();
  try {
    const { value, done } = await Promise.race([
      output.next(),
      new Promise<never>((_, reject) => child.once("error", reject)),
    ]);
    if (done) throw new Error("The Sentinel HTTP fixture exited early.");
    const { url, client, nextClient, operator, meter, peer } = JSON.parse(
      value,
    ) as {
      url: string;
      client: string;
      nextClient?: string;
      operator: string;
      meter: string;
      peer?: string;
    };
    return {
      url,
      client,
      nextClient,
      operator,
      meter,
      peer,
      async close() {
        lines.close();
        child.stdin.end();
        await closed;
      },
    };
  } catch (error) {
    child.stdin.end();
    lines.close();
    await closed;
    throw error;
  }
}
