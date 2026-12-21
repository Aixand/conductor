import { canonicalDigest, openPrivateDatabase } from "@conductor/operations";
import { openSentinelPolicy } from "@conductor/operations/sentinel";
import type { WorkExecutionReference } from "./contracts.js";

type WorkUsage = {
  source: string;
  sourceId: string;
  costMicros?: number;
  tokens?: number;
  settled: boolean;
};
type Turn = { conversation_id: string; turn_id: string };
type Retained = { reference: string; scope: string; route: string };
function retained(reference: WorkExecutionReference, directory: string) {
  if (
    reference.schema === "conductor.work-monitor-ref/v1" &&
    reference.key.startsWith("work-monitor:")
  ) {
    const runs = openPrivateDatabase(directory, "work-runs.sqlite3", {
      readOnly: true,
    });
    try {
      return runs
        .prepare<[string, string, string], Retained>(`
        SELECT json_extract(r.body,'$.conductorScope') AS scope,json_extract(p.body,'$.ownerRoute') AS route,m.value AS reference
        FROM runs r JOIN plans p ON p.identity=r.identity AND p.id=json_extract(r.body,'$.runPlanId')
         AND p.revision=json_extract(r.body,'$.planRevision') JOIN json_each(r.body,'$.mandates') m
        WHERE json_extract(m.value,'$.monitorId')=? AND json_extract(m.value,'$.requestKey')=?
          AND json_extract(m.value,'$.route')=? AND json_extract(m.value,'$.budgetReceipt') IS NOT NULL
      `)
        .get(reference.monitorId, reference.key, reference.route);
    } finally {
      runs.close();
    }
  }
  const db = openPrivateDatabase(directory, "work.sqlite3", { readOnly: true });
  try {
    const row = db
      .prepare<[string, string], Retained>(
        "SELECT reference,scope,work_route route FROM work_attempts WHERE workflow_key=? AND runner_route=? AND reference IS NOT NULL",
      )
      .get(reference.key, reference.route);
    if (
      !row ||
      canonicalDigest(JSON.parse(row.reference)) !== canonicalDigest(reference)
    )
      return;
    return row;
  } finally {
    db.close();
  }
}
function evaluationTurns(directory: string, monitorId: string, key: string) {
  const db = openPrivateDatabase(directory, "supervision.sqlite3", {
    readOnly: true,
  });
  try {
    const monitor = db
      .prepare<[string, string], { state: string }>(
        "SELECT state FROM monitors WHERE id=? AND key=? AND current_id IS NULL",
      )
      .get(monitorId, key);
    if (!monitor || !["completed", "cancelled"].includes(monitor.state)) return;
    const rows = db
      .prepare<[string], Turn & { phase: string }>(
        "SELECT conversation_id,turn_id,phase FROM evaluations WHERE monitor_id=? ORDER BY id LIMIT 1001",
      )
      .all(monitorId);
    if (
      !rows.length ||
      rows.length > 1000 ||
      rows.some(
        (r) => r.phase !== "settled" || !r.conversation_id || !r.turn_id,
      )
    )
      return;
    return rows.map(({ conversation_id, turn_id }) => ({
      conversation_id,
      turn_id,
    }));
  } finally {
    db.close();
  }
}

/** Only the native execution identity and Sentinel's meter establish consumption.
 * A report, an estimate and a missing charge must never be interpreted as zero. */
export async function resolveWorkUsage(
  reference: WorkExecutionReference,
  directory: string,
): Promise<WorkUsage> {
  const source =
    reference.schema === "aixand.workflow-job-ref/v1"
      ? "workflow"
      : reference.schema === "conductor.work-delegation-ref/v1"
        ? "agent"
        : "supervisor";
  const unavailable = {
    source,
    sourceId: canonicalDigest(reference),
    settled: false,
  };
  const policy = openSentinelPolicy();
  if (
    !policy?.enforcementIdentity ||
    process.env.CONDUCTOR_SENTINEL_MODE !== "enforce" ||
    process.env.CONDUCTOR_SENTINEL_WORK_ACCESS !== "1"
  )
    return unavailable;
  const owner = retained(reference, directory);
  if (!owner) return unavailable;
  const read = (input: Parameters<typeof policy.inspectWorkUsage>[2]) =>
    policy.inspectWorkUsage(owner.scope, owner.route, input);
  let result: Awaited<ReturnType<typeof read>>;
  switch (reference.schema) {
    case "aixand.workflow-job-ref/v1": {
      if (!reference.jobId || !reference.runDecisionId) return unavailable;
      result = await read({
        kind: "workflow",
        run_decision_id: reference.runDecisionId,
      });
      break;
    }
    case "conductor.work-delegation-ref/v1":
      result = await read({
        kind: "agent",
        assignment_id: reference.assignmentId,
        assignment_attempt_id: reference.attemptId,
        conversation_id: reference.conversationId,
        turn_id: reference.turnId,
      });
      break;
    case "conductor.work-monitor-ref/v1": {
      const turns = evaluationTurns(
        directory,
        reference.monitorId,
        reference.key,
      );
      if (!turns) return unavailable;
      result = await read({ kind: "supervisor", turns });
      break;
    }
  }
  if (!result?.settled) return unavailable;
  return {
    source: result.source,
    sourceId: result.source_id,
    costMicros: result.cost_micros,
    tokens: result.tokens,
    settled: true,
  };
}
