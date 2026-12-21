import { createHash } from "node:crypto";
import { lstatSync, realpathSync } from "node:fs";
import { isAbsolute, join } from "node:path";
import {
  canonicalDigest,
  OperationViewError,
  openPrivateDatabase,
  operationKey,
  operationScope,
} from "@conductor/operations";
import {
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import {
  localWorkflowRoute,
  openLocalWorkflowControl,
} from "@conductor/workflows/local";
import { z } from "zod";

const publish = "workflow.artifact.publish";
const database = "workflow-artifacts.sqlite3";
const absolute = z.string().refine(isAbsolute);
const digest = (value: string) =>
  createHash("sha256").update(value).digest("hex");
const request = z.strictObject({
  key: operationKey,
  operationId: z.uuid(),
  jobId: z.string().regex(/^JOB-[a-f0-9-]{36}$/u),
  attemptId: z.string().regex(/^ATT-[a-f0-9-]{36}$/u),
  contentDigest: z.string().regex(/^[a-f0-9]{64}$/u),
});
const checks = z
  .record(
    z.string().regex(/^[A-Za-z][A-Za-z0-9_]{0,63}$/u),
    z.union([
      z.enum(["boolean", "integer"]),
      z
        .array(z.string().regex(/^[a-zA-Z0-9_.:-]{1,128}$/u))
        .min(1)
        .max(64),
    ]),
  )
  .refine(
    (fields) =>
      Object.keys(fields).length > 0 && Object.keys(fields).length <= 64,
  );
const release = z.strictObject({
  directory: absolute,
  destination: operationScope,
  project: operationScope,
  scope: operationScope,
  route: operationScope,
  fields: checks,
  classification: z
    .strictObject({
      label: z.string().regex(/^[a-z][a-z0-9_-]{0,63}$/u),
      jobId: request.shape.jobId,
      attemptId: request.shape.attemptId,
      contentDigest: request.shape.contentDigest,
    })
    .optional(),
});

function checkedContent(value: unknown, fields: z.infer<typeof checks>) {
  const rejected = new OperationViewError(
    "content_rejected",
    "Workflow outputs do not match the approved fields and values.",
  );
  if (
    typeof value !== "object" ||
    !value ||
    Array.isArray(value) ||
    Object.keys(value).length !== Object.keys(fields).length
  )
    throw rejected;
  const result = value as Record<string, unknown>;
  const entries = Object.keys(fields)
    .sort()
    .map((name) => {
      const rule = fields[name];
      const item = result[name];
      if (
        !rule ||
        !Object.hasOwn(result, name) ||
        (rule === "boolean"
          ? typeof item !== "boolean"
          : rule === "integer"
            ? !Number.isSafeInteger(item)
            : typeof item !== "string" || !rule.includes(item))
      )
        throw rejected;
      return [name, item];
    });
  return JSON.stringify(Object.fromEntries(entries));
}

function destinationHome(directory: string) {
  if (!lstatSync(directory).isDirectory())
    throw new OperationViewError(
      "configuration",
      "Use an existing private release directory.",
    );
  const home = realpathSync(directory);
  const existing = lstatSync(join(home, database), { throwIfNoEntry: false });
  if (existing && (!existing.isFile() || existing.nlink !== 1))
    throw new OperationViewError(
      "configuration",
      "Use a dedicated artifact database.",
    );
  return home;
}

const deletion = request.extend({
  publicationDecisionId: z.uuid(),
  publicationApprovalId: z.uuid(),
});

export async function manageWorkflowArtifact(
  command: "publish-result" | "delete-result",
  input: unknown,
) {
  const removal =
    command === "delete-result" ? deletion.parse(input) : undefined;
  const expected = removal ?? request.parse(input);
  const operation = removal ? "workflow.artifact.delete" : publish;
  const config = release.parse(
    JSON.parse(process.env.CONDUCTOR_WORKFLOW_ARTIFACT ?? "null"),
  );
  const scope = operationScope.parse(process.env.CONDUCTOR_WORKFLOW_SCOPE);
  const route = localWorkflowRoute(
    absolute.parse(process.env.WORKFLOW_RUNNER_HOME),
  );
  const policy = openSentinelPolicy();
  if (
    !policy?.enforcementIdentity ||
    config.project !== policy.enforcementProject ||
    config.scope !== scope ||
    config.route !== route.id
  )
    throw new OperationViewError(
      "configuration",
      "Configure Sentinel enforcement and the exact release source.",
    );
  const host = openLocalWorkflowControl({
    directory: absolute.parse(process.env.CONDUCTOR_WORKFLOW_STATE_DIR),
    scope,
    route,
    policy,
  });
  try {
    const snapshot = async () => {
      const observed = await host.control.lookup(expected.key);
      const job = observed?.job;
      const ref = observed?.reference;
      if (
        !job ||
        !ref ||
        ref.operationId !== expected.operationId ||
        ref.route !== route.id ||
        ref.jobId !== expected.jobId ||
        job.id !== expected.jobId ||
        job.attempt_id !== expected.attemptId ||
        observed.cancellationRequested ||
        job.cancel_requested ||
        job.state !== "completed" ||
        job.error !== null ||
        !ref.runDecisionId ||
        (job.root_budget && job.root_budget.state !== "closed") ||
        (await policy.inspectRun(ref.runDecisionId))?.status !== "succeeded"
      )
        throw new OperationViewError(
          "source_changed",
          "A matching successful, settled workflow attempt is required.",
        );
      const content = checkedContent(job.result, config.fields);
      if (digest(content) !== expected.contentDigest)
        throw new OperationViewError(
          "digest_mismatch",
          "The workflow content digest does not match.",
        );
      const classified = config.classification;
      if (
        classified &&
        (classified.jobId !== job.id ||
          classified.attemptId !== job.attempt_id ||
          classified.contentDigest !== expected.contentDigest)
      )
        throw new OperationViewError(
          "classification_mismatch",
          "The classification does not cover this workflow attempt and content.",
        );
      const home = destinationHome(config.directory);
      const artifact = {
        schema_version: 1,
        operation_id: ref.operationId,
        run_decision_id: ref.runDecisionId,
        attempt_id: job.attempt_id,
        submission_key_digest: digest(expected.key),
        content_bytes: Buffer.byteLength(content),
        content_digest: expected.contentDigest,
        checks_digest: canonicalDigest(config.fields),
        ...(classified && { classification: classified.label }),
        destination: config.destination,
        destination_digest: canonicalDigest([home, database]),
      };
      const source = {
        conductor_scope: scope,
        owner_route: route.id,
        workflow_artifact: artifact,
      };
      const context = removal
        ? {
            ...source,
            publication_receipt: {
              decision_id: removal.publicationDecisionId,
              approval_id: removal.publicationApprovalId,
            },
          }
        : source;
      const intent = [operation, config.project, job.id, context];
      return {
        home,
        content,
        context,
        source,
        intentDigest: canonicalDigest(intent),
      };
    };
    const before = await snapshot();
    let approval: string | undefined;
    const decision = await policy.authorize(
      {
        operation,
        operationKey: `${removal ? "delete-artifact" : "artifact"}:${expected.operationId}`,
        scope,
        route: route.id,
        target: expected.jobId,
        intentDigest: before.intentDigest,
        context: before.context,
      },
      {
        recoverApproval: { revalidate: true },
        onApproved: (id) => {
          approval = id;
        },
      },
    );
    if (
      !decision ||
      !approval ||
      !(await policy.hasIndependentApproval(approval))
    )
      throw new SentinelPolicyError(
        "policy_denied",
        "Independent artifact review is required.",
      );
    const current = await snapshot();
    if (current.intentDigest !== before.intentDigest)
      throw new OperationViewError(
        "source_changed",
        "The reviewed artifact changed.",
      );
    // Visibility and the original receipt share one commit, including across concurrent retries.
    if (
      removal &&
      !lstatSync(join(current.home, database), { throwIfNoEntry: false })
    )
      throw new OperationViewError(
        "not_found",
        "The published artifact is unavailable.",
      );
    const db = openPrivateDatabase(current.home, database);
    try {
      db.pragma("busy_timeout = 5000");
      return db
        .transaction(() => {
          db.exec(`CREATE TABLE IF NOT EXISTS workflow_artifacts (
          operation_id TEXT PRIMARY KEY, content TEXT NOT NULL, receipt TEXT NOT NULL
        ) STRICT;
          CREATE TABLE IF NOT EXISTS workflow_artifact_deletions (
            operation_id TEXT PRIMARY KEY, receipt TEXT NOT NULL
          ) STRICT`);
          const previous = db
            .prepare<[string], { content: string; receipt: string }>(
              "SELECT content, receipt FROM workflow_artifacts WHERE operation_id = ?",
            )
            .get(expected.operationId);
          const binding = {
            schema: "conductor.workflow-artifact/v1",
            project: config.project,
            jobId: expected.jobId,
            intentDigest: canonicalDigest([
              publish,
              config.project,
              expected.jobId,
              current.source,
            ]),
            ...current.source,
          };
          const tombstone = db
            .prepare<[string], { receipt: string }>(
              "SELECT receipt FROM workflow_artifact_deletions WHERE operation_id = ?",
            )
            .get(expected.operationId);
          const removedBinding = {
            schema: "conductor.workflow-artifact-deletion/v1",
            project: config.project,
            jobId: expected.jobId,
            intentDigest: current.intentDigest,
            ...current.context,
          };
          if (tombstone) {
            if (!removal || previous)
              throw new OperationViewError(
                "artifact_deleted",
                "This workflow artifact was removed.",
              );
            return replay(removedBinding, tombstone.receipt);
          }
          if (previous) {
            if (previous.content !== current.content) throw conflict();
            if (!removal) return replay(binding, previous.receipt);
            const original = {
              ...binding,
              decisionId: removal.publicationDecisionId,
              approvalId: removal.publicationApprovalId,
            };
            if (previous.receipt !== JSON.stringify(original)) throw conflict();
            const receipt = {
              ...removedBinding,
              decisionId: decision,
              approvalId: approval,
            };
            db.prepare(
              "INSERT INTO workflow_artifact_deletions(operation_id,receipt) VALUES (?,?)",
            ).run(expected.operationId, JSON.stringify(receipt));
            db.prepare(
              "DELETE FROM workflow_artifacts WHERE operation_id = ?",
            ).run(expected.operationId);
            return { receipt, replayed: false };
          }
          if (removal)
            throw new OperationViewError(
              "not_found",
              "The published artifact is unavailable.",
            );
          const receipt = {
            ...binding,
            decisionId: decision,
            approvalId: approval,
          };
          db.prepare(
            "INSERT INTO workflow_artifacts(operation_id,content,receipt) VALUES (?,?,?)",
          ).run(expected.operationId, current.content, JSON.stringify(receipt));
          return { receipt, replayed: false };
        })
        .immediate();
    } finally {
      db.close();
    }
  } finally {
    host.close();
  }
}

function conflict() {
  return new OperationViewError(
    "publication_conflict",
    "A different artifact or receipt occupies this operation.",
  );
}

function replay(binding: object, stored: string) {
  const ids = z
    .object({ decisionId: z.uuid(), approvalId: z.uuid() })
    .parse(JSON.parse(stored));
  const receipt = { ...binding, ...ids };
  if (stored !== JSON.stringify(receipt)) throw conflict();
  return { receipt, replayed: true };
}
