import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { realpathSync, statSync } from "node:fs";
import { isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { z } from "zod";

const version = z.int().positive();
const id = z.uuid();
const optionalText = z.string().nullable();
export const workContextSchema = z.strictObject({
  schema: z.literal("conductor.work-context/v1"),
  workspaceId: id,
  actorId: id,
  workItemId: id,
  version,
  definitionRevision: version,
  title: z.string(),
  description: z.string(),
  intent: optionalText,
  expectedOutcome: optionalText,
  ancestors: z
    .array(
      z.strictObject({
        workItemId: id,
        version,
        definitionRevision: version,
        typeKey: z.string(),
        title: z.string(),
        expectedOutcome: optionalText,
      }),
    )
    .optional(),
  criteria: z.array(
    z.strictObject({
      id,
      revision: version,
      title: z.string(),
      description: z.string(),
      required: z.boolean(),
    }),
  ),
  references: z.array(
    z.strictObject({
      uri: z.string(),
      revision: optionalText,
      anchor: optionalText,
    }),
  ),
  prerequisites: z.array(
    z.strictObject({
      relationshipId: id,
      workItemId: id,
      reason: optionalText,
    }),
  ),
  actionable: z.boolean(),
  readiness: z.strictObject({
    ready: z.boolean(),
    unsatisfied: z.int().nonnegative(),
    prerequisites: z.int().nonnegative(),
    explicitBlockers: z.int().nonnegative(),
  }),
});
export type WorkContext = z.infer<typeof workContextSchema>;
const dispatchCandidate = z.strictObject({ workItemId: id, version });
export type DispatchCandidate = z.infer<typeof dispatchCandidate>;
const dispatchCheckpoint = z.string().min(1).max(4096);
const dispatchEventPage = z.strictObject({
  checkpoint: dispatchCheckpoint,
  reset: z
    .enum([
      "initial",
      "EVENT_CURSOR_EXPIRED",
      "EVENT_STREAM_GENERATION_MISMATCH",
      "INVALID_EVENT_CURSOR",
    ])
    .nullable(),
  eventIds: z.array(id).max(8),
});
export const workBlockerSchema = z.strictObject({
  id,
  workspaceId: id,
  workItemId: id,
  version,
  title: z.string(),
  description: z.string(),
  active: z.boolean(),
});
export const workLifecycleSchema = z.strictObject({
  workspaceId: id,
  workItemId: id,
  version,
  transitionVersion: version.nullable(),
  state: z.enum(["pending", "active", "paused", "completed", "cancelled"]),
});
export const workReviewSchema = z.looseObject({
  work_item: z.looseObject({
    id,
    workspace_id: id,
    version,
    definition_revision: version,
  }),
  verification: z.looseObject({
    status: z.enum([
      "not_assessed",
      "partial",
      "verified",
      "failed",
      "inconclusive",
      "stale",
    ]),
  }),
  acceptance: z.looseObject({ state: z.string() }),
  truncated: z.boolean(),
});
const completeWork = z.strictObject({
  workItemId: id,
  expectedVersion: version,
  definitionRevision: version,
  acceptanceId: id,
  resultId: id,
  operationId: z.string().regex(/^work-complete:[a-f0-9]{64}$/u),
  reason: z.string().trim().min(1).max(1000),
});
export const workCompletionReceipt = completeWork
  .pick({
    workItemId: true,
    acceptanceId: true,
    operationId: true,
  })
  .extend({ workspaceId: id, version, completed: z.boolean() });
export const workAssignmentSchema = z.strictObject({
  id,
  workspaceId: id,
  workItemId: id,
  actorId: id,
  version,
  role: z.enum([
    "owner",
    "assignee",
    "contributor",
    "reviewer",
    "approver",
    "watcher",
  ]),
  active: z.boolean(),
});
export type WorkAssignment = z.infer<typeof workAssignmentSchema>;
const workResultFields = {
  attemptId: id,
  workItemId: id,
  expectedVersion: version,
  definitionRevision: version,
};
const executionId = z.string().min(1).max(256);
const recordResult = z.union([
  z.strictObject({ ...workResultFields, jobId: executionId }),
  z.strictObject({
    ...workResultFields,
    executionKind: z.enum(["workflow", "agent", "supervisor"]),
    executionId,
  }),
]);
export const workResultReceipt = z.strictObject({
  workspaceId: id,
  actorId: id,
  workItemId: id,
  definitionRevision: version,
  resultId: id,
});
export type WorkResultReceipt = z.infer<typeof workResultReceipt>;
const reportProgress = z.strictObject({
  workItemId: id,
  expectedVersion: version,
  definitionRevision: version,
  resultId: id,
  operationId: z.string().regex(/^work-progress:[a-f0-9]{64}$/u),
  percent: z.int().min(0).max(100),
});
export const workProgressReceipt = reportProgress
  .pick({
    workItemId: true,
    operationId: true,
    percent: true,
  })
  .extend({ workspaceId: id, actorId: id });
export type WorkProgressReceipt = z.infer<typeof workProgressReceipt>;
export type WorkManagerOwner = {
  route: string;
  workspaceId: string;
  actorId: string;
  capture(workItemId: string): Promise<WorkContext>;
  prioritized(workItemIds: readonly string[]): Promise<DispatchCandidate[]>;
  dispatchEvents(
    checkpoint: string | null,
  ): Promise<z.infer<typeof dispatchEventPage>>;
  lifecycle(workItemId: string): Promise<z.infer<typeof workLifecycleSchema>>;
  blocker(blockerId: string): Promise<z.infer<typeof workBlockerSchema>>;
  review(
    workItemId: string,
    page: { limit: number; offset: number },
  ): Promise<z.infer<typeof workReviewSchema>>;
  complete(
    input: z.input<typeof completeWork>,
  ): Promise<z.infer<typeof workCompletionReceipt>>;
  assignment(assignmentId: string): Promise<WorkAssignment>;
  recordResult(input: z.input<typeof recordResult>): Promise<WorkResultReceipt>;
  reportProgress(
    input: z.input<typeof reportProgress>,
  ): Promise<WorkProgressReceipt>;
};
const ownerError = z.strictObject({
  error: z.strictObject({ code: z.string(), message: z.string() }),
});
const response = z.union([z.strictObject({ value: z.unknown() }), ownerError]);
const execute = promisify(execFile);
const bridge = fileURLToPath(
  new URL("../python/work_manager_owner.py", import.meta.url),
);

export function localWorkManager(options: {
  python: string;
  database: string;
  workspaceId: string;
  actorId: string;
}): WorkManagerOwner {
  const { python, database } = options;
  if (
    !isAbsolute(python) ||
    !isAbsolute(database) ||
    !statSync(database).isFile()
  )
    throw new Error(
      "Configure an absolute Python interpreter and an existing Work Manager database.",
    );
  const source = realpathSync(database);
  const identity = statSync(source);
  const workspaceId = id.parse(options.workspaceId);
  const actorId = id.parse(options.actorId);
  const route = createHash("sha256")
    .update(
      JSON.stringify([
        source,
        identity.dev,
        identity.ino,
        workspaceId,
        actorId,
      ]),
    )
    .digest("hex");
  async function call<T extends z.ZodType>(
    command: string,
    input: unknown,
    schema: T,
  ): Promise<z.output<T>> {
    let current: ReturnType<typeof statSync>;
    try {
      current = statSync(source);
    } catch {
      throw Object.assign(
        new Error("The Work Manager database is unavailable."),
        {
          code: "work_manager_unavailable",
        },
      );
    }
    if (current.dev !== identity.dev || current.ino !== identity.ino)
      throw Object.assign(new Error("The Work Manager database changed."), {
        code: "owner_changed",
      });
    let payload: unknown;
    try {
      const { stdout } = await execute(
        python,
        [
          "-B",
          bridge,
          source,
          workspaceId,
          actorId,
          command,
          JSON.stringify(input),
        ],
        { timeout: 15_000, maxBuffer: 8 * 1024 * 1024 },
      );
      payload = JSON.parse(stdout);
    } catch {
      throw Object.assign(
        new Error("The configured Work Manager could not return a response."),
        { code: "work_manager_unavailable" },
      );
    }
    const result = response.parse(payload);
    if ("error" in result)
      throw Object.assign(new Error(result.error.message), {
        code: result.error.code,
      });
    return schema.parse(result.value);
  }
  return {
    route,
    workspaceId,
    actorId,
    capture(workItemId) {
      return call("capture", id.parse(workItemId), workContextSchema);
    },
    prioritized(workItemIds) {
      return call(
        "prioritized",
        z.array(id).max(100).parse(workItemIds),
        z.array(dispatchCandidate).max(100),
      );
    },
    dispatchEvents(checkpoint) {
      return call(
        "dispatch-events",
        dispatchCheckpoint.nullable().parse(checkpoint),
        dispatchEventPage,
      );
    },
    lifecycle(workItemId) {
      return call("lifecycle", id.parse(workItemId), workLifecycleSchema);
    },
    blocker(blockerId) {
      return call("blocker", id.parse(blockerId), workBlockerSchema);
    },
    review(workItemId, page) {
      return call(
        "review",
        { workItemId: id.parse(workItemId), ...page },
        workReviewSchema,
      );
    },
    complete(input) {
      return call("complete", completeWork.parse(input), workCompletionReceipt);
    },
    assignment(assignmentId) {
      return call("assignment", id.parse(assignmentId), workAssignmentSchema);
    },
    recordResult(input) {
      const result = recordResult.parse(input);
      if ("jobId" in result) {
        const { jobId, ...fields } = result;
        return call(
          "record-result",
          {
            ...fields,
            executionKind: "workflow",
            executionId: jobId,
          },
          workResultReceipt,
        );
      }
      return call("record-result", result, workResultReceipt);
    },
    reportProgress(input) {
      return call(
        "report-progress",
        reportProgress.parse(input),
        workProgressReceipt,
      );
    },
  };
}
