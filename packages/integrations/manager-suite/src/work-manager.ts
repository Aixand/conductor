import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { realpathSync, statSync } from "node:fs";
import { isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { operationKey } from "@conductor/operations";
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
    completed_at: z.string().nullable().optional(),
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
  acceptance: z.looseObject({
    state: z.string(),
    record: z.looseObject({ id }).nullable().optional(),
  }),
  truncated: z.boolean(),
});
export const workVerificationTargetSchema = z.strictObject({
  owner: z.string().min(1).max(256),
  workspaceId: z.uuid(),
  workItemId: z.uuid(),
  definitionRevision: z.int().positive(),
  reviewerId: z.uuid(),
});
export const workVerificationProofSchema = workVerificationTargetSchema.extend({
  acceptanceId: z.uuid(),
  workResultId: z.uuid(),
  sequence: z.int().positive(),
});
export type WorkVerificationTarget = z.infer<
  typeof workVerificationTargetSchema
>;
export type WorkVerificationProof = z.infer<typeof workVerificationProofSchema>;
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
const reopenWork = z.strictObject({
  workItemId: id,
  acceptanceId: id,
  expectedVersion: version,
  operationId: z.string().regex(/^work-reopen:[a-f0-9]{64}$/u),
  reason: z.string().trim().min(1).max(1000),
});
export const workReopenReceipt = reopenWork
  .pick({
    workItemId: true,
    acceptanceId: true,
    expectedVersion: true,
    operationId: true,
  })
  .extend({
    workspaceId: id,
    actorId: id,
    version,
    activityId: id,
    state: z.enum(["pending", "active"]),
  });
export type WorkReopenReceipt = z.infer<typeof workReopenReceipt>;
const disposition = z.enum(["inbox", "backlog", "selected", "deferred"]);
const overrideSubject = { workItemId: id, expectedVersion: version };
const assigneeReplacement = {
  ...overrideSubject,
  assignmentId: id,
  expectedAssignmentVersion: version,
  fromActorId: id,
  toActorId: id,
};
export const workOverrideChange = z.discriminatedUnion("kind", [
  z.strictObject({
    ...overrideSubject,
    kind: z.literal("blocker"),
    blockerId: id,
    expectedBlockerVersion: version,
  }),
  z.strictObject({
    ...overrideSubject,
    kind: z.literal("disposition"),
    fromDisposition: disposition,
    toDisposition: disposition,
  }),
  z.strictObject({
    ...assigneeReplacement,
    kind: z.literal("assignment"),
  }),
]);
export const workOverrideAction = z.strictObject({
  change: workOverrideChange,
  reason: z.string().trim().min(1).max(1000),
});
export const workAssignmentChange = z.discriminatedUnion("kind", [
  z.strictObject({
    ...overrideSubject,
    kind: z.literal("assign"),
    toActorId: id,
  }),
  z.strictObject({ ...assigneeReplacement, kind: z.literal("reassign") }),
]);
export const workAssignmentAction = workOverrideAction.extend({
  change: workAssignmentChange,
});
export const workChange = z.discriminatedUnion("kind", [
  ...workOverrideChange.options,
  ...workAssignmentChange.options,
]);
const workChangeRequest = workOverrideAction.extend({
  change: workChange,
  operationId: z.string().regex(/^work-(override|assignment):[a-f0-9]{64}$/u),
});
export const workChangeTarget = z.strictObject({
  workspaceId: id,
  actorId: id,
  change: workChange,
});
export const workChangeReceipt = workChangeTarget.extend({
  operationId: workChangeRequest.shape.operationId,
  activityId: id,
  resultingVersion: version,
  createdAssignment: z.strictObject({ id, version }).optional(),
  replacementAssignment: z.strictObject({ id, version }).optional(),
});
export type WorkChangeReceipt = z.infer<typeof workChangeReceipt>;
const exceptionBinding = z.strictObject({
  workItemId: id,
  expectedVersion: version,
  definitionRevision: version,
  expectedAcceptanceId: id.nullable(),
  outcomeAssessmentId: id,
  resultId: id,
  verificationDigest: z.string().regex(/^[a-f0-9]{64}$/u),
});
export const workAcceptanceExceptionTarget = exceptionBinding.extend({
  workspaceId: id,
  actorId: id,
  outcomeResult: z.enum([
    "achieved",
    "partially_achieved",
    "not_achieved",
    "inconclusive",
  ]),
  verificationStatus: workReviewSchema.shape.verification.shape.status,
});
export type WorkAcceptanceExceptionTarget = z.infer<
  typeof workAcceptanceExceptionTarget
>;
export const workAcceptanceExceptionRequest = exceptionBinding.extend({
  reason: z.string().trim().min(1).max(1000),
});
const acceptException = workAcceptanceExceptionRequest.extend({
  operationId: z.string().regex(/^work-accept-exception:[a-f0-9]{64}$/u),
});
export const workAcceptanceExceptionReceipt = acceptException
  .omit({ reason: true })
  .extend({
    workspaceId: id,
    actorId: id,
    acceptanceId: id,
    activityId: id,
    state: z.literal("accepted_with_exception"),
  });
export type WorkAcceptanceExceptionReceipt = z.infer<
  typeof workAcceptanceExceptionReceipt
>;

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
export const workReassignmentSelection = z.strictObject({
  workspaceId: id,
  workItemId: id,
  assignmentId: id,
  replacementActorIds: z.array(id).min(1).max(64),
});
export const workReassignmentTargetSchema = workAssignmentSchema.extend({
  workVersion: version,
});
const workReassignmentCommand = workReassignmentSelection
  .omit({ replacementActorIds: true })
  .extend({
    operationId: operationKey,
    newActorId: id,
    expectedVersion: version,
    expectedWorkVersion: version.optional(),
    reason: z.string().trim().min(1).max(4000),
  });
export const workReassignmentReceiptSchema = workReassignmentCommand
  .omit({ expectedVersion: true, reason: true })
  .extend({
    kind: z.literal("work_reassignment"),
    status: z.enum(["completed", "failed"]),
    replacementAssignmentId: id.nullable(),
    error: z.strictObject({ code: z.string(), message: z.string() }).optional(),
  });
export type WorkReassignmentReceipt = z.infer<
  typeof workReassignmentReceiptSchema
>;
export type WorkReassignmentSelection = z.infer<
  typeof workReassignmentSelection
>;
type WorkReassignmentCommand = z.infer<typeof workReassignmentCommand>;
type WorkReassignmentCommands = {
  reassignmentTarget(
    input: WorkReassignmentSelection,
  ): Promise<z.infer<typeof workReassignmentTargetSchema>>;
  inspectReassignment(
    input: WorkReassignmentCommand,
  ): Promise<WorkReassignmentReceipt | null>;
  reassign(input: WorkReassignmentCommand): Promise<WorkReassignmentReceipt>;
};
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
  verification?(
    input: WorkVerificationTarget,
  ): Promise<WorkVerificationProof | null>;
  complete(
    input: z.input<typeof completeWork>,
  ): Promise<z.infer<typeof workCompletionReceipt>>;
  reopen?(input: z.input<typeof reopenWork>): Promise<WorkReopenReceipt>;
  inspectReopen?(
    input: z.input<typeof reopenWork>,
  ): Promise<WorkReopenReceipt | null>;
  reviewChange?(
    change: z.input<typeof workChange>,
  ): Promise<z.infer<typeof workChangeTarget>>;
  applyChange?(
    input: z.input<typeof workChangeRequest>,
  ): Promise<WorkChangeReceipt>;
  inspectChange?(
    input: z.input<typeof workChangeRequest>,
  ): Promise<WorkChangeReceipt | null>;
  acceptanceExceptionTarget?(
    workItemId: string,
  ): Promise<WorkAcceptanceExceptionTarget>;
  acceptWithException?(
    input: z.input<typeof acceptException>,
  ): Promise<WorkAcceptanceExceptionReceipt>;
  inspectAcceptanceException?(
    input: z.input<typeof acceptException>,
  ): Promise<WorkAcceptanceExceptionReceipt | null>;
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

export function workManagerBinding(options: {
  database: string;
  workspaceId: string;
  actorId: string;
}) {
  const { database } = options;
  if (!isAbsolute(database) || !statSync(database).isFile())
    throw new Error("Configure an existing absolute Work Manager database.");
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
  return { source, identity, workspaceId, actorId, route };
}

export function localWorkManager(options: {
  python: string;
  managed?: {
    route: string;
    dispatch: (command: string, input: unknown) => Promise<unknown>;
  };
  database: string;
  workspaceId: string;
  actorId: string;
}): WorkManagerOwner & WorkReassignmentCommands {
  const { python } = options;
  if (!isAbsolute(python))
    throw new Error(
      "Configure an absolute Python interpreter and an existing Work Manager database.",
    );
  const {
    source,
    identity,
    workspaceId,
    actorId,
    route: baseRoute,
  } = workManagerBinding(options);
  const route = options.managed?.route ?? baseRoute;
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
    if (options.managed) {
      payload = await options.managed.dispatch(command, input);
    } else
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
    async verification(input) {
      const request = workVerificationTargetSchema.parse(input);
      if (request.owner !== route || request.workspaceId !== workspaceId)
        throw Object.assign(
          new Error(
            "The Work verification names a different owner or workspace.",
          ),
          { code: "owner_changed" },
        );
      const proof = await call(
        "verify-work-acceptance",
        request,
        workVerificationProofSchema.omit({ owner: true }).nullable(),
      );
      return proof && { ...proof, owner: route };
    },
    complete(input) {
      return call("complete", completeWork.parse(input), workCompletionReceipt);
    },
    reopen(input) {
      return call("reopen", reopenWork.parse(input), workReopenReceipt);
    },
    inspectReopen(input) {
      return call(
        "inspect-reopen",
        reopenWork.parse(input),
        workReopenReceipt.nullable(),
      );
    },
    reviewChange(change) {
      return call(
        "review-work-change",
        workChange.parse(change),
        workChangeTarget,
      );
    },
    applyChange(input) {
      return call(
        "apply-work-change",
        workChangeRequest.parse(input),
        workChangeReceipt,
      );
    },
    inspectChange(input) {
      return call(
        "inspect-work-change",
        workChangeRequest.parse(input),
        workChangeReceipt.nullable(),
      );
    },
    acceptanceExceptionTarget(workItemId) {
      return call(
        "acceptance-exception-target",
        id.parse(workItemId),
        workAcceptanceExceptionTarget,
      );
    },
    acceptWithException(input) {
      return call(
        "accept-with-exception",
        acceptException.parse(input),
        workAcceptanceExceptionReceipt,
      );
    },
    inspectAcceptanceException(input) {
      return call(
        "inspect-acceptance-exception",
        acceptException.parse(input),
        workAcceptanceExceptionReceipt.nullable(),
      );
    },
    assignment(assignmentId) {
      return call("assignment", id.parse(assignmentId), workAssignmentSchema);
    },
    reassignmentTarget(input) {
      return call(
        "reassignment-target",
        workReassignmentSelection.parse(input),
        workReassignmentTargetSchema,
      );
    },
    inspectReassignment(input) {
      return call(
        "inspect-reassignment",
        workReassignmentCommand.parse(input),
        workReassignmentReceiptSchema.nullable(),
      );
    },
    reassign(input) {
      return call(
        "reassign",
        workReassignmentCommand.parse(input),
        workReassignmentReceiptSchema,
      );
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

export function openConfiguredWorkManager() {
  function configured(name: string) {
    const value = process.env[name];
    if (!value) throw new Error(`Set ${name} for the local work host.`);
    return value;
  }
  return localWorkManager({
    python: configured("CONDUCTOR_WORK_MANAGER_PYTHON"),
    database: configured("CONDUCTOR_WORK_MANAGER_DATABASE"),
    workspaceId: configured("CONDUCTOR_WORK_MANAGER_WORKSPACE"),
    actorId: configured("CONDUCTOR_WORK_MANAGER_ACTOR"),
  });
}
