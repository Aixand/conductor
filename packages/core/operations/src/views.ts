import { createHash } from "node:crypto";
import { z } from "zod";
import { automationOriginSchema } from "./automation-origin.js";
import { operationKey } from "./journal.js";
import { operationPageSchema, operationWaitTimeout } from "./observation.js";

export const operationViewSchema = "conductor.operation/v1";
export const operationKind = z.enum([
  "conversation",
  "workflow",
  "delegation",
  "supervision",
  "work",
  "schedule",
  "occurrence",
]);
export type OperationKind = z.infer<typeof operationKind>;

export const operationPhase = z.enum([
  "pending",
  "accepted",
  "running",
  "waiting",
  "blocked",
  "uncertain",
  "completed",
  "failed",
  "cancelled",
]);
export type OperationPhase = z.infer<typeof operationPhase>;

export const operationReference = z.strictObject({
  kind: z.string().min(1).max(64),
  route: operationKey,
  id: operationKey,
});
export type OperationReference = z.infer<typeof operationReference>;

const relationship = z.strictObject({
  relation: z.enum([
    "parent",
    "child",
    "turn",
    "attempt",
    "target",
    "continuation",
    "work_item",
    "definition",
    "schedule",
    "occurrence",
    "report",
    "delivery",
  ]),
  target: operationReference,
});
export type OperationLink = z.infer<typeof relationship>;

export const operationSnapshot = z.strictObject({
  key: operationKey,
  intentKey: operationKey.optional(),
  phase: operationPhase,
  ownerState: z.string().min(1).max(128),
  ownerRevision: z.int().nonnegative().optional(),
  ownerSequence: z.int().positive().optional(),
  owner: operationReference,
  externalId: operationKey.optional(),
  admitted: z.boolean(),
  settled: z.boolean(),
  reconcilable: z.boolean().optional(),
  result: z.enum(["pending", "available", "unsupported"]),
  links: z.array(relationship).max(128).default([]),
  automationOrigin: automationOriginSchema.optional(),
  eventLineage: automationOriginSchema.shape.lineage.optional(),
  detail: z.string().min(1).max(256).optional(),
});
export type OperationSnapshot = z.infer<typeof operationSnapshot>;

export const operationViewId = z.string().regex(/^op_[a-f0-9]{64}$/);
export const operationQuery = operationPageSchema.extend({
  kind: operationKind.optional(),
  phase: operationPhase.optional(),
  related: operationReference.optional(),
  relation: relationship.shape.relation.optional(),
});
export const operationSelection = z.strictObject({
  id: operationViewId,
});
export const operationWait = operationSelection
  .extend({
    condition: z.enum(["admitted", "settled", "result", "changed"]),
    revision: z.int().positive().optional(),
    timeoutMs: operationWaitTimeout,
  })
  .refine(
    (request) =>
      request.condition !== "changed" || request.revision !== undefined,
    "Provide the observed revision when waiting for a change.",
  );

export const operationAvailability = z.union([
  z.strictObject({ state: z.enum(["recorded", "available"]) }),
  z.strictObject({
    state: z.literal("unavailable"),
    code: z.string(),
    approvalId: z.uuid().optional(),
  }),
]);
export type OperationAvailability = z.infer<typeof operationAvailability>;
export const operationView = operationSnapshot.extend({
  schema: z.literal(operationViewSchema),
  id: operationViewId,
  kind: operationKind,
  revision: z.int().positive(),
  observedAt: z.int().nonnegative(),
  availability: operationAvailability,
  canCancel: z.boolean(),
  cancellation: z
    .strictObject({
      key: operationKey,
      ownerKey: operationKey.optional(),
      state: z.enum(["requested", "acknowledged", "uncertain", "rejected"]),
      code: z.string().optional(),
    })
    .nullable(),
});
export type OperationView = z.infer<typeof operationView>;
export const operationViewJsonSchema = () => z.toJSONSchema(operationView);

export class OperationViewError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "OperationViewError";
  }
}

export function operationViewIdentity(
  scope: string,
  kind: OperationKind,
  binding: string,
  key: string,
) {
  return `op_${createHash("sha256")
    .update(JSON.stringify([scope, kind, binding, key]))
    .digest("hex")}`;
}

export function canonicalDigest(value: unknown) {
  return createHash("sha256")
    .update(
      JSON.stringify(value, (_key, entry) =>
        entry !== null && typeof entry === "object" && !Array.isArray(entry)
          ? Object.fromEntries(
              Object.keys(entry)
                .sort()
                .map((key) => [key, entry[key]]),
            )
          : entry,
      ),
    )
    .digest("hex");
}
