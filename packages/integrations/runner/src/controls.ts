import { z } from "zod";

const reference = z.string().min(1).max(256);
const controlRevision = z.string().regex(/^sha256:[0-9a-f]{64}$/u);
export const jobControlAction = z.enum(["hold", "release", "cancel", "resume"]);
export const jobControl = z.strictObject({
  operation_id: reference,
  job_id: reference,
  submission_key: reference,
  action: jobControlAction,
  expected_attempt_id: reference.nullable(),
  expected_control_revision: controlRevision.optional(),
});
export const jobControlTarget = z.strictObject({
  job_id: reference,
  submission_key: reference,
  revision: controlRevision,
  delegated_recovery: z.literal(true).optional(),
  previous_control: z
    .strictObject({
      operation_id: reference,
      action: jobControlAction,
      status_sequence: z.int().positive(),
    })
    .nullable(),
});
export const jobControlReceipt = z.strictObject({
  control: jobControl,
  state: z.enum([
    "queued",
    "running",
    "completed",
    "failed",
    "cancelled",
    "blocked",
    "uncertain",
  ]),
  attempt_id: reference.nullable(),
  held: z.boolean(),
  cancel_requested: z.boolean(),
  status_sequence: z.int().positive(),
  applied: z.boolean().optional(),
  error: z.object({ code: z.string(), message: z.string() }).nullable(),
});
export type JobControlReceipt = z.infer<typeof jobControlReceipt>;
export type JobControlTarget = z.infer<typeof jobControlTarget>;
export type JobControlAction = z.infer<typeof jobControlAction>;
