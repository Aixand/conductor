import { z } from "zod";

const reference = z.string().min(1).max(256);
export const jobControlAction = z.enum(["hold", "release", "cancel", "resume"]);
export const jobControl = z.strictObject({
  operation_id: reference,
  job_id: reference,
  submission_key: reference,
  action: jobControlAction,
  expected_attempt_id: reference.nullable(),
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
  error: z.object({ code: z.string(), message: z.string() }).nullable(),
});
export type JobControlReceipt = z.infer<typeof jobControlReceipt>;
export type JobControlAction = z.infer<typeof jobControlAction>;
