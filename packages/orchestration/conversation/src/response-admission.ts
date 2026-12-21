import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationError } from "./scope.js";

const pendingResponse = z.strictObject({
  request_id: id,
  request_kind: id,
  cancel_unanswered_seconds: z.int().min(1).max(604800).optional(),
  permission_decision: z
    .enum(["accept", "acceptForSession", "decline", "cancel", "other"])
    .optional(),
  command_processes: z
    .union([
      z.strictObject({ state: z.enum(["not_command", "unavailable"]) }),
      z
        .strictObject({
          state: z.literal("verified"),
          running: z.int().min(0).max(2000),
          revision: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
          tree: z
            .strictObject({
              threads: z.int().min(1).max(201),
              running: z.int().min(0).max(2000),
              revision: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
            })
            .optional(),
        })
        .refine(
          ({ running, tree }) =>
            !tree ||
            (tree.running >= running &&
              (tree.threads > 1 || tree.running === running)),
        ),
    ])
    .optional(),
  request_revision: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
  request_created_at_ms: z.int().positive().max(253_401_695_999_999),
  agent_id: id.optional(),
  agent_lineage_digest: z
    .string()
    .regex(/^sha256:[0-9a-f]{64}$/u)
    .optional(),
  proof: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
});
const responseProof = z.discriminatedUnion("effect", [
  pendingResponse.extend({ effect: z.literal("answer") }),
  pendingResponse.extend({
    effect: z.enum(["model_compaction", "decline_model_compaction"]),
    previous_model: id.nullable(),
    target_model: id,
    setting_operation_id: id,
  }),
]);

export function verifiedResponse(
  raw: unknown,
  requestId: string,
  enforcing: boolean,
) {
  const proof = responseProof.parse(raw);
  if (
    proof.request_id !== requestId ||
    (proof.request_kind === "permission") !==
      Boolean(proof.permission_decision) ||
    (proof.command_processes &&
      (proof.effect !== "answer" ||
        proof.request_kind !== "permission" ||
        proof.permission_decision === "decline" ||
        proof.permission_decision === "cancel")) ||
    Boolean(proof.agent_id) !== Boolean(proof.agent_lineage_digest) ||
    (proof.agent_id &&
      (proof.effect !== "answer" || proof.request_kind !== "user_input"))
  )
    throw new ConversationError(
      "conflict",
      "The worker returned inconsistent pending request evidence.",
    );
  const age = process.env.CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS;
  if (age === undefined && proof.cancel_unanswered_seconds === undefined)
    return proof;
  if (
    !enforcing ||
    (age !== undefined &&
      (!/^[1-9][0-9]{0,5}$/u.test(age) || Number(age) > 604800))
  )
    throw new ConversationError(
      "policy_unavailable",
      "A response deadline needs enforcing Sentinel and 1 to 604800 seconds.",
    );
  const seconds = Math.min(
    Number(age ?? 604800),
    proof.cancel_unanswered_seconds ?? 604800,
  );
  return {
    ...proof,
    response_timeout_seconds: seconds,
    wait_expires_at: proof.request_created_at_ms + 1000 * seconds,
  };
}

export function responseContext(evidence: ReturnType<typeof verifiedResponse>) {
  const { proof, effect, ...context } = evidence;
  return { ...context, response_effect: effect, response_proof: proof };
}

export function configuredRequestWait(enforcing: boolean) {
  const value = process.env.CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS;
  if (value === undefined) return undefined;
  if (!enforcing || !/^[1-9][0-9]{0,5}$/u.test(value) || Number(value) > 604800)
    throw new ConversationError(
      "policy_unavailable",
      "Cancelling unanswered turns requires enforcing Sentinel and 1 to 604800 seconds.",
    );
  return Number(value);
}

export function admittedRequestWait(
  seconds: number | undefined,
  decisionId: string | undefined,
) {
  if (seconds === undefined) return undefined;
  if (!decisionId)
    throw new ConversationError(
      "policy_unavailable",
      "The waiting turn requires an admission decision.",
    );
  return { seconds, decision_id: decisionId };
}
