import { z } from "zod";

export const id = z.string().min(1).max(256);
export const provider = z.enum(["codex", "opencode"]);
const path = z.string().min(1).max(4096);
const text = z.string().min(1).max(32_000);
const object = z.record(z.string(), z.json());

const managedResource = z.strictObject({
  store: path,
  publisher: id,
  revision: z.string().min(1).max(256).optional(),
  required: z.boolean().optional(),
});
export const resourceWarning = z.object({
  kind: z.enum(["instructions", "mcp"]),
  publisher: id,
  package: id.optional(),
  prompt: id.optional(),
  server: id.optional(),
  skipped: id,
});
export type ResourceWarning = z.infer<typeof resourceWarning>;
const resources = z.strictObject({
  instructions: managedResource
    .extend({ package: id, prompt: id, inputs: object.optional() })
    .optional(),
  mcp: z
    .array(managedResource.extend({ server: id }))
    .max(32)
    .optional(),
  skills: z
    .array(
      z.strictObject({
        name: id,
        export: path,
        digest: z.string().regex(/^sha256:[a-f0-9]{64}$/),
        manifest: object,
      }),
    )
    .max(32)
    .optional(),
});

const conversationTarget = z.strictObject({
  operationId: id,
  conversationId: id,
});

export const startConversationSchema = z.strictObject({
  operationId: id,
  provider,
  environmentId: id,
  cwd: path,
  title: id.optional(),
  model: id.optional(),
  resources: resources.optional(),
});
export const sendConversationSchema = conversationTarget.extend({ text });
export const conversationControls = {
  resume: conversationTarget,
  fork: conversationTarget,
  close: conversationTarget,
  interrupt: conversationTarget.extend({ turnId: id }),
  steer: conversationTarget.extend({ turnId: id, text }),
  queue: conversationTarget.extend({
    turnId: id,
    text,
    mode: z.enum(["after_turn", "next_tool_completion"]),
  }),
  answer: conversationTarget.extend({ requestId: id, response: object }),
};
export const controlSchema = z.discriminatedUnion("action", [
  conversationControls.resume.extend({ action: z.literal("resume") }),
  conversationControls.fork.extend({ action: z.literal("fork") }),
  conversationControls.close.extend({ action: z.literal("close") }),
  conversationControls.interrupt.extend({ action: z.literal("interrupt") }),
  conversationControls.steer.extend({ action: z.literal("steer") }),
  conversationControls.queue.extend({ action: z.literal("queue") }),
  conversationControls.answer.extend({ action: z.literal("answer") }),
]);

export const startNativeSchema = z.strictObject({
  operationId: id,
  provider: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/),
  environmentId: id,
  profile: id,
  cwd: path,
  model: id.optional(),
  args: z.array(z.string().max(4096)).max(128).optional(),
});

export const nativeStopSchema = z.strictObject({
  operationId: id,
  executionId: id,
});
export const batchSchema = z.strictObject({
  operationId: id,
  concurrency: z.number().int().min(1).max(8).default(2),
  launches: z
    .array(
      z.discriminatedUnion("mode", [
        startConversationSchema
          .omit({ operationId: true })
          .extend({ mode: z.literal("conversation") }),
        startNativeSchema
          .omit({ operationId: true })
          .extend({ mode: z.literal("native") }),
      ]),
    )
    .min(1)
    .max(32),
});
