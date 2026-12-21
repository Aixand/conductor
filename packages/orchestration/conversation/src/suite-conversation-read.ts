import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationError, hash } from "./scope.js";
import {
  authorizeRead,
  capturedRead,
  isCompanionDirectory,
  resolveReadDirectory,
} from "./suite-read-policy.js";

const actions = {
  inspect_conversation: "inspect",
  inspect_conversation_background: "inspect_background",
  inspect_conversation_mcp_readiness: "inspect_mcp_readiness",
  get_conversation_capabilities: "capabilities",
  get_conversation_settings: "read_settings",
  list_conversation_commands: "list_commands",
  read_conversation_background_agent: "read_background_agent",
  read_conversation_background_process: "read_background_process",
  read_conversation_events: "read_events",
  read_conversation_history: "read_history",
  get_conversation_result: "read_result",
  inspect_conversation_queue: "inspect_queue",
  inspect_conversation_delivery: "inspect_delivery",
} as const;
const cursor = z.int().nonnegative();
const selector = id.regex(/^[a-zA-Z0-9][a-zA-Z0-9_.:-]*$/u);
const query = z.discriminatedUnion("tool", [
  z.strictObject({
    tool: z.enum([
      "inspect_conversation",
      "inspect_conversation_background",
      "inspect_conversation_mcp_readiness",
      "get_conversation_capabilities",
      "get_conversation_settings",
      "list_conversation_commands",
    ]),
  }),
  z.strictObject({
    tool: z.literal("read_conversation_background_agent"),
    agent_id: selector,
  }),
  z.strictObject({
    tool: z.literal("read_conversation_background_process"),
    process_id: selector,
  }),
  z.strictObject({
    tool: z.literal("read_conversation_events"),
    after_sequence: cursor,
  }),
  z.strictObject({
    tool: z.literal("read_conversation_history"),
    cursor,
    limit: z.int().min(1).max(500),
    include_transcript: z.boolean(),
    supervision_events: z.boolean(),
  }),
  z.strictObject({
    tool: z.literal("get_conversation_result"),
    turn_id: selector,
  }),
  z.strictObject({
    tool: z.literal("inspect_conversation_queue"),
    recorded: z.boolean(),
  }),
  z.strictObject({
    tool: z.literal("inspect_conversation_delivery"),
    queue_id: selector,
  }),
]);
const base = capturedRead.extend({
  source: z.enum(["suite_chat", "suite_chat_paired"]).optional(),
  device: z.strictObject({ id: z.uuid(), instance: z.uuid() }).optional(),
  relationship: z.enum(["self", "owned", "other_chat"]),
  readerProjectId: id.nullable(),
  readerCwd: z.string().min(1).max(4096),
  query,
});
const request = z.discriminatedUnion("phase", [
  base.extend({ phase: z.enum(["share", "transcript"]) }),
  base.extend({
    phase: z.literal("release"),
    responseMac: z.string().regex(/^[0-9a-f]{64}$/u),
    responseBytes: z.int().min(1).max(262144),
    providerTranscript: z.boolean(),
  }),
]);

export async function authorizeSuiteConversationRead(raw: unknown) {
  const { review, ...input } = request.parse(raw);
  const { phase, query, relationship } = input;
  const paired = input.source === "suite_chat_paired";
  // Connect resolves its own path against the receiver's project roots.
  // A companion may use a different operating system than this server.
  if (
    paired !== Boolean(input.device) ||
    (paired &&
      (!isCompanionDirectory(input.cwd) ||
        !["codex", "opencode"].includes(input.provider)))
  )
    throw new ConversationError(
      "workspace_scope",
      "Select the saved companion and its workspace.",
    );
  const [reader, target] = paired
    ? [input.readerCwd, input.cwd]
    : await Promise.all([
        resolveReadDirectory(input.readerCwd),
        resolveReadDirectory(input.cwd),
      ]);
  const shared =
    relationship === "other_chat" ||
    reader !== target ||
    input.readerProjectId !== input.projectId;
  const history = query.tool === "read_conversation_history";
  if (
    (input.source &&
      (relationship !== "self" ||
        phase !== "release" ||
        ![
          "inspect_conversation_background",
          "read_conversation_background_agent",
          "read_conversation_background_process",
        ].includes(query.tool))) ||
    (relationship === "self") !== (input.parent === input.executionId) ||
    (relationship === "self" && shared) ||
    (phase === "share" && !shared) ||
    ((phase === "transcript" ||
      (phase === "release" && input.providerTranscript)) &&
      (!history || !query.include_transcript || query.supervision_events))
  ) {
    throw new ConversationError(
      "validation",
      "The conversation read does not match the requested scope.",
    );
  }
  const action =
    history && query.supervision_events
      ? "read_supervision_history"
      : actions[query.tool];
  const operation =
    phase === "share"
      ? "share_read"
      : phase === "transcript"
        ? "read_native_transcript"
        : action;
  return authorizeRead(input, review, {
    operation: `conversation.${operation}`,
    operationKey: `suite-view:${phase}:${input.operationId}`,
    target: input.executionId,
    scope: hash(`suite-chat:${input.scope}`),
    route: `suite-embedded:${input.owner}`,
    intentDigest: hash(input),
    context: {
      source: input.source ?? "suite_chat_tool",
      execution_mode: "conversation",
      read_phase: phase,
      ...(input.device && {
        device_id: input.device.id,
        device_instance_id: input.device.instance,
      }),
      read_action: action,
      parent_conversation_id: input.parent,
      reader_project_id: input.readerProjectId,
      target_project_id: input.projectId,
      reader_workspace: hash(reader),
      target_workspace: hash(target),
      relationship,
      shared,
      provider: input.provider,
      environment_id: input.environmentId,
      conversation_reference_digest: input.referenceDigest,
      tool_fingerprint: input.toolFingerprint,
      ...query,
      ...(phase === "transcript" && { view: "provider" }),
      ...(phase === "release" && {
        provider_transcript: input.providerTranscript,
        response_mac: input.responseMac,
        response_bytes: input.responseBytes,
      }),
    },
  });
}
