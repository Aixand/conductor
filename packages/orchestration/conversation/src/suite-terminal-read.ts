import type { GovernedOperation } from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationJournal } from "./journal.js";
import { ConversationError, hash } from "./scope.js";
import {
  authorizeRead,
  capturedRead,
  resolveReadDirectory,
} from "./suite-read-policy.js";
import {
  terminalParentGrant,
  verifyTerminalParent,
} from "./suite-terminal-parent.js";

const digest = z.string().regex(/^[a-f0-9]{64}$/u);
const cursor = z.int().nonnegative();
const read = capturedRead.extend({
  terminalParent: terminalParentGrant.extend({ operationId: id }).optional(),
  responseMac: digest,
  responseBytes: z.int().min(1).max(262144),
  query: z.discriminatedUnion("tool", [
    z.strictObject({ tool: z.literal("inspect_terminal_execution") }),
    z.strictObject({
      tool: z.literal("read_terminal_output"),
      fromOffset: cursor,
      maxBytes: z.int().min(1).max(65536),
      outputBytes: cursor,
      availableFrom: cursor.nullable(),
    }),
  ]),
});

/** A read decision releases only the sealed response held by the requesting Suite host. */
export async function authorizeSuiteTerminalRead(raw: unknown) {
  const { review, ...input } = read.parse(raw);
  const query = input.query;
  const output = query.tool === "read_terminal_output";
  if (
    output &&
    (query.outputBytes > query.maxBytes ||
      query.outputBytes > input.responseBytes ||
      (query.availableFrom !== null &&
        (query.outputBytes !== 0 || query.availableFrom <= query.fromOffset)))
  ) {
    throw new ConversationError(
      "validation",
      "The terminal page does not match its requested range.",
    );
  }
  const cwd = await resolveReadDirectory(input.cwd);
  let permission = {};
  if (input.terminalParent) {
    const state = process.env.CONDUCTOR_STATE_DIR;
    if (!state)
      throw new ConversationError(
        "policy_unavailable",
        "Restore the original Chat journal for terminal reads.",
      );
    const journal = new ConversationJournal(state);
    try {
      permission = verifyTerminalParent(journal, input.terminalParent, {
        operationId: input.terminalParent.operationId,
        parent: input.parent,
        routeId: `suite-embedded:${input.owner}`,
        scope: input.scope,
        provider: input.provider,
        environmentId: input.environmentId,
        cwd,
      });
    } finally {
      journal.close();
    }
  }
  const operation: GovernedOperation = {
    operation: output
      ? "conversation.read_native_output"
      : "conversation.inspect_native",
    operationKey: `suite-read:${input.operationId}`,
    target: input.executionId,
    route: `suite-embedded:${input.owner}`,
    scope: hash(`suite-chat:${input.scope}`),
    intentDigest: hash(input),
    context: {
      ...permission,
      source: "suite_chat_tool",
      execution_mode: "terminal",
      permission_mode: "full-access",
      parent_conversation_id: input.parent,
      provider: input.provider,
      environment_id: input.environmentId,
      project_id: input.projectId,
      working_directory: hash(cwd),
      tool: query.tool,
      tool_fingerprint: input.toolFingerprint,
      terminal_reference_digest: input.referenceDigest,
      response_mac: input.responseMac,
      response_bytes: input.responseBytes,
      ...(output && {
        from_offset: query.fromOffset,
        max_bytes: query.maxBytes,
        output_bytes: query.outputBytes,
        available_from: query.availableFrom,
        gap: query.availableFrom !== null,
      }),
    },
  };
  return authorizeRead(input, review, operation);
}
