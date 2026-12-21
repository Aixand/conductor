import {
  type ConversationOwner,
  ManagerHostError,
} from "@conductor/manager-suite";
import { z } from "zod";
import { ConversationError } from "./scope.js";

const digest = z.string().regex(/^sha256:[0-9a-f]{64}$/u);
const runtimeFields = {
  permission_digest: digest,
  mode_digest: digest,
  instruction_digest: digest,
  source_count: z.int().nonnegative(),
  source_digest: digest,
  skill_digest: digest,
};
const runtimeCapabilities = z.discriminatedUnion("provider", [
  z.strictObject({
    ...runtimeFields,
    provider: z.literal("codex"),
    permissions: z.enum([
      "read-only",
      "workspace-write",
      "workspace-auto",
      "full-access",
      "custom",
    ]),
    instruction_delivery: z.enum(["none", "thread_accepted"]),
    skill_count: z.int().nonnegative(),
  }),
  z.strictObject({
    ...runtimeFields,
    provider: z.literal("opencode"),
    permissions: z.enum(["native", "ask", "allow", "deny"]),
    instruction_delivery: z.enum(["none", "entry_readback"]),
    skill_count: z.literal(0),
  }),
]);
export const mcpTurnInventory = z
  .strictObject({
    digest,
    runtime_capabilities: runtimeCapabilities.optional(),
    capabilities: z
      .strictObject({
        connected: z.int().nonnegative(),
        required: z.int().nonnegative(),
        missing: z.int().nonnegative(),
        exposure_digest: digest,
        definition_digest: digest,
      })
      .optional(),
    servers: z.int().nonnegative(),
    tools: z.int().nonnegative(),
  })
  .refine((item) => !item.runtime_capabilities || !!item.capabilities)
  .refine(
    ({ servers, tools, capabilities: live }) =>
      !live ||
      (live.connected <= servers &&
        live.missing <= live.required &&
        live.required - live.missing <= live.connected &&
        (live.connected > 0 || tools === 0)),
  );
export async function observeMcpToolInventory(
  owner: ConversationOwner,
  conversationId: string,
) {
  try {
    return mcpTurnInventory.parse(
      await owner.inspectConversationMcpTurnInventory?.(conversationId),
    );
  } catch (error) {
    if (error instanceof ManagerHostError && error.code === "not_found")
      throw error;
    throw new ConversationError(
      "mcp_inventory_unavailable",
      "The owner could not verify the live native MCP tool inventory.",
    );
  }
}

export function mcpInventoryContext(
  inventory: z.infer<typeof mcpTurnInventory>,
) {
  return {
    mcp_inventory_digest: inventory.digest,
    mcp_inventory_servers: inventory.servers,
    mcp_inventory_tools: inventory.tools,
    ...(inventory.capabilities && { mcp_capabilities: inventory.capabilities }),
    ...(inventory.runtime_capabilities && {
      runtime_capabilities: inventory.runtime_capabilities,
    }),
  };
}
