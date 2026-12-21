import { z } from "zod";
import { WorkflowDefinitionError } from "./contracts.js";

const sequence = z.object({
  kind: z.literal("sequence"),
  steps: z.array(z.unknown()),
});
const step = z.discriminatedUnion("kind", [
  z.object({
    kind: z.literal("operation"),
    operation: z.object({ id: z.string().min(1), version: z.string().min(1) }),
  }),
  z.object({
    kind: z.literal("branch"),
    // biome-ignore lint/suspicious/noThenProperty: IR stores its positive branch in this sequence.
    then: sequence,
    else: sequence.optional(),
  }),
]);
const portable = z.object({ body: sequence });
const template = z.discriminatedUnion("format", [
  z.object({
    format: z.literal("aixand.chat-workflow"),
    version: z.literal(2),
    steps: z.array(z.unknown()).min(1).max(16),
  }),
  z.object({
    format: z.literal("aixand.workflow-graph"),
    version: z.literal(2),
    workflow: portable,
  }),
]);
function invalid(): never {
  throw new WorkflowDefinitionError(
    "definition_invalid",
    "Cannot classify this workflow revision for publication.",
  );
}

/** Count both branch arms. Never include prompts, paths or provider configuration. */
export function publicationEffects(
  document: unknown,
  source: "bundled" | "custom" | "template",
) {
  const facts = {
    schema_version: 1,
    source,
    branches: 0,
    agent_launches: 0,
    agent_actions: 0,
    chats: 0,
    local_checks: 0,
    other: 0,
    protected: false,
  };
  const pending: unknown[] = [];
  if (source === "template") {
    const parsed = template.safeParse(document);
    if (!parsed.success) invalid();
    // Saved templates can also change delivery, access and placement outside the step body.
    facts.protected = true;
    if (parsed.data.format === "aixand.chat-workflow") {
      facts.chats = parsed.data.steps.length;
      return facts;
    }
    pending.push(parsed.data.workflow.body);
  } else {
    const parsed = portable.safeParse(document);
    if (!parsed.success) invalid();
    pending.push(parsed.data.body);
  }
  while (pending.length) {
    const block = sequence.safeParse(pending.pop());
    if (!block.success) invalid();
    for (const raw of block.data.steps) {
      const parsed = step.safeParse(raw);
      if (!parsed.success) invalid();
      const item = parsed.data;
      if (item.kind === "branch") {
        facts.branches++;
        pending.push(item.then);
        if (item.else) pending.push(item.else);
        continue;
      }
      const { id, version } = item.operation;
      if (
        source === "bundled" &&
        id === "verifier.verify" &&
        version === "1.0.0"
      ) {
        facts.local_checks++;
        continue;
      }
      facts.protected = true;
      if (id === "aixand.agents.spawn") facts.agent_launches++;
      else if (id.startsWith("aixand.agent.")) facts.agent_actions++;
      else if (id === "aixand.project.chat") facts.chats++;
      else facts.other++;
    }
  }
  return facts;
}
