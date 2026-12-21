import { z } from "zod";
import type { JournalEntry } from "./journal.js";
import { ConversationError, hash } from "./scope.js";

const digest = z.string().regex(/^sha256:[a-f0-9]{64}$/u);
const name = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u);
const count = z.int().min(0).max(32);
export const launchResources = z
  .strictObject({
    snapshot_digest: digest,
    skills: z
      .array(
        z.union([
          z.strictObject({ name, digest }),
          z.strictObject({
            name,
            digest,
            publisher: name,
            skill_id: name,
            revision: digest,
            store_digest: digest,
          }),
        ]),
      )
      .max(32),
    skill_count: count,
    skill_set_digest: digest,
    instructions: z
      .array(
        z.strictObject({
          publisher: name,
          package: name,
          prompt: name,
          revision: digest,
          store_digest: digest,
        }),
      )
      .max(32),
    instruction_count: count,
    instruction_set_digest: digest,
    instruction_source_digest: digest,
    render_digest: digest.nullable(),
    skipped_count: z.int().min(0).max(65),
  })
  .refine(
    (row) =>
      row.skill_count + row.instruction_count + row.skipped_count > 0 &&
      row.skills.length === row.skill_count &&
      row.instructions.length === row.instruction_count &&
      new Set(row.skills.map((item) => item.name)).size === row.skill_count &&
      (row.instruction_count === 0 || row.render_digest !== null),
  );

export function verifySelection(
  raw: unknown,
  selection: {
    skills?: {
      name: string;
      digest: string;
      publisher?: string;
      skill_id?: string;
      revision?: string;
    }[];
    instructions?: {
      publisher: string;
      package: string;
      prompt: string;
      revision?: string;
      required?: boolean;
    };
  },
) {
  const result = launchResources.safeParse(raw);
  if (!result.success)
    throw new ConversationError(
      "resource_unavailable",
      "The launch owner did not return verified resource evidence.",
    );
  const facts = result.data;
  const expected = selection.instructions;
  const prompt = facts.instructions[0];
  if (
    facts.skill_count !== (selection.skills?.length ?? 0) ||
    selection.skills?.some((item, index) => {
      const skill = facts.skills[index];
      return (
        !skill ||
        item.name !== skill.name ||
        item.digest !== skill.digest ||
        (item.publisher !== undefined &&
          (!("publisher" in skill) ||
            skill.publisher !== item.publisher ||
            skill.skill_id !== item.skill_id ||
            skill.revision !== item.revision))
      );
    }) ||
    facts.instruction_count > 1 ||
    (expected
      ? !prompt
        ? expected.required !== false || facts.skipped_count === 0
        : expected.publisher !== prompt.publisher ||
          expected.package !== prompt.package ||
          expected.prompt !== prompt.prompt ||
          (expected.revision !== undefined &&
            expected.revision !== prompt.revision)
      : Boolean(prompt)) ||
    Boolean(prompt) !== Boolean(facts.render_digest)
  ) {
    throw new ConversationError(
      "resource_changed",
      "The owner resolved a different launch selection.",
    );
  }
  return facts;
}

type RuntimeSelection = {
  provider: string;
  instruction_digest: string;
  skill_digest: string;
};

function resourceBinding(
  authority: string,
  snapshot: string,
  selection: RuntimeSelection,
) {
  return hash([
    "managed-runtime-1",
    authority,
    selection.provider,
    snapshot,
    selection.instruction_digest,
    selection.skill_digest,
  ]);
}

// Retain only a hash of the launch selection. Rebuild it from the live worker
// and the completed start receipt on subsequent turns.
export function launchResourceBinding(
  authority: string,
  provider: string,
  selection: z.infer<typeof launchResources>,
) {
  return resourceBinding(authority, selection.snapshot_digest, {
    provider,
    instruction_digest: selection.render_digest ?? `sha256:${hash(null)}`,
    skill_digest: `sha256:${hash(selection.skills.map(({ name, digest }) => [name, digest]))}`,
  });
}

export function verifiedLaunchSnapshot(
  origin:
    | Pick<JournalEntry, "launch" | "resourceSnapshotRef" | "policyDecisionId">
    | undefined,
  authority: string | undefined,
  runtime: RuntimeSelection,
  chat?: Record<string, unknown>,
) {
  const launch = origin?.launch;
  if (!origin || !launch?.runtimeResourceBinding) return undefined;
  if (
    !authority ||
    (chat &&
      (chat.source !==
        (launch.pairedResourceDevice
          ? "suite_chat_paired"
          : launch.capturedResourceKind
            ? "suite_chat_tool"
            : "suite_chat") ||
        (launch.pairedResourceDevice &&
          launch.pairedResourceDevice !==
            hash({ id: chat.device_id, instance: chat.device_instance_id })) ||
        chat.provider !== launch.provider ||
        chat.environment_id !== launch.environmentId ||
        chat.working_directory !== hash(launch.cwd))) ||
    !origin.policyDecisionId ||
    !origin.resourceSnapshotRef ||
    launch.runtimeResourceBinding !==
      resourceBinding(authority, origin.resourceSnapshotRef, runtime)
  )
    throw new ConversationError(
      "resource_changed",
      "Restore the reviewed launch authority, managed instructions and skills.",
    );
  return origin.resourceSnapshotRef;
}
