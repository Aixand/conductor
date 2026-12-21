import type { JournalEntry } from "@conductor/conversation/journal";
import {
  launchResourceBinding,
  launchResources,
} from "@conductor/conversation/launch-resources";
import { ConversationError, hash } from "@conductor/conversation/scope";
import { type DelegationOwner, ManagerHost } from "@conductor/manager-suite";
import { z } from "zod";
import type { AssignmentIntent } from "./contracts.js";

const observed = z.strictObject({
  parent: launchResources,
  selected: launchResources,
});

export async function inheritedResources(
  owner: DelegationOwner,
  authority: string | undefined,
  intent: AssignmentIntent,
  parentId: string | null,
  origin: JournalEntry | undefined,
  predecessor: JournalEntry | undefined,
  permissionMode: AssignmentIntent["permissionMode"],
) {
  const request = intent.inheritResources;
  if (!request) {
    if (intent.allowResourceDelegation)
      throw new ConversationError(
        "validation",
        "Select the inherited resources before allowing further delegation.",
      );
    return undefined;
  }
  const grant = origin?.launch;
  const snapshot =
    grant?.inheritedResources?.snapshot ?? origin?.resourceSnapshotRef;
  const instructions = request.instructions ?? false;
  const skills = request.skills ?? [];
  const ceiling = predecessor?.launch?.inheritedResources;
  if (
    !authority ||
    !(owner instanceof ManagerHost) ||
    !parentId ||
    !origin?.policyDecisionId ||
    !grant?.allowResourceDelegation ||
    !grant.runtimeResourceBinding ||
    !snapshot ||
    grant.provider !== "codex" ||
    intent.provider !== grant.provider ||
    grant.environmentId !== intent.environmentId ||
    grant.cwd !== intent.cwd ||
    !grant.permissionMode ||
    !permissionMode ||
    (permissionMode !== grant.permissionMode &&
      permissionMode !== "read-only") ||
    (predecessor &&
      (!ceiling ||
        !predecessor.policyDecisionId ||
        (permissionMode !== predecessor.launch?.permissionMode &&
          permissionMode !== "read-only") ||
        (instructions && !ceiling.instructions) ||
        skills.some((name) => !ceiling.skills.includes(name)) ||
        (intent.allowResourceDelegation &&
          !predecessor.launch?.allowResourceDelegation)))
  )
    throw new ConversationError(
      "authority_changed",
      "Use a delegable parent grant and stay within its workspace, access and resource selection.",
    );
  const selection = { parent: parentId, snapshot, instructions, skills };
  const result = observed.safeParse(
    await owner.inspectConversationInheritance({
      provider: intent.provider,
      environment_id: intent.environmentId,
      cwd: intent.cwd,
      inherited_resources: selection,
    }),
  );
  if (!result.success)
    throw new ConversationError(
      "resource_unavailable",
      "The parent owner returned incomplete resource evidence.",
    );
  const { parent, selected } = result.data;
  const allowed = parent.skills.filter((item) => skills.includes(item.name));
  if (
    parent.snapshot_digest !== snapshot ||
    launchResourceBinding(authority, intent.provider, parent) !==
      grant.runtimeResourceBinding ||
    selected.skipped_count ||
    hash(allowed) !== hash(selected.skills) ||
    hash(selected.skills.map((item) => item.name)) !== hash(skills) ||
    selected.instruction_count !== Number(instructions) ||
    selected.render_digest !== (instructions ? parent.render_digest : null) ||
    (instructions &&
      parent.instruction_set_digest !== selected.instruction_set_digest)
  )
    throw new ConversationError(
      "resource_changed",
      "The owner could not reproduce the approved parent selection.",
    );
  return {
    handoff: { ...selection, selected: selected.snapshot_digest },
    launch: {
      runtimeResourceBinding: launchResourceBinding(
        authority,
        intent.provider,
        selected,
      ),
      inheritedResources: {
        snapshot: selected.snapshot_digest,
        instructions,
        skills,
      },
      ...(intent.allowResourceDelegation && { allowResourceDelegation: true }),
    },
    context: {
      managed_resources: selected,
      resource_inheritance: {
        parent_decision_id: origin.policyDecisionId,
        parent_snapshot: snapshot,
      },
      ...(intent.allowResourceDelegation && {
        allow_resource_delegation: true,
      }),
    },
  };
}
