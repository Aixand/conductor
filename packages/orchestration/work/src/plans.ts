import { randomUUID } from "node:crypto";
import {
  type WorkContext,
  workContextSchema,
} from "@conductor/manager-suite/work-manager";
import { canonicalDigest } from "@conductor/operations";
import { assignmentRoles, catalog, toolSelection } from "./agent-tools.js";
import { WorkError } from "./contracts.js";
import type {
  CoordinatorOptions,
  PlanItem,
  PlanMember,
  PlanRequest,
  WorkRunPlan,
} from "./plan-contracts.js";
import { conflict } from "./run-store.js";
import { withinScope } from "./supervision-commands.js";

export type RepositoryPin = {
  repositoryId: string;
  targetRef: string;
  baseCommit: string;
  repositoryDigest: string;
};

function invalid(message: string): never {
  throw new WorkError("invalid", message);
}

export function planDigest(plan: WorkRunPlan) {
  const {
    planDigest: _,
    state: _state,
    decisionId: _decision,
    ...material
  } = plan;
  return canonicalDigest(["conductor.work-plan/v1", material]);
}

export async function scopedItems(options: CoordinatorOptions) {
  const items = new Map<string, PlanItem>();
  const seen = new Set<string>();
  let cursor: string | undefined;
  do {
    const page = await options.query({ cursor, limit: 100 });
    for (const entry of page.items) {
      if (items.has(entry.workItemId))
        conflict("The project changed during pagination.");
      items.set(entry.workItemId, entry);
    }
    cursor = page.nextCursor ?? undefined;
    if (
      cursor &&
      (!page.items.length || seen.has(cursor) || items.size > 50_000)
    )
      invalid(
        "Project expansion is incomplete. Select a smaller project or refresh.",
      );
    if (cursor) seen.add(cursor);
  } while (cursor);
  return items;
}

/** Scope is granted by the owner query, never by user-supplied tree or collection IDs. */
export function selection(
  source: PlanRequest["source"],
  items: Map<string, PlanItem>,
  rootId: string,
) {
  const selected = new Set(source.workItemIds ?? []);
  const excluded: WorkRunPlan["excluded"] = [];
  if (source.kind === "task" && selected.size !== 1)
    invalid("Choose exactly one task.");
  if (["selection", "backlog"].includes(source.kind) && !selected.size)
    invalid("Select at least one work item.");
  const children = new Map<string, string[]>();
  for (const item of items.values()) {
    if (!item.parentId) continue;
    const list = children.get(item.parentId) ?? [];
    list.push(item.workItemId);
    children.set(item.parentId, list);
  }
  if (
    source.kind === "project" ||
    source.kind === "parent" ||
    source.kind === "milestone"
  ) {
    if (selected.size)
      invalid("Use either a hierarchy or an explicit selection.");
    if (source.kind === "milestone" && source.collectionId) {
      for (const item of items.values())
        if (item.collectionIds?.includes(source.collectionId))
          selected.add(item.workItemId);
    } else {
      const id = source.kind === "project" ? rootId : source.rootId;
      if (!id || (id !== rootId && !items.has(id)))
        invalid("The selected root is unavailable.");
      const pending = [id],
        visited = new Set<string>();
      while (pending.length) {
        const current = pending.pop();
        if (!current) break;
        if (visited.has(current)) invalid("The hierarchy contains a cycle.");
        visited.add(current);
        const branch = children.get(current) ?? [];
        if (
          (current === id && source.includeParent) ||
          (!branch.length && current !== id)
        )
          selected.add(current);
        else if (current !== id)
          excluded.push({ workItemId: current, reason: "parent_summary" });
        pending.push(...branch);
      }
    }
  }
  if (source.kind === "recurring" && !selected.size) {
    for (const item of items.values())
      if (item.origin === "recurrence" || item.origin === "recurring")
        selected.add(item.workItemId);
  }
  const rows: PlanItem[] = [];
  for (const id of selected) {
    const item = items.get(id);
    if (!item) {
      excluded.push({ reason: "unavailable" });
      continue;
    }
    let reason: string | undefined;
    if (
      item.origin === "discovered" &&
      !source.workItemIds?.includes(item.workItemId)
    )
      reason = "discovery_selection_required";
    else if (item.restrictedPrerequisites) reason = "restricted_dependency";
    else if (
      source.kind === "recurring" &&
      item.origin !== "recurrence" &&
      item.origin !== "recurring"
    )
      reason = "not_recurring";
    else if (item.statusCategory && item.statusCategory !== "pending")
      reason = item.statusCategory;
    else if (item.disposition !== "selected")
      reason =
        source.kind === "backlog" ? "selection_required" : "not_selected";
    else if (item.maturity && item.maturity !== "prepared")
      reason = "preparation_required";
    if (reason) excluded.push({ workItemId: id, reason });
    else rows.push(item);
  }
  return { rows, excluded };
}

export function contextDigest(context: WorkContext) {
  // Eligibility is live. New readiness alone never changes the approved definition.
  const {
    readiness: _readiness,
    actionable: _actionable,
    ancestors,
    prerequisites,
    ...material
  } = context;
  return canonicalDigest([
    material,
    prerequisites
      .map(({ relationshipId, workItemId }) => [relationshipId, workItemId])
      .sort(([a], [b]) => (a ?? "").localeCompare(b ?? "")),
    ancestors?.map(({ workItemId, definitionRevision }) => ({
      workItemId,
      definitionRevision,
    })) ?? [],
  ]);
}

export function ordered<
  T extends Pick<PlanMember, "workItemId" | "prerequisites" | "priority">,
>(members: T[]): T[] {
  const selected = new Map(members.map((m) => [m.workItemId, m]));
  const pending = new Set<string>(),
    done = new Set<string>(),
    ordered: T[] = [];
  const visit = (member: T) => {
    if (pending.has(member.workItemId))
      invalid("The dependency graph contains a cycle.");
    if (done.has(member.workItemId)) return;
    pending.add(member.workItemId);
    for (const id of member.prerequisites) {
      const prerequisite = selected.get(id);
      if (prerequisite) visit(prerequisite);
    }
    pending.delete(member.workItemId);
    done.add(member.workItemId);
    ordered.push(member);
  };
  for (const member of [...members].sort(
    (a, b) =>
      b.priority - a.priority || a.workItemId.localeCompare(b.workItemId),
  ))
    visit(member);
  return ordered;
}

export async function capture(options: CoordinatorOptions, item: PlanItem) {
  const context = workContextSchema.parse(
    await options.owner.capture(item.workItemId),
  );
  if (
    context.workspaceId !== options.binding.workspaceId ||
    context.actorId !== options.owner.actorId ||
    context.workItemId !== item.workItemId ||
    context.version !== item.version
  )
    conflict("The work version or actor changed during capture.");
  if (
    context.workItemId !== options.binding.rootWorkItemId &&
    !context.ancestors?.some(
      (parent) => parent.workItemId === options.binding.rootWorkItemId,
    )
  )
    conflict("This work is no longer part of the bound project.");
  return context;
}

export function grantedDefinition(
  ctx: WorkContext,
  exclusions: string[],
  references: string[],
): NonNullable<PlanMember["definition"]> {
  return {
    title: ctx.title,
    version: ctx.version,
    definitionRevision: ctx.definitionRevision,
    description: ctx.description,
    intent: ctx.intent,
    expectedOutcome: ctx.expectedOutcome,
    criteria: ctx.criteria,
    prerequisites: ctx.prerequisites.map((p) => p.workItemId),
    references: ctx.references
      .map((r) => r.uri)
      .filter((uri) => references.includes(uri)),
    exclusions,
  };
}
export async function preview(
  options: CoordinatorOptions,
  request: PlanRequest,
  repositoryPin: () => Promise<RepositoryPin>,
  omit = new Set<string>(),
) {
  const { owner, binding, principal, targets } = options;
  const { operationKey: _key, runPlanId, planRevision, ...input } = request;
  const items = await scopedItems(options);
  const { rows, excluded } = selection(
    input.source,
    items,
    binding.rootWorkItemId,
  );
  const diagnostics = new Set<string>();
  const members: PlanMember[] = [];
  if (excluded.some((x) => x.reason === "unavailable"))
    diagnostics.add("Refresh the selected items before approving.");
  if (
    request.schedule &&
    (!request.schedule.maxCostMicros ||
      !request.schedule.maxTokens ||
      !request.limits.maxTokens ||
      !request.limits.maxCostMicros)
  )
    diagnostics.add(
      "Set cumulative and batch token and cost limits for continuous work.",
    );
  if (
    !options.budget &&
    (request.schedule ||
      request.limits.maxMemberTokens ||
      request.limits.maxMemberCostMicros ||
      request.limits.maxTokens ||
      request.limits.maxCostMicros)
  )
    diagnostics.add(
      "A metered execution owner is required for the selected limits.",
    );
  const supervisor = input.supervisorId
    ? targets[input.supervisorId]
    : undefined;
  if (input.mode === "supervised" && supervisor?.target.kind !== "supervisor")
    diagnostics.add("Select an enrolled run supervisor.");
  const eligible = rows.filter((row) => !omit.has(row.workItemId));
  if (eligible.length > input.limits.maxItems && !input.schedule)
    invalid("The selected work exceeds the item limit. Narrow the selection.");
  const defaultId =
    input.targetId ??
    (Object.keys(targets).length === 1 ? Object.keys(targets)[0] : undefined);
  let pin: RepositoryPin | undefined;
  for (const row of eligible
    .sort(
      (a, b) =>
        b.priorityRank - a.priorityRank ||
        a.workItemId.localeCompare(b.workItemId),
    )
    .slice(
      0,
      Math.min(input.limits.maxItems, input.schedule?.maxItems ?? Infinity),
    )) {
    const workItemId = row.workItemId;
    const targetId = input.targetIds?.[workItemId] ?? defaultId;
    const profile =
      targetId && Object.hasOwn(targets, targetId)
        ? targets[targetId]
        : undefined;
    if (!profile || !targetId) {
      excluded.push({ workItemId, reason: "target_required" });
      diagnostics.add("Choose an enrolled execution profile.");
      continue;
    }
    const { target } = profile;
    const assignment =
      target.kind === "workflow"
        ? undefined
        : row.assignments.find(
            (a) =>
              a.active &&
              assignmentRoles(profile).includes(a.role) &&
              a.actorId === target.actorId,
          );
    const ctx = await capture(options, row);
    const prerequisites = ctx.prerequisites.map((p) => p.workItemId);
    if (prerequisites.some((id) => !items.has(id))) {
      excluded.push({ workItemId, reason: "restricted_dependency" });
      continue;
    }
    const waitReason =
      target.kind !== "workflow" && !assignment
        ? "assignment_required"
        : ctx.readiness.explicitBlockers
          ? "blocked"
          : ctx.readiness.unsatisfied
            ? "dependency"
            : row.plannedStartAt && Date.parse(row.plannedStartAt) > Date.now()
              ? "planned_start"
              : !ctx.actionable
                ? "not_actionable"
                : undefined;
    if (waitReason === "assignment_required")
      diagnostics.add("Assign the selected target before approval.");
    const tools = toolSelection(profile);
    if (
      profile.requiredTools?.some((tool) =>
        tools.missingTools.includes(tool),
      ) ||
      (!!tools.names.length && !options.onAttempt)
    )
      diagnostics.add("A required tool is unavailable for this provider.");
    if (!ctx.criteria.length && (profile.code || request.mode !== "manual"))
      diagnostics.add(
        "Specify acceptance criteria before automatic development.",
      );
    if (profile.worker && target.kind !== "agent")
      diagnostics.add("Worker enrollment requires a delegated agent target.");
    if (
      profile.worker &&
      target.kind === "agent" &&
      target.launch.permissionMode === "full-access"
    )
      diagnostics.add(
        "Enrolled Work tools require an isolated provider without full access.",
      );
    if (
      profile.code &&
      target.kind === "agent" &&
      (target.launch.provider !== "codex" ||
        !["workspace-auto", "workspace-write"].includes(
          target.launch.permissionMode ?? "",
        ) ||
        target.launch.cwd !== ".")
    )
      diagnostics.add(
        "Code agents require a workspace-restricted writer at the leased checkout root.",
      );
    if (profile.code && target.kind === "supervisor")
      diagnostics.add(
        "Use an isolated development target and a separate supervising monitor.",
      );
    if (profile.code) {
      if (
        !options.repository ||
        options.repository.repositoryId !== binding.repositoryId ||
        !profile.allowedPaths?.length ||
        !options.repository.runtimeIsolation
      )
        diagnostics.add(
          "Configure a matching repository, allowed paths and isolated runtime.",
        );
      else {
        pin ??= await repositoryPin();
        if (
          profile.testProfiles?.some(
            (id) => !Object.hasOwn(options.repository?.profiles ?? {}, id),
          )
        )
          diagnostics.add("A required test profile is unavailable.");
        if (target.kind === "workflow" && !profile.workflowWorkspaceInput)
          diagnostics.add("The selected workflow needs a checkout input.");
        if (profile.integration && !profile.testProfiles?.length)
          diagnostics.add(
            "Local integration requires an enrolled verification profile.",
          );
      }
    }
    members.push({
      workItemId,
      title: ctx.title,
      version: ctx.version,
      definitionRevision: ctx.definitionRevision,
      priority: row.priorityRank,
      origin: row.origin,
      targetId,
      targetKind: target.kind,
      targetDigest: canonicalDigest(profile),
      assignmentId: assignment?.id,
      assignmentVersion: assignment?.version,
      actorId: assignment?.actorId,
      prerequisites,
      definition: grantedDefinition(
        ctx,
        profile.worker?.exclusions ?? [],
        profile.worker?.references ?? [],
      ),
      criteria: ctx.criteria.map(({ id, revision, required }) => ({
        id,
        revision,
        required,
      })),
      contextDigest: contextDigest(ctx),
      ready: !waitReason,
      waitReason,
      plannedStartAt: row.plannedStartAt,
      ...(profile.code && {
        ...pin,
        allowedPaths: profile.allowedPaths,
        testProfiles: profile.testProfiles ?? [],
        integration: profile.integration ?? false,
      }),
      independentReview: profile.independentReview ?? false,
      provider: profile.provider,
      payer: profile.payer,
      forecastMicros: profile.forecastMicros,
      forecastTokens: profile.forecastTokens,
      availableTools: tools.availableTools,
      missingTools: tools.missingTools,
      reportOnly: tools.reportOnly,
      toolManifest: catalog(tools.names).manifest,
      workerRole: profile.worker?.role,
    });
  }
  if (!members.length)
    diagnostics.add(
      "No executable members. Prepare and select the intended work first.",
    );
  if (supervisor && !withinScope(options, members, supervisor))
    diagnostics.add("The supervisor mandate exceeds the approved assignments.");
  for (const member of members) {
    const profile = options.targets[member.targetId];
    if (
      profile?.target.kind === "supervisor" &&
      !withinScope(options, [member], profile)
    )
      diagnostics.add(
        "A task supervisor may observe only its approved assignment.",
      );
  }
  const expiresAt =
    input.expiresAt ??
    input.schedule?.expiresAt ??
    new Date(Date.now() + input.limits.maxMinutes * 60_000).toISOString();
  if (Date.parse(expiresAt) <= Date.now())
    diagnostics.add("The requested authorization has expired.");
  const plan: WorkRunPlan = {
    ...binding,
    ...input,
    schema: 1,
    runPlanId: runPlanId ?? randomUUID(),
    planRevision: (planRevision ?? 0) + 1,
    planDigest: "",
    requester: principal,
    ownerRoute: owner.route,
    state: diagnostics.size ? "draft" : "awaiting_approval",
    members: ordered(members),
    supervisorDigest: supervisor ? canonicalDigest(supervisor) : undefined,
    excluded,
    diagnostics: [...diagnostics],
    expiresAt,
  };
  plan.planDigest = planDigest(plan);
  return plan;
}

export async function revalidate(
  options: CoordinatorOptions,
  member: PlanMember,
  row: PlanItem | undefined,
  requireReady: boolean,
) {
  if (!row || row.version !== member.version || row.restrictedPrerequisites)
    conflict("The work version, project or dependencies changed.");
  if (
    !options.isActive() ||
    row.origin !== member.origin ||
    canonicalDigest(options.targets[member.targetId] ?? null) !==
      member.targetDigest
  )
    conflict("The execution target or binding changed.");
  const context = await capture(options, row);
  if (contextDigest(context) !== member.contextDigest)
    conflict("The work definition, criteria or prerequisites changed.");
  if (member.assignmentId) {
    const assignment = await options.owner.assignment(member.assignmentId);
    if (
      !assignment.active ||
      assignment.version !== member.assignmentVersion ||
      assignment.actorId !== member.actorId ||
      assignment.workItemId !== member.workItemId ||
      assignment.workspaceId !== options.binding.workspaceId ||
      !assignmentRoles(options.targets[member.targetId]).includes(
        assignment.role,
      )
    )
      conflict("The approved assignment changed.");
  }
  if (
    requireReady &&
    (!context.actionable ||
      !context.readiness.ready ||
      !(await options.owner.prioritized([member.workItemId])).some(
        (item) =>
          item.workItemId === member.workItemId &&
          item.version === member.version,
      ))
  )
    throw new WorkError(
      "not_actionable",
      "Work is blocked, scheduled for later, or no longer selected and prepared.",
    );
}
