import { canonicalDigest, operationScope } from "@conductor/operations";
import {
  authorizeReviewedOperation,
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import type { HostJournal } from "./host-journal.js";
import {
  type Binding,
  configured,
  type Data,
  denied,
  type OwnerChannel,
  unavailable,
} from "./host-owner.js";
import type { DecisionFacts } from "./plan-contracts.js";

const checks: Record<string, string> = {
  "bindings.link": "binding.create",
  "bindings.create": "binding.create",
  "bindings.revalidate": "binding.change",
  "bindings.primary": "binding.change",
  "bindings.detach": "binding.detach",
  "bindings.renew": "query",
  access: "query",
  "project.get": "query",
  "project.query": "query",
  "items.query": "query",
  "operation.get": "query",
  "item.get": "inspect_item",
  "item.create": "item.create",
  "item.edit": "item.edit",
  "item.archive": "item.edit",
  "item.restore": "item.edit",
  "item.prepare": "item.edit",
  "item.relate": "item.relate",
  "item.unrelate": "item.relate",
  "item.transition": "item.transition",
  "item.override_disposition": "override_disposition",
  "assignment.create": "assign",
  "assignment.replace": "reassign",
  "assignment.end": "override_assignment",
  "assignment.override": "override_assignment",
  "blocker.report": "blocker.report",
  "blocker.waive": "waive_blocker",
  "blocker.resolve": "item.edit",
  "blocker.reopen": "blocker.report",
  "progress.report": "report_progress",
  "item.complete": "complete",
  "item.reopen": "reopen",
  "result.record": "record_result",
  "evidence.register": "evidence.register",
  "evidence.withdraw": "outcome.withdraw",
  "outcome.assess": "outcome.assess",
  "outcome.accept": "outcome.accept",
  "outcome.reject": "outcome.reject",
  "outcome.withdraw": "outcome.withdraw",
  "outcome.exception": "accept_with_exception",
  "outcome.exception-target": "review_acceptance_exception",
  "bulk.preview": "item.bulk",
  "bulk.apply": "item.bulk",
  "discovery.record": "discovery.record",
  "discoveries.query": "query",
  "events.poll": "events.read",
  "subscriptions.read": "events.read",
  "subscriptions.query": "events.read",
  "history.query": "history.read",
  "history.preview": "history.read",
  "history.restore": "item.edit",
  "targets.query": "plan.inspect",
  "knowledge.create-work": "item.create",
  "saved-views.fields": "query",
  "saved-views.execute": "query",
  "templates.capture": "workspace.admin",
  "proposals.create": "proposal.generate",
  "proposals.regenerate": "proposal.generate",
  "proposals.revise": "proposal.revise",
  "proposals.get": "proposal.inspect",
  "proposals.query": "proposal.inspect",
  "proposals.validate": "proposal.inspect",
  "proposals.apply": "proposal.apply",
  "proposals.discard": "proposal.discard",
};
export function policyName(action: string) {
  if (Object.hasOwn(checks, action)) return `work.${checks[action]}`;
  const [domain, verb] = action.split(".");
  if (!domain || !verb) return denied();
  if (domain === "criterion") return "work.item.edit";
  if (["knowledge", "decisions"].includes(domain))
    return verb === "query" ? "work.knowledge.read" : "work.knowledge.write";
  if (
    [
      "actors",
      "subscriptions",
      "portability",
      "transitions",
      "statuses",
      "policies",
      "budget",
      "mandates",
      "incidents",
    ].includes(domain)
  )
    return "work.workspace.admin";
  if (
    [
      "reports",
      "templates",
      "recurrences",
      "collections",
      "labels",
      "saved-views",
    ].includes(domain)
  ) {
    if (verb === "query" || verb === "preview" || verb === "validate")
      return "work.query";
    if (verb === "instantiate" || verb === "materialize")
      return "work.item.create";
    return "work.workspace.admin";
  }
  return denied();
}
const fieldNames = {
  workItemId: "work_item_id",
  expectedVersion: "expected_version",
  definitionRevision: "definition_revision",
  assignmentId: "assignment_id",
  expectedAssignmentVersion: "assignment_version",
  proposalId: "proposal_id",
  planDigest: "plan_digest",
  attemptId: "attempt_id",
  runId: "run_id",
  runPlanId: "run_plan_id",
  resultId: "result_id",
  workResultId: "work_result_id",
  expectedAcceptanceId: "expected_acceptance_id",
  statusId: "status_id",
  parentId: "parent_id",
};
function facts(input: Data) {
  const values: DecisionFacts = {};
  for (const [key, name] of Object.entries(fieldNames)) {
    const value = input[key];
    if (
      (typeof value === "string" && operationScope.safeParse(value).success) ||
      (typeof value === "number" && Number.isSafeInteger(value))
    )
      values[name] = value;
  }
  return values;
}
export class Governance {
  readonly policy = openSentinelPolicy() ?? unavailable();
  readonly scope = operationScope.parse(configured("CONDUCTOR_WORK_SCOPE"));
  readonly project = this.policy.enforcementProject ?? unavailable();
  readonly identity = this.policy.enforcementIdentity ?? unavailable();
  constructor(
    readonly owner: OwnerChannel,
    readonly journal: HostJournal,
  ) {
    if (
      process.env.CONDUCTOR_SENTINEL_MODE !== "enforce" ||
      process.env.CONDUCTOR_SENTINEL_WORK_ACCESS !== "1"
    )
      unavailable();
  }
  authority(binding: Binding | null) {
    return canonicalDigest([
      this.owner.route,
      this.scope,
      this.identity,
      binding?.bindingId,
      binding?.bindingRevision,
      binding?.rootWorkItemId,
      binding?.repositoryId,
    ]);
  }
  async permit(
    binding: Binding | null,
    action: string,
    input: Data,
    result?: unknown,
    other: DecisionFacts = {},
  ) {
    const context: DecisionFacts = {
      ...facts(input),
      surface: action,
      scope_digest: canonicalDigest(input),
      ...other,
    };
    if (result !== undefined) context.page_digest = canonicalDigest(result);
    return this.authorize(binding, policyName(action), context, action);
  }
  async authorize(
    binding: Binding | null,
    operation: string,
    facts: DecisionFacts,
    surface = "coordinator",
  ) {
    this.owner.check();
    const authority = this.authority(binding);
    const context: DecisionFacts = {
      ...facts,
      work_protocol: 1,
      work_surface: surface,
      work_authority: authority,
      owner_profile_id: this.owner.profile.ownerProfileId,
      work_owner_mode: this.owner.profile.mode,
      workspace_id: this.owner.workspaceId,
      work_actor_id: this.owner.actorId,
      work_principal_id: this.owner.principalId,
      ...(binding && {
        binding_id: binding.bindingId,
        binding_revision: binding.bindingRevision,
        repository_id: binding.repositoryId,
        suite_project_id: binding.suiteProjectId,
        ...(binding.rootWorkItemId && {
          root_work_item_id: binding.rootWorkItemId,
        }),
      }),
    };
    const intent = canonicalDigest([authority, operation, context]);
    const target = String(
      context.work_item_id ?? binding?.rootWorkItemId ?? this.owner.workspaceId,
    );
    const native =
      operation === "conversation.close" && surface === "coordinator";
    let review = this.journal.review(authority, intent);
    try {
      const id = await authorizeReviewedOperation(
        (options) =>
          this.policy.authorize(
            {
              operation,
              operationKey: `work.${intent}`,
              scope: native
                ? operationScope.parse(context.native_scope)
                : this.scope,
              route: native
                ? operationScope.parse(context.native_route)
                : this.owner.route,
              target: native
                ? operationScope.parse(context.conversation_id)
                : target,
              intentDigest: intent,
              context,
            },
            options,
          ),
        review,
        (id) => {
          review = id;
        },
      );
      if (!id) return unavailable();
      this.journal.decision(
        authority,
        intent,
        operation,
        "allowed",
        id,
        review,
      );
      return id;
    } catch (error) {
      const denial = error instanceof SentinelPolicyError ? error : undefined;
      this.journal.decision(
        authority,
        intent,
        operation,
        denial?.code ?? "unavailable",
        denial?.decision?.decision_id,
        review,
      );
      throw error;
    }
  }
}
