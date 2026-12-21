import { hash } from "@conductor/conversation/scope";
import type { z } from "zod";
import {
  type Mandate,
  type revisionSchema,
  SupervisionError,
} from "./contracts.js";

function additions<T extends string>(current: T[] = [], proposed: T[] = []) {
  return [
    ...new Set(proposed.filter((value) => !current.includes(value))),
  ].sort();
}

export function planRevision(
  prior: Mandate,
  change: z.output<typeof revisionSchema>,
) {
  const {
    instruction,
    direction,
    completionCriteria,
    limits,
    humanEscalation,
  } = change;
  const next: Mandate = {
    ...prior,
    instruction: [instruction ?? prior.instruction, direction]
      .filter((text) => text !== undefined)
      .join("\n\n"),
    completionCriteria: completionCriteria ?? prior.completionCriteria,
    limits: { ...prior.limits, ...limits },
  };
  if (change.followUpTargets)
    next.followUpTargets = [...new Set(change.followUpTargets)];
  if (change.allowSteering !== undefined)
    next.allowSteering = change.allowSteering;
  if (change.workflowActions)
    next.workflowActions = [...new Set(change.workflowActions)];
  if (change.delegationActions)
    next.delegationActions = [...new Set(change.delegationActions)];
  if (humanEscalation === null) delete next.humanEscalation;
  else if (humanEscalation) next.humanEscalation = humanEscalation;
  if (next.instruction.length > 32_000)
    throw new SupervisionError(
      "validation",
      "The updated mandate exceeds 32,000 characters. Replace the instruction instead.",
    );
  if (change.freshSession && !prior.supervisor.launch)
    throw new SupervisionError(
      "state",
      "The mandate needs a launch target before it can use a fresh session.",
    );
  const targets = additions(prior.followUpTargets, next.followUpTargets);
  const workflows = additions(prior.workflowActions, next.workflowActions);
  const delegations = additions(
    prior.delegationActions,
    next.delegationActions,
  );
  const steering = !!next.allowSteering && !prior.allowSteering;
  const routeChanged =
    hash(next.humanEscalation ?? null) !== hash(prior.humanEscalation ?? null);
  if (routeChanged && prior.humanEscalationFallback)
    throw new SupervisionError(
      "scope",
      "A primary and fallback delivery must retain their original mandate.",
    );
  const before = prior.limits;
  const after = next.limits;
  const facts = {
    prior_mandate_digest: hash(prior),
    mandate_digest: hash(next),
    previous_limits: before,
    limits: after,
    targets_added: targets,
    workflow_actions_added: workflows,
    delegation_actions_added: delegations,
    steering_enabled: steering,
    targets_expanded: targets.length > 0,
    actions_expanded:
      steering || workflows.length > 0 || delegations.length > 0,
    limits_increased:
      after.maxActionsPerEvaluation > before.maxActionsPerEvaluation ||
      after.maxEvaluations > before.maxEvaluations ||
      (after.maxTimerWakesPerHour ?? Infinity) >
        (before.maxTimerWakesPerHour ?? Infinity) ||
      (after.maxOperatorWakesPerHour ?? Infinity) >
        (before.maxOperatorWakesPerHour ?? Infinity),
    deadline_extended:
      before.deadline !== undefined &&
      (after.deadline === undefined || after.deadline > before.deadline),
    escalation_expanded: routeChanged && !!next.humanEscalation,
    ...(routeChanged && {
      human_escalation_primary: next.humanEscalation ?? null,
    }),
    instruction_changed: next.instruction !== prior.instruction,
    criteria_changed: next.completionCriteria !== prior.completionCriteria,
    fresh_session: change.freshSession,
  };
  return { next, facts };
}
