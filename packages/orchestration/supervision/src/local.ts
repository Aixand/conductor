import { isAbsolute } from "node:path";
import { openLocalConversationService } from "@conductor/conversation/local";
import { hash, openWorkspaceScope } from "@conductor/conversation/scope";
import { openLocalDelegationService } from "@conductor/delegation/commands";
import {
  type OperationPolicy,
  openSentinelPolicy,
} from "@conductor/operations/sentinel";
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import type { WorkflowControl } from "@conductor/workflows";
import {
  localWorkflowRoute,
  openLocalWorkflowControl,
} from "@conductor/workflows/local";
import { openCarrierHumanEscalation } from "./carrier-escalations.js";
import { SupervisionError, SupervisionService } from "./index.js";
import type { WorkflowInterventionOwner } from "./interventions.js";
import { localSupervisionDelegation } from "./local-delegation.js";
import { openLocalWorkReassignment } from "./local-work-reassignment.js";
import { localWorkflowLaunch } from "./local-workflow-launch.js";

export { localSupervisionDelegation } from "./local-delegation.js";
export {
  localWorkReassignment,
  openLocalWorkReassignment,
} from "./local-work-reassignment.js";
export { localWorkflowLaunch } from "./local-workflow-launch.js";

export function openLocalSupervisionWorkflows(directory: string) {
  const home = process.env.WORKFLOW_RUNNER_HOME;
  const scope = process.env.CONDUCTOR_WORKFLOW_SCOPE;
  if (!home || !scope) return;
  const workflowDirectory =
    process.env.CONDUCTOR_WORKFLOW_STATE_DIR ?? directory;
  if (!isAbsolute(home) || !isAbsolute(workflowDirectory))
    throw new SupervisionError(
      "configuration",
      "Use absolute paths for the Runner home and workflow journal.",
    );
  const route = localWorkflowRoute(home);
  const definitionHome = process.env.CONDUCTOR_WORKFLOW_DEFINITIONS_HOME;
  const irCliPath = process.env.CONDUCTOR_IR_CLI;
  const definitions =
    definitionHome && irCliPath
      ? openLocalWorkflowDefinitions({
          directory: definitionHome,
          scope,
          irCliPath,
        })
      : undefined;
  try {
    const workflow = openLocalWorkflowControl({
      directory: workflowDirectory,
      scope,
      route,
      definitions,
    });
    return {
      control: workflow.control,
      launch:
        definitions &&
        localWorkflowLaunch(workflow.control, definitions, scope, route.id),
      close() {
        workflow.close();
        definitions?.close();
      },
    };
  } catch (error) {
    definitions?.close();
    throw error;
  }
}

export function supervisionWorkflowIntervention(
  workflow: WorkflowControl,
): WorkflowInterventionOwner {
  return {
    target: ({ workflowKey, jobId }) =>
      workflow.interventionTarget(workflowKey, jobId),
    lookup: (input) => workflow.inspectIntervention(input.workflowKey, input),
    dispatch: (input, admit, automationOrigin) =>
      workflow.intervene(input.workflowKey, input, admit, automationOrigin),
  };
}

export function supervisionAccessPolicy(policy: OperationPolicy | undefined) {
  if (process.env.CONDUCTOR_SENTINEL_SUPERVISION_ACCESS !== "1") return;
  if (!policy)
    throw new SupervisionError(
      "configuration",
      "Configure a Sentinel credential for supervision access.",
    );
  return policy;
}

export async function openLocalSupervision() {
  const directory = process.env.CONDUCTOR_STATE_DIR;
  const workspace = process.env.CONDUCTOR_WORKSPACE;
  if (!directory || !isAbsolute(directory) || !workspace) {
    throw new SupervisionError(
      "configuration",
      "Set CONDUCTOR_STATE_DIR and CONDUCTOR_WORKSPACE for the supervision host.",
    );
  }
  const { scope } = await openWorkspaceScope(
    workspace,
    process.env.CONDUCTOR_AUTHORITY,
  );
  const policy = openSentinelPolicy();
  const accessPolicy = supervisionAccessPolicy(policy);
  const standalone = process.env.CONDUCTOR_CONNECT_FD === undefined;
  let service: SupervisionService;
  const conversations = await openLocalConversationService(
    standalone
      ? {
          supervisedQueueAuthority: (id) => service.authorizeQueuedFollowup(id),
        }
      : undefined,
  );
  let workflows: ReturnType<typeof openLocalSupervisionWorkflows>;
  let reassignments: ReturnType<typeof openLocalWorkReassignment>;
  let delegations:
    | Awaited<ReturnType<typeof openLocalDelegationService>>
    | undefined;
  try {
    workflows = openLocalSupervisionWorkflows(directory);
    reassignments = openLocalWorkReassignment(directory);
    if (
      process.env.CONDUCTOR_MANAGER_DESCRIPTOR &&
      !process.env.CONDUCTOR_CONNECT_FD
    )
      delegations = await openLocalDelegationService();
    const delegation =
      delegations && localSupervisionDelegation(delegations, conversations);
    const supervisionScope = `supervision:${hash(scope)}`;
    const carrier = openCarrierHumanEscalation(undefined, {
      policy,
      scope: supervisionScope,
    });
    service = new SupervisionService({
      directory,
      scope: supervisionScope,
      conversations,
      policy,
      accessPolicy,
      humanEscalation: carrier?.owner,
      delegation: delegation?.owner,
      workReassignment: reassignments?.owner,
      observationOwners: {
        workflows: workflows?.control,
        delegations: delegation?.observations,
        workVerification: reassignments?.workVerification,
      },
      ...(workflows
        ? {
            workflowIntervention: supervisionWorkflowIntervention(
              workflows.control,
            ),
            workflowLaunch: workflows.launch,
          }
        : {}),
    });
    return {
      service,
      dispatchQueue: conversations.dispatchSupervisedQueue.bind(conversations),
      async tick() {
        await service.tick();
        if (standalone) await conversations.reconcileSupervisedQueue();
      },
      close() {
        service.close();
        workflows?.close();
        reassignments?.close();
        delegations?.close();
        conversations.close();
      },
    };
  } catch (error) {
    workflows?.close();
    reassignments?.close();
    delegations?.close();
    conversations.close();
    throw error;
  }
}
