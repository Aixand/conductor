import { createHash } from "node:crypto";
import { isAbsolute, join } from "node:path";
import { ConversationService } from "@conductor/conversation";
import { hash, openWorkspaceScope } from "@conductor/conversation/scope";
import { DelegationService } from "@conductor/delegation";
import { localDelegationOptions } from "@conductor/delegation/commands";
import { ManagerHost } from "@conductor/manager-suite";
import {
  openConfiguredWorkManager,
  type WorkManagerOwner,
} from "@conductor/manager-suite/work-manager";
import { canonicalDigest, operationScope } from "@conductor/operations";
import {
  authorizeScopedRead,
  type GovernedOperation,
  openSentinelPolicy,
} from "@conductor/operations/sentinel";
import { SupervisionService } from "@conductor/supervision";
import {
  localSupervisionDelegation,
  localWorkReassignment,
  supervisionAccessPolicy,
} from "@conductor/supervision/local";
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import { openLocalWorkflowControl } from "@conductor/workflows/local";
import { WorkDispatcher } from "./dispatch.js";
import { type ExecutionOwners, WorkError, WorkService } from "./index.js";

type WorkRead =
  | "item"
  | "assignment"
  | "blocker"
  | "attempt"
  | "progress"
  | "dispatch";

function configured(name: string) {
  const value = process.env[name];
  if (!value) throw new Error(`Set ${name} for the local work host.`);
  return value;
}

export const openLocalWorkManager = openConfiguredWorkManager;

export function localWorkRead(owner: WorkManagerOwner) {
  const enabled = process.env.CONDUCTOR_SENTINEL_WORK_ACCESS === "1";
  const policy = enabled ? openSentinelPolicy() : undefined;
  if (enabled && !policy)
    throw new WorkError(
      "configuration",
      "Configure a Sentinel credential for Work Manager inspection.",
    );
  const scope = policy
    ? operationScope.parse(
        process.env.CONDUCTOR_WORK_SCOPE ??
          process.env.CONDUCTOR_WORKFLOW_SCOPE ??
          owner.workspaceId,
      )
    : owner.workspaceId;
  return async <T>(
    action: WorkRead,
    target: string,
    query: NonNullable<GovernedOperation["context"]>,
    load: () => T | Promise<T>,
  ) => {
    const view = await load();
    if (policy)
      await authorizeScopedRead(
        policy,
        {
          operation: `work.inspect_${action}`,
          scope,
          route: owner.route,
          target,
        },
        {
          ...query,
          workspace_id: owner.workspaceId,
          page_digest: canonicalDigest(view),
        },
      );
    return view;
  };
}

export async function openLocalWork(
  owner = openLocalWorkManager(),
  binding?: {
    scope: string;
    directory: string;
    workspace?: string;
    assignmentRoles?: string[];
    supervisionKey?: string;
    focus?: ExecutionOwners["focus"];
  },
) {
  const scope =
    binding?.scope ??
    process.env.CONDUCTOR_WORK_SCOPE ??
    configured("CONDUCTOR_WORKFLOW_SCOPE");
  const directory = binding?.directory ?? configured("CONDUCTOR_STATE_DIR");
  const home = process.env.WORKFLOW_RUNNER_HOME;
  if (home && !isAbsolute(home))
    throw new Error("Use an absolute WORKFLOW_RUNNER_HOME.");
  const cleanups: (() => void)[] = [];
  const close = () => {
    for (const cleanup of cleanups.reverse()) cleanup();
  };
  try {
    const policy = openSentinelPolicy();
    if (
      binding &&
      (!policy?.enforcementIdentity ||
        process.env.CONDUCTOR_SENTINEL_MODE !== "enforce" ||
        process.env.CONDUCTOR_SENTINEL_WORK_ACCESS !== "1")
    )
      throw new WorkError(
        "policy_required",
        "Managed work requires enforcing Sentinel and governed reads.",
      );
    const reassignments = localWorkReassignment(owner, directory);
    cleanups.push(reassignments.close);
    const configuration = {
      directory,
      scope,
      workManager: owner,
      policy,
      assignmentOrigin: reassignments.assignmentOrigin,
      assignmentRoles: binding?.assignmentRoles,
      managedApprovalScope: binding?.supervisionKey,
      focus: binding?.focus,
    };
    const runnerRoute =
      home &&
      (process.env.CONDUCTOR_WORKFLOW_ROUTE ??
        createHash("sha256").update(home).digest("hex"));
    const definitionsHome = process.env.CONDUCTOR_WORKFLOW_DEFINITIONS_HOME;
    const irCliPath = process.env.CONDUCTOR_IR_CLI;
    const definitions =
      home && definitionsHome && irCliPath
        ? openLocalWorkflowDefinitions({
            directory: definitionsHome,
            scope,
            irCliPath,
          })
        : undefined;
    if (definitions) cleanups.push(() => definitions.close());
    const workflows =
      home && runnerRoute
        ? openLocalWorkflowControl({
            directory,
            scope,
            route: { id: runnerRoute, socket: join(home, "runner.sock") },
            definitions,
          })
        : undefined;
    if (workflows) cleanups.push(workflows.close);
    const descriptor = process.env.CONDUCTOR_MANAGER_DESCRIPTOR;
    const workspace = binding?.workspace ?? process.env.CONDUCTOR_WORKSPACE;
    const manager =
      descriptor && workspace
        ? await ManagerHost.connect(descriptor)
        : undefined;
    let agent: ExecutionOwners["agent"];
    let reconcileWorkSpend: DelegationService["reconcileWorkSpend"] | undefined;
    let supervisor: ExecutionOwners["supervisor"];
    let monitor: SupervisionService | undefined;
    if (manager && workspace) {
      const authority = process.env.CONDUCTOR_AUTHORITY;
      const local = {
        owner: manager,
        stateDirectory: directory,
        workspace,
        authority,
        policy,
      };
      const { scope: managerScope } = await openWorkspaceScope(
        workspace,
        authority,
      );
      const identity = hash([managerScope, manager.routeId]);
      const native = localDelegationOptions(policy);
      const delegations = await DelegationService.open({ ...local, ...native });
      cleanups.push(() => delegations.close());
      reconcileWorkSpend = delegations.reconcileWorkSpend.bind(delegations);
      agent = { id: `delegate:${identity}`, service: delegations };
      const conversations = await ConversationService.open({
        ...local,
        quotaMaxAge: native.quotaMaxAge,
        turnSpend: native.turnSpend,
        accessPolicy:
          process.env.CONDUCTOR_SENTINEL_CONVERSATION_ACCESS === "1"
            ? policy
            : undefined,
      });
      cleanups.push(() => conversations.close());
      const delegation = localSupervisionDelegation(delegations, conversations);
      // Native supervision ticks every monitor in its scope. A managed run or
      // task must not advance another run that is paused or awaiting policy.
      const monitorScope = binding?.supervisionKey
        ? hash([managerScope, owner.route, binding.supervisionKey])
        : hash(managerScope);
      const supervision = new SupervisionService({
        directory,
        scope: `supervision:${monitorScope}`,
        conversations,
        policy,
        accessPolicy: supervisionAccessPolicy(policy),
        observationOwners: {
          workflows: workflows?.control,
          delegations: delegation.observations,
          workVerification: reassignments.workVerification,
        },
        delegation: delegation.owner,
        workReassignment: reassignments.owner,
      });
      cleanups.push(() => supervision.close());
      monitor = supervision;
      supervisor = {
        id: `supervise:${binding?.supervisionKey ? hash([identity, monitorScope]) : identity}`,
        service: supervision,
      };
    }
    const openWork = () => {
      const work = new WorkService({
        ...configuration,
        runnerRoute: runnerRoute || undefined,
        workflows: workflows?.control,
        agent,
        supervisor,
        lifecyclePolicy: {
          pause: process.env.CONDUCTOR_WORK_PROPAGATE_PAUSE === "1",
          cancel: process.env.CONDUCTOR_WORK_PROPAGATE_CANCELLATION === "1",
        },
      });
      cleanups.push(() => work.close());
      return work;
    };
    return {
      workspaceId: owner.workspaceId,
      read: localWorkRead(owner),
      monitor,
      reconcileWorkSpend,
      openWork,
      openDispatcher(work: WorkService) {
        const dispatcher = new WorkDispatcher({ ...configuration, work });
        cleanups.push(() => dispatcher.close());
        return dispatcher;
      },
      close,
    };
  } catch (error) {
    close();
    throw error;
  }
}

export {
  invokeWorkOperator,
  openConfiguredCoordinator,
  workOperatorCommands,
} from "./operator.js";
