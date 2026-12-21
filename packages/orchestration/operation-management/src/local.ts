import { createHash } from "node:crypto";
import { isAbsolute, join } from "node:path";
import { AutomationService } from "@conductor/automation";
import { openLocalConversationService } from "@conductor/conversation/local";
import { hash, openWorkspaceScope } from "@conductor/conversation/scope";
import { openLocalDelegationService } from "@conductor/delegation/commands";
import {
  OperationViewError,
  operationWaitTimeout,
} from "@conductor/operations";
import { openSentinelPolicy } from "@conductor/operations/sentinel";
import { openLocalSupervision } from "@conductor/supervision/local";
import { openLocalWork } from "@conductor/work/local";
import type { WorkflowControl } from "@conductor/workflows";
import { openLocalWorkflowControl } from "@conductor/workflows/local";
import type { z } from "zod";
import {
  executeCrossScopeWorkflowRequest,
  isCrossScopeWorkflowCommand,
} from "./cross-scope-metadata.js";
import {
  automationOperations,
  supervisionOperations,
  workDispatchOperations,
  workOperations,
} from "./domain-sources.js";
import {
  OperationManagement,
  type OperationSource,
  operationCancel,
  operationControlHistoryQuery,
  operationEventsQuery,
  operationOwnerEventsQuery,
  operationQuery,
  operationResultQuery,
  operationSelection,
  operationWait,
} from "./index.js";
import {
  conversationOperations,
  delegationOperations,
  workflowOperations,
} from "./sources.js";

export async function openLocalOperations(
  options: {
    directory?: string;
    projectionHome?: string;
    scope?: string;
    workflow?: WorkflowControl;
  } = {},
) {
  const directory = options.directory ?? process.env.CONDUCTOR_STATE_DIR;
  const scope = options.scope ?? process.env.CONDUCTOR_OPERATIONS_SCOPE;
  if (!directory || !isAbsolute(directory) || !scope)
    throw new OperationViewError(
      "configuration",
      "Set CONDUCTOR_STATE_DIR and CONDUCTOR_OPERATIONS_SCOPE.",
    );
  const resources: (() => void)[] = [];
  const close = () => {
    while (resources.length) resources.pop()?.();
  };
  try {
    const accessPolicy = operationAccessPolicy();
    const sources: OperationSource[] = [];
    const routes = new Map<string, string>();
    let conversation: OperationSource | undefined;
    let delegation: OperationSource | undefined;
    let supervision: OperationSource | undefined;
    const workspace = process.env.CONDUCTOR_WORKSPACE;
    if (
      workspace &&
      process.env.CONDUCTOR_MANAGER_DESCRIPTOR &&
      !process.env.CONDUCTOR_CONNECT_FD
    ) {
      const owner = await openLocalConversationService();
      resources.push(() => owner.close());
      conversation = conversationOperations(owner);
      sources.push(conversation);
      const tasks = await openLocalDelegationService();
      resources.push(() => tasks.close());
      delegation = delegationOperations(tasks, conversation.binding);
      const monitors = await openLocalSupervision();
      resources.push(monitors.close);
      supervision = supervisionOperations(
        monitors.service,
        conversation.binding,
      );
      const { scope: workspaceScope } = await openWorkspaceScope(
        workspace,
        process.env.CONDUCTOR_AUTHORITY,
      );
      routes.set(
        `supervision:${hash([workspaceScope, conversation.binding])}`,
        supervision.binding,
      );
      sources.push(delegation, supervision);
    }
    const workflowHome = process.env.WORKFLOW_RUNNER_HOME;
    const workflowScope = process.env.CONDUCTOR_WORKFLOW_SCOPE;
    if (options.workflow) {
      sources.push(workflowOperations(options.workflow));
    } else if (workflowHome && workflowScope) {
      if (!isAbsolute(workflowHome))
        throw new OperationViewError(
          "configuration",
          "Use an absolute WORKFLOW_RUNNER_HOME.",
        );
      const route =
        process.env.CONDUCTOR_WORKFLOW_ROUTE ??
        createHash("sha256").update(workflowHome).digest("hex");
      const workflow = openLocalWorkflowControl({
        directory: process.env.CONDUCTOR_WORKFLOW_STATE_DIR ?? directory,
        scope: workflowScope,
        route: { id: route, socket: join(workflowHome, "runner.sock") },
      });
      resources.push(workflow.close);
      const source = workflowOperations(workflow.control);
      routes.set(route, source.binding);
      sources.push(source);
    }
    let workDispatchBinding: string | undefined;
    if (process.env.CONDUCTOR_WORK_MANAGER_DATABASE) {
      const work = await openLocalWork();
      resources.push(work.close);
      const service = work.openWork();
      const dispatcher = work.openDispatcher(service);
      const owners = service.operationOwnerRoutes;
      if (owners.agent && delegation)
        routes.set(owners.agent, delegation.binding);
      if (owners.supervisor && supervision)
        routes.set(owners.supervisor, supervision.binding);
      workDispatchBinding = dispatcher.operationBinding;
      const matches =
        (process.env.CONDUCTOR_WORK_SCOPE ?? workflowScope) === workflowScope;
      sources.push(
        workOperations(
          service,
          (route) =>
            matches || route === owners.agent || route === owners.supervisor
              ? (routes.get(route) ?? route)
              : route,
          dispatcher,
        ),
        workDispatchOperations(dispatcher),
      );
    }
    const automationScope = process.env.CONDUCTOR_AUTOMATION_SCOPE;
    if (automationScope) {
      const automation = new AutomationService({
        directory,
        scope: automationScope,
        targets: {},
      });
      resources.push(() => automation.close());
      sources.push(
        ...automationOperations(
          automation,
          (route) => routes.get(route) ?? route,
          workDispatchBinding,
        ),
      );
    }
    const service = new OperationManagement({
      directory:
        options.projectionHome ??
        process.env.CONDUCTOR_OPERATIONS_VIEW_HOME ??
        directory,
      scope,
      sources,
      accessPolicy,
    });
    resources.push(() => service.close());
    return { service, close };
  } catch (error) {
    close();
    throw error;
  }
}

export function operationAccessPolicy(env = process.env) {
  if (env.CONDUCTOR_SENTINEL_OPERATION_ACCESS !== "1") return undefined;
  const policy = openSentinelPolicy(env);
  if (!policy)
    throw new OperationViewError(
      "configuration",
      "Configure a Sentinel credential for operation access.",
    );
  return policy;
}

export const operationFollow = operationEventsQuery.extend({
  timeoutMs: operationWaitTimeout,
});

export async function followOperations(
  service: OperationManagement,
  input: z.input<typeof operationFollow>,
) {
  const { timeoutMs, ...query } = operationFollow.parse(input);
  return service.follow(query, timeoutMs);
}

export async function executeOperationRequest(
  service: OperationManagement,
  command: string,
  input: unknown,
) {
  switch (command) {
    case "list":
      return service.readList(operationQuery.parse(input));
    case "inspect":
      return service.inspect(operationSelection.parse(input).id);
    case "result":
      return service.result(operationResultQuery.parse(input));
    case "events":
      return service.readEvents(operationEventsQuery.parse(input));
    case "follow":
      return followOperations(service, operationFollow.parse(input));
    case "owner-events":
      return service.ownerEvents(operationOwnerEventsQuery.parse(input));
    case "controls":
      return service.readControlHistory(
        operationControlHistoryQuery.parse(input),
      );
    case "wait":
      return service.wait(operationWait.parse(input));
    case "cancel":
      return service.cancel(operationCancel.parse(input));
    default:
      throw new OperationViewError(
        "unsupported",
        "Unknown operation management command.",
      );
  }
}

/** Host-only entry point for products which launch a scoped Conductor request. */
export async function executeLocalOperationRequest(
  command: string,
  input: unknown,
) {
  if (isCrossScopeWorkflowCommand(command))
    return executeCrossScopeWorkflowRequest(command, input);
  const host = await openLocalOperations();
  try {
    return await executeOperationRequest(host.service, command, input);
  } finally {
    host.close();
  }
}

export async function executeSuiteOperationRequest(
  options: { scope: string; projectionHome: string; workflow: WorkflowControl },
  command: string,
  input: unknown,
) {
  const host = await openLocalOperations({
    ...options,
    directory: process.env.CONDUCTOR_STATE_DIR ?? options.projectionHome,
  });
  try {
    return await executeOperationRequest(host.service, command, input);
  } finally {
    host.close();
  }
}
