import { createHash } from "node:crypto";
import { isAbsolute, join } from "node:path";
import {
  AutomationService,
  type AutomationSource,
  type AutomationTarget,
  targetConcurrency,
} from "@conductor/automation";
import { openLocalConversationService } from "@conductor/conversation/local";
import { hash, openWorkspaceScope } from "@conductor/conversation/scope";
import { openLocalDelegationService } from "@conductor/delegation/commands";
import { operationEventSource } from "@conductor/operation-management/automation-source";
import { openLocalOperations } from "@conductor/operation-management/local";
import { SupervisionService } from "@conductor/supervision";
import { openLocalWork } from "@conductor/work/local";
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import { openLocalWorkflowControl } from "@conductor/workflows/local";
import {
  conversationReceiptSource,
  delegationReportSource,
  scheduledConversation,
  scheduledSupervision,
  scheduledWork,
  scheduledWorkflow,
  workflowSettlementSource,
} from "./targets.js";
import { openLocalWebhookInbox } from "./webhooks.js";

export function localAutomationScope() {
  const directory = process.env.CONDUCTOR_STATE_DIR;
  const scope = process.env.CONDUCTOR_AUTOMATION_SCOPE;
  if (!directory || !isAbsolute(directory) || !scope)
    throw new Error(
      "Set CONDUCTOR_STATE_DIR and CONDUCTOR_AUTOMATION_SCOPE for the local scheduler.",
    );
  return { directory, scope };
}

export async function openLocalAutomation() {
  const { directory, scope } = localAutomationScope();
  const resources: (() => void)[] = [];
  const close = () => {
    for (const resource of resources.reverse()) resource();
  };
  try {
    const targets: Record<string, AutomationTarget> = {};
    const sources: Record<string, AutomationSource> = {};
    if (process.env.CONDUCTOR_AUTOMATION_OPERATION_SCOPE) {
      const operations = await openLocalOperations({
        scope: process.env.CONDUCTOR_AUTOMATION_OPERATION_SCOPE,
      });
      resources.push(operations.close);
      sources["conductor-operation"] = operationEventSource(operations.service);
    }
    const inbox = await openLocalWebhookInbox(directory, scope);
    if (inbox) {
      resources.push(() => inbox.close());
      sources.webhook = inbox.source();
    }
    const workflowHome = process.env.WORKFLOW_RUNNER_HOME;
    const definitionHome = process.env.CONDUCTOR_WORKFLOW_DEFINITIONS_HOME;
    const irCliPath = process.env.CONDUCTOR_IR_CLI;
    let workflows: ReturnType<typeof openLocalWorkflowControl> | undefined;
    if (workflowHome && definitionHome && irCliPath) {
      if (!isAbsolute(workflowHome))
        throw new Error("Use an absolute WORKFLOW_RUNNER_HOME.");
      const workflowScope = process.env.CONDUCTOR_WORKFLOW_SCOPE ?? scope;
      const route =
        process.env.CONDUCTOR_WORKFLOW_ROUTE ??
        createHash("sha256").update(workflowHome).digest("hex");
      const definitions = openLocalWorkflowDefinitions({
        directory: definitionHome,
        scope: workflowScope,
        irCliPath,
      });
      resources.push(() => definitions.close());
      workflows = openLocalWorkflowControl({
        directory,
        scope: workflowScope,
        route: { id: route, socket: join(workflowHome, "runner.sock") },
        definitions,
      });
      resources.push(workflows.close);
      targets.workflow = scheduledWorkflow({
        control: workflows.control,
        scope: workflowScope,
        route,
      });
      sources["workflow-settlement"] = workflowSettlementSource(
        workflows.control,
        route,
      );
    }
    const workspace = process.env.CONDUCTOR_WORKSPACE;
    if (
      workspace &&
      (process.env.CONDUCTOR_MANAGER_DESCRIPTOR ||
        process.env.CONDUCTOR_CONNECT_FD)
    ) {
      const conversations = await openLocalConversationService();
      resources.push(() => conversations.close());
      targets.conversation = scheduledConversation(conversations);
      sources["conversation-receipt"] =
        conversationReceiptSource(conversations);
      const delegations =
        process.env.CONDUCTOR_MANAGER_DESCRIPTOR &&
        !process.env.CONDUCTOR_CONNECT_FD
          ? await openLocalDelegationService()
          : undefined;
      if (delegations) {
        resources.push(() => delegations.close());
        sources["delegation-report"] = delegationReportSource(delegations);
      }
      const { scope: workspaceScope } = await openWorkspaceScope(
        workspace,
        process.env.CONDUCTOR_AUTHORITY,
      );
      const monitors = new SupervisionService({
        directory,
        scope: `supervision:${hash(workspaceScope)}`,
        conversations,
        observationOwners: { workflows: workflows?.control, delegations },
      });
      resources.push(() => monitors.close());
      targets.supervision = scheduledSupervision(
        monitors,
        `supervision:${hash([workspaceScope, conversations.scheduledRoute])}`,
      );
    }
    if (process.env.CONDUCTOR_WORK_MANAGER_DATABASE) {
      const work = await openLocalWork();
      resources.push(work.close);
      targets.work = scheduledWork(work.openDispatcher(work.openWork()));
    }
    const service = new AutomationService({
      directory,
      scope,
      targets,
      sources,
      targetLimits: process.env.CONDUCTOR_AUTOMATION_TARGET_LIMITS
        ? targetConcurrency.parse(
            JSON.parse(process.env.CONDUCTOR_AUTOMATION_TARGET_LIMITS),
          )
        : undefined,
    });
    resources.push(() => service.close());
    return { service, close };
  } catch (error) {
    close();
    throw error;
  }
}
