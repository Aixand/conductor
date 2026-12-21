import { isAbsolute } from "node:path";
import { openLocalAutomation } from "@conductor/automation-host/local";
import { openLocalOperations } from "@conductor/operation-management/local";
import { canonicalDigest } from "@conductor/operations";
import { openSentinelPolicy } from "@conductor/operations/sentinel";
import { openLocalSupervision } from "@conductor/supervision/local";
import { openLocalWork } from "@conductor/work/local";
import { localAuthoring } from "@conductor/workflow-authoring/local";
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import { z } from "zod";
import { registerAuthoring } from "./authoring.js";
import { registerAutomation } from "./automation.js";
import { registerBudgetChanges } from "./budget-changes.js";
import {
  registerCrossScopeWorkflowRead,
  registerOperations,
} from "./operations.js";
import {
  evaluationContext,
  registerEvaluation,
  registerSupervision,
} from "./supervision.js";
import { ToolServer } from "./tool-server.js";
import { startStdio, withService } from "./tools.js";
import { registerWork } from "./work.js";

const group = z.enum([
  "authoring",
  "supervision",
  "evaluation",
  "work",
  "automation",
  "operations",
  "budget-changes",
]);

function configured(...names: string[]) {
  return names.every((name) => Boolean(process.env[name]));
}

function start() {
  const groups = new Set(
    z
      .array(group)
      .nonempty()
      .parse(
        (process.env.CONDUCTOR_MCP_GROUPS ?? "")
          .split(",")
          .map((name) => name.trim())
          .filter(Boolean),
      ),
  );
  const inEvaluation = groups.has("evaluation");
  if (inEvaluation && groups.size > 1)
    throw new Error(
      "The evaluation tool group uses an exclusive turn-scoped connection.",
    );
  const contextInput = process.env.CONDUCTOR_MCP_EVALUATION_CONTEXT;
  if (!inEvaluation && contextInput)
    throw new Error(
      "An evaluation connection must use the evaluation tool group.",
    );
  const context = inEvaluation
    ? evaluationContext.parse(JSON.parse(contextInput ?? "{}"))
    : null;
  const budgetPolicy = groups.has("budget-changes")
    ? openSentinelPolicy()
    : undefined;
  if (groups.has("budget-changes") && !budgetPolicy?.enforcementIdentity)
    throw new Error(
      "Configure Sentinel enforcement for the budget-changes tool group.",
    );

  const irCli = process.env.CONDUCTOR_IR_CLI;
  const authoring =
    groups.has("authoring") && irCli && isAbsolute(irCli)
      ? localAuthoring(irCli)
      : undefined;
  const home = process.env.CONDUCTOR_WORKFLOW_DEFINITIONS_HOME;
  const workflowScope = process.env.CONDUCTOR_WORKFLOW_SCOPE;
  const authoringPolicy = authoring ? openSentinelPolicy() : undefined;
  const definitions =
    authoring && irCli && home && isAbsolute(home) && workflowScope
      ? {
          use: withService(() => {
            const service = openLocalWorkflowDefinitions({
              directory: home,
              scope: workflowScope,
              irCliPath: irCli,
              policy: authoringPolicy,
            });
            return { service, close: () => service.close() };
          }),
          publish: process.env.CONDUCTOR_MCP_PUBLISH_DEFINITIONS === "1",
          retire: process.env.CONDUCTOR_MCP_RETIRE_DEFINITIONS === "1",
        }
      : undefined;
  const localSupervision =
    configured(
      "CONDUCTOR_STATE_DIR",
      "CONDUCTOR_WORKSPACE",
      "CONDUCTOR_MANAGER_DESCRIPTOR",
    ) && !configured("CONDUCTOR_CONNECT_FD");
  const workManagerConfigured = configured(
    "CONDUCTOR_STATE_DIR",
    "CONDUCTOR_WORK_MANAGER_PYTHON",
    "CONDUCTOR_WORK_MANAGER_DATABASE",
    "CONDUCTOR_WORK_MANAGER_WORKSPACE",
    "CONDUCTOR_WORK_MANAGER_ACTOR",
  );
  const localWork =
    workManagerConfigured &&
    (configured("CONDUCTOR_WORK_SCOPE") || workflowScope);

  startStdio(() => {
    const server = new ToolServer(
      { name: "conductor-orchestration", version: "0.1.0" },
      { capabilities: { tools: {} } },
    );
    if (authoring && irCli)
      registerAuthoring(
        server,
        authoring,
        definitions,
        authoringPolicy && {
          policy: authoringPolicy,
          scope: workflowScope,
          route: `workflow-authoring:${canonicalDigest(irCli)}`,
        },
      );
    if (budgetPolicy) registerBudgetChanges(server, budgetPolicy);
    if (
      groups.has("automation") &&
      configured("CONDUCTOR_STATE_DIR", "CONDUCTOR_AUTOMATION_SCOPE")
    )
      registerAutomation(server, withService(openLocalAutomation));
    if (groups.has("supervision") && localSupervision)
      registerSupervision(
        server,
        withService(openLocalSupervision),
        workManagerConfigured,
      );
    if (context && localSupervision)
      registerEvaluation(server, withService(openLocalSupervision), context, {
        workReassignment: workManagerConfigured,
        controls: configured(
          "CONDUCTOR_WORKFLOW_SCOPE",
          "WORKFLOW_RUNNER_HOME",
        ),
        launch: configured(
          "CONDUCTOR_WORKFLOW_SCOPE",
          "WORKFLOW_RUNNER_HOME",
          "CONDUCTOR_WORKFLOW_DEFINITIONS_HOME",
          "CONDUCTOR_IR_CLI",
        ),
      });
    if (
      groups.has("operations") &&
      configured("CONDUCTOR_STATE_DIR", "CONDUCTOR_OPERATIONS_SCOPE")
    )
      registerOperations(
        server,
        withService(openLocalOperations),
        process.env.CONDUCTOR_MCP_OPERATION_CONTROLS === "1",
      );
    if (groups.has("operations")) registerCrossScopeWorkflowRead(server);
    if (groups.has("work") && localWork)
      registerWork(
        server,
        withService(async () => {
          const host = await openLocalWork();
          try {
            return {
              service: {
                work: host.openWork(),
                workspaceId: host.workspaceId,
                read: host.read,
              },
              close: host.close,
            };
          } catch (error) {
            host.close();
            throw error;
          }
        }),
      );
    return server;
  });
}

try {
  start();
} catch {
  console.error(
    "Conductor MCP configuration is invalid. Check the selected groups and trusted owner settings.",
  );
  process.exitCode = 1;
}
