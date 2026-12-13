import { createHash } from "node:crypto";
import { isAbsolute, join } from "node:path";
import { ConversationService } from "@conductor/conversation";
import { hash, openWorkspaceScope } from "@conductor/conversation/scope";
import { DelegationService } from "@conductor/delegation";
import { ManagerHost } from "@conductor/manager-suite";
import { localWorkManager } from "@conductor/manager-suite/work-manager";
import { SupervisionService } from "@conductor/supervision";
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import { openLocalWorkflowControl } from "@conductor/workflows/local";
import { WorkDispatcher } from "./dispatch.js";
import { type ExecutionOwners, WorkService } from "./index.js";

function configured(name: string) {
  const value = process.env[name];
  if (!value) throw new Error(`Set ${name} for the local work host.`);
  return value;
}

export function openLocalWorkManager() {
  return localWorkManager({
    python: configured("CONDUCTOR_WORK_MANAGER_PYTHON"),
    database: configured("CONDUCTOR_WORK_MANAGER_DATABASE"),
    workspaceId: configured("CONDUCTOR_WORK_MANAGER_WORKSPACE"),
    actorId: configured("CONDUCTOR_WORK_MANAGER_ACTOR"),
  });
}

export async function openLocalWork(owner = openLocalWorkManager()) {
  const scope =
    process.env.CONDUCTOR_WORK_SCOPE ?? configured("CONDUCTOR_WORKFLOW_SCOPE");
  const directory = configured("CONDUCTOR_STATE_DIR");
  const home = process.env.WORKFLOW_RUNNER_HOME;
  if (home && !isAbsolute(home))
    throw new Error("Use an absolute WORKFLOW_RUNNER_HOME.");
  const cleanups: (() => void)[] = [];
  const close = () => {
    for (const cleanup of cleanups.reverse()) cleanup();
  };
  try {
    const configuration = { directory, scope, workManager: owner };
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
    const workspace = process.env.CONDUCTOR_WORKSPACE;
    const manager =
      descriptor && workspace
        ? await ManagerHost.connect(descriptor)
        : undefined;
    let agent: ExecutionOwners["agent"];
    let supervisor: ExecutionOwners["supervisor"];
    let monitor: SupervisionService | undefined;
    if (manager && workspace) {
      const authority = process.env.CONDUCTOR_AUTHORITY;
      const local = {
        owner: manager,
        stateDirectory: directory,
        workspace,
        authority,
      };
      const { scope: managerScope } = await openWorkspaceScope(
        workspace,
        authority,
      );
      const identity = hash([managerScope, manager.routeId]);
      const delegations = await DelegationService.open(local);
      cleanups.push(() => delegations.close());
      agent = { id: `delegate:${identity}`, service: delegations };
      const conversations = await ConversationService.open(local);
      cleanups.push(() => conversations.close());
      const supervision = new SupervisionService({
        directory,
        scope: `supervision:${hash(managerScope)}`,
        conversations,
        observationOwners: { workflows: workflows?.control, delegations },
      });
      cleanups.push(() => supervision.close());
      monitor = supervision;
      supervisor = { id: `supervise:${identity}`, service: supervision };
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
      monitor,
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
