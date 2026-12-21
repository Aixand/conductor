import { openConfiguredWorkManager } from "@conductor/manager-suite/work-manager";
import { SupervisionError } from "./contracts.js";
import type { WorkReassignmentOwner } from "./interventions.js";
import { openWorkReassignmentLineage } from "./work-reassignment-lineage.js";

export function localWorkReassignment(
  manager: ReturnType<typeof openConfiguredWorkManager>,
  directory: string,
) {
  const lineage = openWorkReassignmentLineage(directory, manager);
  const command = (input: Parameters<WorkReassignmentOwner["lookup"]>[0]) => {
    const { kind: _, key: _key, owner, ...request } = input;
    if (owner !== manager.route || request.workspaceId !== manager.workspaceId)
      throw new SupervisionError(
        "owner_changed",
        "The reassignment's retained Work Manager owner is unavailable.",
      );
    return request;
  };
  const owner: WorkReassignmentOwner = {
    route: manager.route,
    capture: (input) => manager.reassignmentTarget(input),
    lookup: async (input) => {
      const request = command(input);
      const receipt = await manager.inspectReassignment(request);
      if (receipt) lineage.confirm(request, receipt);
      return receipt;
    },
    dispatch: async (input, admit, automationOrigin) => {
      const request = command(input);
      return lineage.dispatch(
        request,
        () => manager.reassign(request),
        admit,
        automationOrigin,
      );
    },
  };
  return {
    owner,
    workVerification: manager.verification,
    assignmentOrigin: lineage.assignmentOrigin,
    close: lineage.close,
  };
}

export function openLocalWorkReassignment(directory: string) {
  if (process.env.CONDUCTOR_WORK_MANAGER_DATABASE)
    return localWorkReassignment(openConfiguredWorkManager(), directory);
}
