import type { SuiteOperationTransport } from "@conductor/conversation/suite-stdio";
import {
  workManagerBinding,
  workReassignmentReceiptSchema,
  workReassignmentTargetSchema,
} from "@conductor/manager-suite/work-manager";
import { SupervisionError } from "./contracts.js";
import type { WorkReassignmentOwner } from "./interventions.js";
import { openWorkReassignmentLineage } from "./work-reassignment-lineage.js";

type Input = Parameters<WorkReassignmentOwner["lookup"]>[0];

export function suiteWorkReassignment(
  directory: string,
  request: SuiteOperationTransport["request"],
): WorkReassignmentOwner {
  const inspect = async (input: Record<string, unknown>) =>
    workReassignmentReceiptSchema
      .nullable()
      .parse(await request("supervision-work-reassignment-status", input));

  // The embedded bridge authenticates the retained grant. Standalone Work
  // must also be able to reconcile the same receipt after a lost reply.
  function open(input: Input) {
    const database = process.env.SUITE_WORK_MANAGER_DATABASE;
    const workspaceId = process.env.SUITE_WORK_MANAGER_WORKSPACE?.toLowerCase();
    const actorId = process.env.SUITE_WORK_MANAGER_ACTOR?.toLowerCase();
    if (
      !database ||
      !actorId ||
      !workspaceId ||
      workspaceId !== input.workspaceId
    )
      throw new SupervisionError(
        "owner_changed",
        "Restore the configured Suite Work Manager before reassignment.",
      );
    const binding = () =>
      workManagerBinding({ database, workspaceId, actorId }).route;
    const route = binding();
    const check = () => {
      if (binding() !== route)
        throw new SupervisionError(
          "owner_changed",
          "The Work Manager database changed during reassignment.",
        );
    };
    const { kind: _kind, key: _key, owner, ...command } = input;
    const lineage = openWorkReassignmentLineage(directory, {
      route,
      inspectReassignment: async (prior) => {
        const receipt = await inspect({ ...prior, owner });
        check();
        return receipt;
      },
    });
    return { lineage, command, check };
  }

  return {
    capture: async (selection, owner) =>
      workReassignmentTargetSchema.parse(
        await request("supervision-work-reassignment-target", {
          ...selection,
          owner,
        }),
      ),
    async lookup(input) {
      const { lineage, command, check } = open(input);
      try {
        const receipt = await inspect(input);
        check();
        if (receipt) lineage.confirm(command, receipt);
        return receipt;
      } finally {
        lineage.close();
      }
    },
    async dispatch(input, admit, origin) {
      const { lineage, command, check } = open(input);
      try {
        return await lineage.dispatch(
          command,
          async () => {
            check();
            const receipt = workReassignmentReceiptSchema.parse(
              await request("supervision-work-reassignment", input, true),
            );
            check();
            return receipt;
          },
          admit,
          origin,
        );
      } finally {
        lineage.close();
      }
    },
  };
}
