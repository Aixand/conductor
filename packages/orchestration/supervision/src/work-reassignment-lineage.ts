import type {
  openConfiguredWorkManager,
  WorkReassignmentReceipt,
} from "@conductor/manager-suite/work-manager";
import {
  type AutomationOrigin,
  automationOriginSchema,
  canonicalDigest,
  combineAutomationOrigins,
  openPrivateDatabase,
} from "@conductor/operations";
import { SupervisionError } from "./contracts.js";

type Manager = ReturnType<typeof openConfiguredWorkManager>;
type Command = Parameters<Manager["reassign"]>[0];
type Retained = {
  request: string;
  origin: string;
  confirmed: number;
  replacement: string | null;
};

export function openWorkReassignmentLineage(
  directory: string,
  manager: Pick<Manager, "route" | "inspectReassignment">,
) {
  const database = openPrivateDatabase(directory, "work-reassignments.sqlite3");
  try {
    database.pragma("busy_timeout = 5000");
    database.pragma("journal_mode = WAL");
    database.pragma("synchronous = FULL");
    database.exec(`CREATE TABLE IF NOT EXISTS work_reassignment_origins (
      route TEXT NOT NULL, operation TEXT NOT NULL, work_item TEXT NOT NULL,
      request TEXT NOT NULL, origin TEXT NOT NULL,
      confirmed INTEGER NOT NULL DEFAULT 0, replacement TEXT,
      PRIMARY KEY (route, operation), UNIQUE (route, replacement)
    );
    CREATE INDEX IF NOT EXISTS work_reassignment_origins_item
      ON work_reassignment_origins(route, work_item, confirmed);`);
  } catch (error) {
    database.close();
    throw error;
  }
  const byOperation = database.prepare<[string, string], Retained>(`
    SELECT request, origin, confirmed, replacement
    FROM work_reassignment_origins WHERE route = ? AND operation = ?
  `);
  const forAssignment = database.prepare<[string, string, string], Retained>(`
    SELECT request, origin, confirmed, replacement
    FROM work_reassignment_origins WHERE route = ? AND work_item = ?
      AND (replacement = ? OR confirmed = 0)
  `);
  const pin = database.prepare(`INSERT INTO work_reassignment_origins
    (route, operation, work_item, request, origin) VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(route, operation) DO NOTHING`);
  const save = database.prepare(`UPDATE work_reassignment_origins
    SET confirmed = 1, replacement = ?
    WHERE route = ? AND operation = ? AND confirmed = 0`);

  function confirm(command: Command, receipt: WorkReassignmentReceipt) {
    if (
      receipt.operationId !== command.operationId ||
      receipt.workspaceId !== command.workspaceId ||
      receipt.workItemId !== command.workItemId ||
      receipt.assignmentId !== command.assignmentId ||
      receipt.newActorId !== command.newActorId ||
      receipt.expectedWorkVersion !== command.expectedWorkVersion ||
      (receipt.status === "completed" && !receipt.replacementAssignmentId)
    )
      throw new SupervisionError(
        "owner_receipt",
        "Work Manager returned a different reassignment receipt.",
      );
    const replacement =
      receipt.status === "completed" &&
      receipt.replacementAssignmentId !== command.assignmentId
        ? receipt.replacementAssignmentId
        : null;
    database
      .transaction(() => {
        const saved = byOperation.get(manager.route, command.operationId);
        if (!saved) return;
        if (
          canonicalDigest(JSON.parse(saved.request)) !==
            canonicalDigest(command) ||
          (saved.confirmed && saved.replacement !== replacement)
        )
          throw new SupervisionError(
            "owner_receipt",
            "Work Manager returned a different replacement assignment.",
          );
        save.run(replacement, manager.route, command.operationId);
      })
      .immediate();
    return replacement;
  }

  return {
    async dispatch(
      command: Command,
      send: () => Promise<WorkReassignmentReceipt>,
      admit?: () => boolean,
      automationOrigin?: AutomationOrigin,
    ) {
      if (command.expectedWorkVersion === undefined)
        throw new SupervisionError(
          "version_required",
          "Capture the current Work item version before reassignment.",
        );
      const predecessor = await this.assignmentOrigin(
        command.workItemId,
        command.assignmentId,
      );
      const origin = combineAutomationOrigins(automationOrigin, predecessor);
      if (admit?.() === false)
        throw new SupervisionError(
          "authority_revoked",
          "The evaluation lost authority before Work Manager handoff.",
        );
      if (origin) this.retain(command, origin);
      const receipt = await send();
      confirm(command, receipt);
      return receipt;
    },
    retain(command: Command, value: AutomationOrigin) {
      const origin = automationOriginSchema.parse(value);
      database
        .transaction(() => {
          pin.run(
            manager.route,
            command.operationId,
            command.workItemId,
            JSON.stringify(command),
            JSON.stringify(origin),
          );
          const saved = byOperation.get(manager.route, command.operationId);
          if (
            !saved ||
            canonicalDigest(JSON.parse(saved.request)) !==
              canonicalDigest(command) ||
            canonicalDigest(JSON.parse(saved.origin)) !==
              canonicalDigest(origin)
          )
            throw new SupervisionError(
              "conflict",
              "This reassignment already has a different intent or schedule ancestry.",
            );
        })
        .immediate();
    },
    confirm,
    async assignmentOrigin(workItemId: string, assignmentId: string) {
      for (const row of forAssignment.all(
        manager.route,
        workItemId,
        assignmentId,
      )) {
        let replacement = row.replacement;
        if (!row.confirmed) {
          const command = JSON.parse(row.request) as Command;
          const receipt = await manager.inspectReassignment(command);
          if (receipt) replacement = confirm(command, receipt);
        }
        if (replacement === assignmentId)
          return automationOriginSchema.parse(JSON.parse(row.origin));
      }
    },
    close: () => {
      database.close();
    },
  };
}
