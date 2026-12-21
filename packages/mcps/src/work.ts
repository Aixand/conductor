import { operationKey } from "@conductor/operations";
import {
  acceptWithExceptionSchema,
  changeWorkAssignmentSchema,
  completeWorkSchema,
  escalateBlockerSchema,
  overrideWorkSchema,
  reopenWorkSchema,
  reviewAcceptanceExceptionSchema,
  reviewWorkSchema,
  runWorkSchema,
  syncWorkProgressSchema,
  syncWorkSchema,
  type WorkService,
  workProgressKeySchema,
} from "@conductor/work";
import {
  invokeWorkOperator,
  type localWorkRead,
  workOperatorCommands,
} from "@conductor/work/local";
import { z } from "zod";
import type { ToolServer } from "./tool-server.js";
import { tool, type WithService } from "./tools.js";

type WorkScope = {
  work: WorkService;
  workspaceId: string;
  read: ReturnType<typeof localWorkRead>;
};

export function registerWork(server: ToolServer, use: WithService<WorkScope>) {
  if (process.env.CONDUCTOR_WORK_BINDING_FILE) {
    for (const command of workOperatorCommands) {
      tool<unknown>(
        server,
        command.name,
        command.description,
        command.schema,
        (args) => invokeWorkOperator(command.action, args),
      );
    }
    return;
  }
  const key = z.strictObject({ key: operationKey });
  tool(
    server,
    "run_work_item",
    "Admit eligible assigned work under an exact version and stable request key in the configured workspace.",
    runWorkSchema.omit({ workspaceId: true }),
    (args) =>
      use(({ work, workspaceId }) => work.run({ ...args, workspaceId })),
  );
  tool(
    server,
    "inspect_work_attempt",
    "Read the retained Work attempt and exact linked execution receipt.",
    key,
    ({ key }) =>
      use(({ work, read }) =>
        read("attempt", key, {}, () => work.inspect(key)),
      ),
  );
  tool(
    server,
    "review_work_attempt",
    "Page the acceptance criteria and evidence for a retained Work attempt.",
    reviewWorkSchema,
    (args) => use(({ work }) => work.review(args)),
  );
  tool(
    server,
    "sync_work_result",
    "Reconcile the owner's result and submit an eligible result to Work Manager.",
    syncWorkSchema,
    (args) => use(({ work }) => work.sync(args)),
  );
  tool(
    server,
    "sync_work_progress",
    "Write progress for an exact Work attempt under its current Work Manager version.",
    syncWorkProgressSchema,
    (args) => use(({ work }) => work.syncProgress(args)),
  );
  tool(
    server,
    "inspect_work_progress",
    "Read one retained progress report and its owner disposition.",
    workProgressKeySchema,
    (args) =>
      use(({ work, read }) =>
        read("progress", args.key, { report_key: args.reportKey }, () =>
          work.inspectProgress(args),
        ),
      ),
  );
  tool(
    server,
    "complete_work_item",
    "Apply an existing accepted Work Manager outcome and completion decision.",
    completeWorkSchema,
    (args) => use(({ work }) => work.complete(args)),
  );
  tool(
    server,
    "reopen_work_item",
    "Request privileged reopening of a completed work item at its exact version and current acceptance.",
    reopenWorkSchema,
    (args) => use(({ work }) => work.reopen(args)),
  );
  tool(
    server,
    "override_work_item",
    "Request a governed blocker waiver, disposition override, or assignment-policy exception.",
    overrideWorkSchema,
    (args) => use(({ work }) => work.overrideWork(args)),
  );
  tool(
    server,
    "change_work_assignment",
    "Assign or replace a Work Manager assignee under the exact current work and assignment versions.",
    changeWorkAssignmentSchema,
    (args) => use(({ work }) => work.changeAssignment(args)),
  );
  tool(
    server,
    "review_work_acceptance_exception",
    "Read the exact assessed Work Manager outcome and verification state eligible for exception review.",
    reviewAcceptanceExceptionSchema,
    (args) => use(({ work }) => work.reviewAcceptanceException(args)),
  );
  tool(
    server,
    "accept_work_outcome_with_exception",
    "Request independent review of an exception for the exact Work Manager assessment and item version.",
    acceptWithExceptionSchema,
    (args) => use(({ work }) => work.acceptWithException(args)),
  );
  tool(
    server,
    "escalate_work_blocker",
    "Escalate a current blocker through the approved supervisor assignment.",
    escalateBlockerSchema,
    (args) => use(({ work }) => work.escalateBlocker(args)),
  );
}
