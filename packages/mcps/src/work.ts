import { operationKey } from "@conductor/operations";
import {
  completeWorkSchema,
  escalateBlockerSchema,
  reviewWorkSchema,
  runWorkSchema,
  syncWorkProgressSchema,
  syncWorkSchema,
  type WorkService,
  workProgressKeySchema,
} from "@conductor/work";
import type { McpServer } from "@modelcontextprotocol/server";
import { z } from "zod";
import { tool, type WithService } from "./tools.js";

type WorkScope = { work: WorkService; workspaceId: string };

export function registerWork(server: McpServer, use: WithService<WorkScope>) {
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
    ({ key }) => use(({ work }) => work.inspect(key)),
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
    (args) => use(({ work }) => work.inspectProgress(args)),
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
    "escalate_work_blocker",
    "Escalate a current blocker through the approved supervisor assignment.",
    escalateBlockerSchema,
    (args) => use(({ work }) => work.escalateBlocker(args)),
  );
}
