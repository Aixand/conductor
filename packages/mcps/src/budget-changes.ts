import {
  budgetChangeCurrentInput,
  budgetChangeProposal,
  budgetChangeScheduleInput,
  budgetChangeSelection,
  type SentinelPolicy,
} from "@conductor/operations/sentinel";
import type { ToolServer } from "./tool-server.js";
import { tool } from "./tools.js";

export function registerBudgetChanges(
  server: ToolServer,
  policy: SentinelPolicy,
) {
  tool(
    server,
    "get_current_budget_settings",
    "Read the current scope and revision of a controlled budget.",
    budgetChangeCurrentInput,
    (input) => policy.currentBudgetChange(input),
  );
  tool(
    server,
    "propose_budget_adjustment",
    "Request independent review of a budget change against its current revision.",
    budgetChangeProposal,
    (input) => policy.proposeBudgetChange(input),
  );
  tool(
    server,
    "inspect_budget_adjustment",
    "Read the state of an exact scoped budget adjustment.",
    budgetChangeSelection,
    ({ id }) => policy.getBudgetChange(id),
  );
  tool(
    server,
    "schedule_budget_adjustment",
    "Schedule the exact independently approved budget adjustment.",
    budgetChangeScheduleInput,
    ({ id, approval_id }) => policy.scheduleBudgetChange(id, approval_id),
  );
}
