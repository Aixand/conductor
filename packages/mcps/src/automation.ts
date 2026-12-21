import {
  type AutomationService,
  createAutomationSchema,
  reviseAutomationSchema,
} from "@conductor/automation";
import { z } from "zod";
import type { ToolServer } from "./tool-server.js";
import { tool, type WithService } from "./tools.js";

const target = z.strictObject({ id: z.uuid() });
const revision = target.extend({ expectedRevision: z.int().positive() });
const limit = z.int().min(1).max(100).optional();

export function registerAutomation(
  server: ToolServer,
  use: WithService<AutomationService>,
) {
  tool(
    server,
    "create_automation_schedule",
    "Create a timer or event rule for an authorized automation target. Reuse the original key after an uncertain reply.",
    createAutomationSchema,
    (args) => use((service) => service.createAuthorized(args)),
  );
  tool(
    server,
    "revise_automation_schedule",
    "Change an automation at its expected revision.",
    reviseAutomationSchema,
    (args) => use((service) => service.reviseAuthorized(args)),
  );
  tool(
    server,
    "inspect_automation_schedule",
    "Read the retained schedule, rule and one page of occurrence decisions and receipts.",
    target.extend({ after: z.int().nonnegative().optional(), limit }),
    ({ id, after, limit }) =>
      use((service) => service.inspectAuthorized(id, after, limit)),
  );
  tool(
    server,
    "list_automation_schedules",
    "Page through schedules owned by the configured scope.",
    z.strictObject({ after: z.uuid().optional(), limit }),
    ({ after, limit }) =>
      use((service) => service.listAuthorized(after, limit)),
  );
  tool(
    server,
    "set_automation_enabled",
    "Change whether this schedule admits new occurrences under its current revision.",
    revision.extend({ enabled: z.boolean() }),
    ({ id, expectedRevision, enabled }) =>
      use((service) =>
        service.setEnabledAuthorized(id, expectedRevision, enabled),
      ),
  );
  tool(
    server,
    "cancel_automation_schedule",
    "Stop future admissions from this schedule. Use the execution owner's controls for work already accepted.",
    revision,
    ({ id, expectedRevision }) =>
      use((service) => service.cancelAuthorized(id, expectedRevision)),
  );
}
