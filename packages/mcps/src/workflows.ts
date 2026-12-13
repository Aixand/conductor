import { createHash } from "node:crypto";
import { isAbsolute, join } from "node:path";
import {
  operationPageSchema,
  operationWaitTimeout,
  waitForObservation,
} from "@conductor/operations";
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import {
  workflowAmendmentSchema,
  workflowEditSchema,
  workflowSubmissionSchema,
} from "@conductor/workflows";
import { openLocalWorkflowControl } from "@conductor/workflows/local";
import { McpServer } from "@modelcontextprotocol/server";
import { z } from "zod";
import { startStdio, tool } from "./tools.js";

const scope = process.env.CONDUCTOR_WORKFLOW_SCOPE;
const directory = process.env.CONDUCTOR_STATE_DIR;
const home = process.env.WORKFLOW_RUNNER_HOME;
const humanResponder = process.env.CONDUCTOR_WORKFLOW_RESPONDER;
if (
  !scope ||
  !directory ||
  !home ||
  !isAbsolute(directory) ||
  !isAbsolute(home)
) {
  throw new Error(
    "Set CONDUCTOR_WORKFLOW_SCOPE, CONDUCTOR_STATE_DIR, and WORKFLOW_RUNNER_HOME for the workflow MCP host.",
  );
}
const definitionsHome = process.env.CONDUCTOR_WORKFLOW_DEFINITIONS_HOME;
const irCliPath = process.env.CONDUCTOR_IR_CLI;
const definitions =
  definitionsHome && irCliPath
    ? openLocalWorkflowDefinitions({
        directory: definitionsHome,
        scope,
        irCliPath,
      })
    : undefined;
const route =
  process.env.CONDUCTOR_WORKFLOW_ROUTE ??
  createHash("sha256").update(home).digest("hex");
const { control, close } = openLocalWorkflowControl({
  scope,
  humanResponder,
  directory,
  route: { id: route, socket: join(home, "runner.sock") },
  definitions,
});
process.once("exit", () => {
  close();
  definitions?.close();
});

const key = z.string().min(1).max(256);
const selection = z.strictObject({ key });
const submission = z.strictObject({
  key,
  workflow: z.unknown().optional(),
  reference: z.unknown().optional(),
  inputs: z.unknown().optional(),
  metadata: z.unknown().optional(),
});

async function invoke(run: () => Promise<unknown>) {
  try {
    const value = await run();
    const data =
      value && typeof value === "object" && !Array.isArray(value)
        ? (value as Record<string, unknown>)
        : { result: value };
    return {
      content: [{ type: "text" as const, text: JSON.stringify(data) }],
      structuredContent: data,
    };
  } catch (error) {
    const known =
      error instanceof Error &&
      "code" in error &&
      typeof error.code === "string";
    const data = {
      code: known
        ? error.code
        : error instanceof z.ZodError
          ? "request"
          : "workflow_error",
      message: known
        ? error.message
        : "The workflow request could not be completed.",
    };
    return {
      isError: true,
      content: [{ type: "text" as const, text: JSON.stringify(data) }],
      structuredContent: data,
    };
  }
}

startStdio(
  () => {
    const server = new McpServer({
      name: "conductor-workflows",
      version: "0.1.0",
    });
    server.registerTool(
      "workflow_capabilities",
      {
        description:
          "Read the configured Runner route's protocol and execution capabilities.",
        inputSchema: z.strictObject({}),
      },
      () => invoke(() => control.health()),
    );
    tool(
      server,
      "list_workflow_operations",
      "Page through recorded workflow submission references for this scope and Runner route.",
      operationPageSchema,
      (args) => control.listOperations(args),
    );
    tool(
      server,
      "wait_for_workflow",
      "Wait for an exact workflow job to settle until the requested deadline.",
      selection.extend({ timeoutMs: operationWaitTimeout }),
      ({ key, timeoutMs }) =>
        waitForObservation(
          () => control.status(key),
          (current) =>
            current === null ||
            (current.settled && current.state !== "uncertain"),
          timeoutMs,
        ),
    );
    server.registerTool(
      "submit_workflow",
      {
        description:
          "Submit one workflow artifact or exact definition reference. Keep the original key to recover the job.",
        inputSchema: submission,
      },
      (args) =>
        invoke(() => control.submit(workflowSubmissionSchema.parse(args))),
    );
    for (const [name, description, action] of [
      [
        "inspect_workflow",
        "Inspect the retained job by its original submission key.",
        (key: string) => control.inspect(key),
      ],
      [
        "workflow_status",
        "Read current state and cancellation status by the original submission key.",
        (key: string) => control.status(key),
      ],
      [
        "get_workflow_result",
        "Read the retained result of the exact workflow job.",
        (key: string) => control.result(key),
      ],
      [
        "cancel_workflow",
        "Cancel a workflow or block its pending submission under the original key.",
        (key: string) => control.cancel(key),
      ],
      [
        "get_workflow_plan",
        "Read the job's current effective plan and revision.",
        (key: string) => control.plan(key),
      ],
      [
        "hold_workflow",
        "Hold admission of new steps in a mutable workflow.",
        (key: string) => control.hold(key),
      ],
      [
        "release_workflow",
        "Release a hold on a mutable workflow.",
        (key: string) => control.release(key),
      ],
      [
        "resume_workflow",
        "Ask Runner to reconcile an uncertain workflow under its existing identity.",
        (key: string) => control.resume(key),
      ],
      [
        "list_workflow_continuations",
        "Read continuations registered for the exact parent job.",
        (key: string) => control.continuations(key),
      ],
    ] as const) {
      server.registerTool(
        name,
        { description, inputSchema: selection },
        ({ key }) => invoke(() => action(key)),
      );
    }
    server.registerTool(
      "read_workflow_events",
      {
        description:
          "Read one page of retained workflow events using the original submission key and Runner cursor.",
        inputSchema: selection.extend({
          after: z.int().nonnegative().optional(),
          limit: z.int().min(1).max(500).optional(),
        }),
      },
      ({ key, ...page }) => invoke(() => control.events(key, page)),
    );
    server.registerTool(
      "enable_workflow_edits",
      {
        description: "Enable guarded edits on an eligible workflow job.",
        inputSchema: selection.extend({
          editKey: key,
          authoring: z.unknown().optional(),
          groups: z.record(z.string(), z.array(z.string())).optional(),
          identities: z.record(z.string(), z.string()).optional(),
        }),
      },
      ({ key, editKey, ...edits }) =>
        invoke(() =>
          control.enableEdits(
            key,
            workflowEditSchema.parse({ key: editKey, ...edits }),
          ),
        ),
    );
    server.registerTool(
      "read_workflow_human_waits",
      {
        description:
          "Read retained operator approval requests and decisions for a workflow and its subworkflows.",
        inputSchema: selection.extend({
          after: z.int().nonnegative().optional(),
          limit: z.int().min(1).max(500).optional(),
        }),
      },
      ({ key, ...page }) => invoke(() => control.humanWaits(key, page)),
    );
    if (humanResponder) {
      server.registerTool(
        "answer_workflow_human_wait",
        {
          description:
            "Record the authorized operator's approval or rejection of an exact workflow wait.",
          inputSchema: selection.extend({
            waitId: key,
            responseKey: z.string().min(1).max(128),
            decision: z.enum(["approve", "reject"]),
            comment: z.string().max(2000).optional(),
          }),
        },
        ({ key, waitId, responseKey, ...answer }) =>
          invoke(() =>
            control.answerHumanWait(key, waitId, {
              key: responseKey,
              ...answer,
            }),
          ),
      );
    }
    server.registerTool(
      "amend_workflow",
      {
        description: "Amend a mutable workflow at its expected revision.",
        inputSchema: selection.extend({
          amendmentKey: key,
          expectedRevision: z.int().positive(),
          workflow: z.unknown(),
          authoring: z.unknown().optional(),
        }),
      },
      ({ key, amendmentKey, expectedRevision, ...payload }) =>
        invoke(() =>
          control.amend(
            key,
            workflowAmendmentSchema.parse({
              key: amendmentKey,
              expected_revision: expectedRevision,
              ...payload,
            }),
          ),
        ),
    );
    server.registerTool(
      "continue_workflow",
      {
        description:
          "Register a success-gated continuation using a stable registration key and an exact target.",
        inputSchema: z.strictObject({
          key,
          registrationKey: key,
          target: submission,
          inputMap: z.record(z.string(), z.string()).optional(),
        }),
      },
      ({ key, registrationKey, target, inputMap }) =>
        invoke(() =>
          control.continue(key, {
            key: registrationKey,
            target: workflowSubmissionSchema.parse(target),
            input_map: inputMap,
          }),
        ),
    );
    server.registerTool(
      "cancel_workflow_continuation",
      {
        description: "Cancel a continuation belonging to this parent workflow.",
        inputSchema: selection.extend({ id: key }),
      },
      ({ key, id }) => invoke(() => control.cancelContinuation(key, id)),
    );
    return server;
  },
  10 * 1024 * 1024,
);
