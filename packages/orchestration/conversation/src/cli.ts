import { ManagerHostError } from "@conductor/manager-suite";
import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { z } from "zod";
import { commandInputs, commands, executeCommand } from "./commands.js";
import { ConversationError, FundedProviderWait } from "./index.js";
import { openLocalConversationService } from "./local.js";
import {
  admitManagerNativeDispatch,
  authorizeManagerNativeCommand,
} from "./manager-native-admission.js";
import { suiteChatControl } from "./suite-chat-control.js";
import { authorizeSuiteConversationRead } from "./suite-conversation-read.js";
import { coordinateSuiteOperation } from "./suite-operation.js";
import { SuiteOperationStdio } from "./suite-operation-stdio.js";
import { authorizeSuiteSessionTranscript } from "./suite-session-transcript.js";
import { authorizeSuiteTaskTools } from "./suite-task-tools.js";
import { authorizeSuiteTerminalRead } from "./suite-terminal-read.js";
import {
  executeTurnPayerCommand,
  turnPayerCommands,
} from "./turn-payer-commands.js";

import { suitePayerTransfers } from "./turn-spend.js";

const usage = `Usage: pnpm conversation <${[
  ...Object.keys(commandInputs),
  "turn-payer-enroll",
  "turn-payer-status",
  "turn-payer-transfer-propose",
  "turn-payer-transfer-accept",
  "turn-payer-transfer-apply",
].join("|")}>

Supply one JSON object on stdin. Configure CONDUCTOR_MANAGER_DESCRIPTOR,
CONDUCTOR_STATE_DIR, and CONDUCTOR_WORKSPACE in the environment.`;

async function readRequest() {
  const input: Buffer[] = [];
  let size = 0;
  for await (const bytes of process.stdin) {
    const chunk = Buffer.from(bytes);
    size += chunk.length;
    if (size > 1024 * 1024) {
      throw new ConversationError(
        "validation",
        "The input exceeds the request limit.",
      );
    }
    input.push(chunk);
  }
  try {
    const data = z
      .record(z.string(), z.unknown())
      .parse(JSON.parse(Buffer.concat(input).toString("utf8")));
    return data;
  } catch {
    throw new ConversationError(
      "validation",
      "Provide a JSON object matching the command input.",
    );
  }
}

const name = process.argv[2];
if (!name || name === "--help") {
  console.log(usage);
} else {
  const projectRelay =
    Boolean(process.env.CONDUCTOR_CONNECT_ROUTE) &&
    (Object.hasOwn(commandInputs, name) ||
      name === "suite-project-turn-settle" ||
      name === "suite-project-queue-next" ||
      name === "suite-project-queue-release" ||
      name === "suite-project-payer");
  const suiteStdio =
    (projectRelay ||
      name === "suite-operation" ||
      name === "suite-chat-control") &&
    process.argv[3] === "--stdio-relay-v1"
      ? new SuiteOperationStdio(process.stdin, process.stdout)
      : undefined;
  try {
    const data = await (suiteStdio ? suiteStdio.readInput() : readRequest());
    if (name === "suite-operation") {
      const outcome = await coordinateSuiteOperation(data, suiteStdio);
      if (suiteStdio) await suiteStdio.writeResult(outcome);
      else console.log(JSON.stringify(outcome));
    } else if (name === "suite-chat-control") {
      const outcome = await suiteChatControl(data, suiteStdio);
      if (suiteStdio) await suiteStdio.writeResult(outcome);
      else console.log(JSON.stringify(outcome));
    } else if (name === "manager-native-dispatch") {
      console.log(JSON.stringify(await admitManagerNativeDispatch(data)));
    } else if (name === "manager-native-admission") {
      console.log(JSON.stringify(await authorizeManagerNativeCommand(data)));
    } else if (name === "suite-conversation-read") {
      console.log(JSON.stringify(await authorizeSuiteConversationRead(data)));
    } else if (name === "suite-terminal-read") {
      console.log(JSON.stringify(await authorizeSuiteTerminalRead(data)));
    } else if (name === "suite-task-tools") {
      console.log(JSON.stringify(await authorizeSuiteTaskTools(data)));
    } else if (name === "suite-session-transcript") {
      console.log(JSON.stringify(await authorizeSuiteSessionTranscript(data)));
    } else if (
      suiteStdio &&
      projectRelay &&
      (name === "suite-project-queue-next" ||
        name === "suite-project-queue-release")
    ) {
      const service = await openLocalConversationService({
        projectRelay: suiteStdio.connect.bind(suiteStdio),
      });
      try {
        if (name === "suite-project-queue-next") {
          z.strictObject({}).parse(data);
          await suiteStdio.writeResult({ target: service.nextProjectQueue() });
        } else {
          const target = z
            .strictObject({
              conversationId: z.uuid(),
              queueOperationId: z.string().min(1).max(256),
              leaseKey: z.uuid(),
            })
            .parse(data);
          await service.reconcileProjectTurns("", true);
          await suiteStdio.writeResult(await service.reconcileQueue(target));
        }
      } finally {
        service.close();
      }
    } else if (name === "suite-project-payer" && suiteStdio && projectRelay) {
      const request = z
        .union([
          suitePayerTransfers,
          z.strictObject({
            action: z.enum(["owner", "enroll", "status", "estimates"]),
            after: z.string().min(1).max(256).optional(),
            conversationId: z.uuid(),
          }),
        ])
        .parse(data);
      const { action, conversationId } = request;
      z.uuid().parse(conversationId);
      const after = "after" in request ? request.after : undefined;
      const operator = process.env.CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN;
      if (
        process.env.CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED !== "1" ||
        (action === "enroll" && !operator) ||
        (action !== "estimates" && after !== undefined) ||
        (action === "estimates" &&
          !process.env.CONDUCTOR_SENTINEL_TURN_ESTIMATE_SOURCE)
      )
        throw new ConversationError(
          "configuration",
          "Configure the paired project payer and enrollment authority.",
        );
      const service = await openLocalConversationService({
        projectRelay: suiteStdio.connect.bind(suiteStdio),
      });
      try {
        if (
          request.action === "payer-transfer-propose" ||
          request.action === "payer-transfer-accept" ||
          request.action === "payer-transfer-apply"
        ) {
          await suiteStdio.writeResult(
            await service.transferProjectPayer(request, operator),
          );
        } else if (action === "estimates") {
          await suiteStdio.writeResult(
            await service.projectPayerEstimates(conversationId, after),
          );
        } else if (action === "owner") {
          await suiteStdio.writeResult(
            await service.describeProjectPayer(conversationId),
          );
        } else {
          const result =
            action === "enroll" && operator
              ? await service.enrollTurnPayer(conversationId, operator)
              : await service.inspectTurnPayer(conversationId);
          if (!result)
            throw new ConversationError(
              "turn_payer_unavailable",
              "The paired project payer is unavailable.",
            );
          await suiteStdio.writeResult({
            payer_revision: result.payer_revision,
          });
        }
      } finally {
        service.close();
      }
    } else if (name.startsWith("turn-payer-")) {
      const request = turnPayerCommands.parse({ ...data, name });
      console.log(JSON.stringify(await executeTurnPayerCommand(request)));
    } else {
      const settlement =
        projectRelay && suiteStdio && name === "suite-project-turn-settle";
      const sweep = settlement
        ? z
            .strictObject({
              external: z.literal(true).optional(),
              after: z
                .string()
                .regex(/^turn-[0-9a-f]{64}$/u)
                .optional(),
            })
            .parse(data)
        : undefined;
      const request = settlement
        ? undefined
        : commands.parse({ ...data, name });
      const service = await openLocalConversationService(
        suiteStdio
          ? { projectRelay: suiteStdio.connect.bind(suiteStdio) }
          : undefined,
      );
      try {
        if (
          projectRelay &&
          (request?.name === "send" ||
            request?.name === "steer" ||
            request?.name === "queue-dispatch")
        )
          await service.reconcileProjectTurns("", true);
        const outcome = request
          ? await executeCommand(service, request)
          : sweep?.external
            ? await service.reconcileProjectContinuations(sweep.after)
            : await service.reconcileProjectTurns(sweep?.after);
        if (suiteStdio) await suiteStdio.writeResult(outcome);
        else console.log(JSON.stringify(outcome));
      } finally {
        service.close();
      }
    }
  } catch (error) {
    const known =
      error instanceof ConversationError ||
      error instanceof ManagerHostError ||
      error instanceof SentinelPolicyError;
    const invalid = error instanceof z.ZodError;
    console.error(
      JSON.stringify({
        code: known
          ? error.code
          : invalid
            ? "validation"
            : "conversation_error",
        message: known
          ? error.message
          : invalid
            ? "The request is invalid."
            : "The local request could not be completed.",
        ...(error instanceof FundedProviderWait && {
          retryAfterSeconds: error.retryAfterSeconds,
        }),
        ...(error instanceof SentinelPolicyError
          ? {
              decisionId: error.decision?.decision_id,
              approvalId: error.decision?.approval_id,
              estimateSubject: error.decision?.estimate_subject,
            }
          : {}),
      }),
    );
    process.exitCode = 1;
  } finally {
    suiteStdio?.close();
  }
}
