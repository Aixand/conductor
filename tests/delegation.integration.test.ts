import { execFileSync, spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it } from "vitest";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { delegationReportSource } from "../packages/orchestration/automation-host/dist/targets.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import { delegationOperations } from "../packages/orchestration/operation-management/dist/sources.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;

it.skipIf(!python || !suite || process.platform === "win32")(
  "recovers delegated Carrier reports and delivers one notification to the recorded parent",
  async () => {
    if (!python || !suite) throw new Error("Configure the Suite fixture.");
    const stateDirectory = await mkdtemp(join(tmpdir(), "conductor-task-"));
    const fixture = fileURLToPath(
      new URL("./fixtures/manager-host.py", import.meta.url),
    );
    const child = spawn(python, ["-B", fixture, suite, "--delegation"], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const closed = new Promise<number | null>((resolve, reject) => {
      child.once("close", resolve);
      child.once("error", reject);
    });
    const lines = createInterface({ input: child.stdout })[
      Symbol.asyncIterator
    ]();
    async function next() {
      const line = await lines.next();
      if (line.done)
        throw new Error("The delegation host exited unexpectedly.");
      return JSON.parse(line.value);
    }
    async function signal(command: string) {
      child.stdin.write(`${command}\n`);
      const observed = await next();
      expect(observed.command).toBe(command);
      return observed.launches;
    }
    async function agentTool(
      assignmentId: string,
      taskTool: string,
      args: Record<string, unknown> = {},
    ) {
      child.stdin.write(
        `${JSON.stringify({ assignmentId, taskTool, args })}\n`,
      );
      return next();
    }

    try {
      const { descriptor, workspace } = await next();
      const owner = await ManagerHost.connect(descriptor, 5000);
      const options = { owner, stateDirectory, workspace };
      const env = {
        CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
        CONDUCTOR_WORKSPACE: workspace,
        CONDUCTOR_STATE_DIR: stateDirectory,
      };
      const parent = await ConversationService.open(options);
      const launch = {
        operationId: "start-parent",
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
      } as const;
      let parentConversationId: string;
      try {
        const started = await parent.start(launch);
        expect(started.status).toBe("completed");
        if (!started.conversationId)
          throw new Error("Parent conversation was unavailable.");
        parentConversationId = started.conversationId;
      } finally {
        parent.close();
      }

      const { operationId: _, ...target } = launch;
      const assignment = {
        ...target,
        operationId: "assign-once",
        parentConversationId,
        objective: "Produce a short status report.",
      };
      const first = await DelegationService.open(options);
      let assignmentId: string;
      let attemptId: string;
      try {
        await expect(
          first.assign({ ...assignment, cwd: ".." }),
        ).rejects.toMatchObject({ code: "workspace_scope" });
        await expect(
          first.assign({
            ...assignment,
            parentConversationId: "unknown-parent",
          }),
        ).rejects.toMatchObject({ code: "not_found" });
        expect(await signal("drop-assignment-receipt")).toBe(1);
        expect(await first.assign(assignment)).toMatchObject({
          status: "uncertain",
          assignmentId: null,
        });
        const recovered = await first.inspectOperation(assignment.operationId);
        expect(recovered).toMatchObject({
          status: "completed",
          parentConversationId,
          childConversationId: expect.any(String),
          turnId: expect.any(String),
        });
        if (!recovered.assignmentId || !recovered.attemptId)
          throw new Error("The assignment binding was unavailable.");
        ({ assignmentId, attemptId } = recovered);
        expect(await first.assign(assignment)).toEqual(recovered);
        await expect(
          first.assign({ ...assignment, objective: "Changed instructions" }),
        ).rejects.toMatchObject({ code: "conflict" });
      } finally {
        first.close();
      }

      const cli = fileURLToPath(
        new URL(
          "../packages/orchestration/delegation/dist/cli.js",
          import.meta.url,
        ),
      );
      const readCli = () =>
        JSON.parse(
          execFileSync(process.execPath, [cli, "result"], {
            env: { ...process.env, ...env },
            input: JSON.stringify({ assignmentId }),
            encoding: "utf8",
            timeout: 5000,
          }),
        );
      await expect.poll(readCli, { timeout: 5000 }).toMatchObject({
        assignmentId,
        attemptId,
        status: "completed",
        result: {
          outcome: "completed",
          report: expect.stringContaining("Produce a short status report."),
          carrierMessageId: expect.any(Number),
          acknowledged: false,
        },
      });
      const accepted = readCli();
      expect(await signal("restart")).toBe(2);
      expect(await signal("resume-acknowledgments")).toBe(2);
      const service = await DelegationService.open(options);
      try {
        await expect
          .poll(() => service.result(assignmentId), { timeout: 5000 })
          .toEqual({
            ...accepted,
            result: { ...accepted.result, acknowledged: true },
          });
        const page = await service.events({ assignmentId });
        const operations = new OperationManagement({
          directory: stateDirectory,
          scope: "activity:delegation",
          sources: [delegationOperations(service)],
        });
        try {
          const assignment = operations
            .list({ kind: "delegation" })
            .operations.find((entry) =>
              entry.links.some(({ target }) => target.id === assignmentId),
            );
          if (!assignment)
            throw new Error("Expected the recorded assignment attempt.");
          expect(await operations.result({ id: assignment.id })).toMatchObject({
            operation: { phase: "completed", settled: true },
            result: {
              result: {
                carrierMessageId: accepted.result.carrierMessageId,
                acknowledged: true,
              },
            },
          });
        } finally {
          operations.close();
        }
        expect(page.events).toEqual([
          {
            type: "task.result.accepted",
            sequence: page.nextAfter,
            attemptId,
            carrierMessageId: accepted.result.carrierMessageId,
            outcome: "completed",
          },
        ]);
        expect(
          await service.events({ assignmentId, afterSequence: page.nextAfter }),
        ).toMatchObject({ events: [], nextAfter: page.nextAfter });
        const source = delegationReportSource(service);
        const binding = source.validate({
          kind: "delegation-report",
          reference: assignmentId,
          input: { attemptId },
        });
        const report = await source.observe(binding, null);
        expect(report).toEqual({
          checkpoint: String(accepted.result.carrierMessageId),
          events: [
            {
              id: String(accepted.result.carrierMessageId),
              lineage: [],
              data: {
                assignmentId,
                attemptId,
                outcome: "completed",
                report: accepted.result.report,
                carrierMessageId: accepted.result.carrierMessageId,
              },
            },
          ],
        });
        expect(await source.observe(binding, report.checkpoint)).toEqual({
          checkpoint: report.checkpoint,
          events: [],
        });
        await expect(
          source.observe(
            { ...binding, input: { attemptId: "unrelated" } },
            null,
          ),
        ).rejects.toMatchObject({ code: "owner_receipt" });
        const outsider = await DelegationService.open({
          ...options,
          authority: "other-project",
        });
        try {
          await expect(outsider.inspect(assignmentId)).rejects.toMatchObject({
            code: "not_found",
          });
          await expect(outsider.result(assignmentId)).rejects.toMatchObject({
            code: "not_found",
          });
          await expect(
            outsider.notifyParent(assignmentId),
          ).rejects.toMatchObject({
            code: "not_found",
          });
          await expect(outsider.events({ assignmentId })).rejects.toMatchObject(
            { code: "not_found" },
          );
          await expect(
            outsider.inspectOperation(assignment.operationId),
          ).rejects.toMatchObject({ code: "not_found" });
        } finally {
          outsider.close();
        }
        await signal("reject-report-channel");
        expect(
          await service.assign({
            ...assignment,
            operationId: "blocked-channel",
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "carrier_unavailable" },
        });
        expect(await signal("resume-acknowledgments")).toBe(2);

        const unreported = await service.assign({
          ...assignment,
          operationId: "no-report",
          objective: "no-report",
        });
        const unreportedId = unreported.assignmentId;
        if (!unreportedId)
          throw new Error("The second assignment binding was unavailable.");
        await expect
          .poll(() => service.inspect(unreportedId), { timeout: 5000 })
          .toMatchObject({
            status: "awaiting_report",
            executionOutcome: "completed",
            reportAccepted: false,
          });
        expect(await service.result(unreportedId)).toMatchObject({
          result: null,
        });

        const group = {
          operationId: "parallel-reports",
          parentConversationId,
          peerMessaging: true,
          concurrency: 2,
          assignments: [
            { ...target, objective: "Report from the first group member." },
            { ...target, objective: "Report from the second group member." },
            { ...target, objective: "Out-of-scope launch", cwd: ".." },
          ],
        };
        const admitted = await service.assignGroup(group);
        expect(admitted.admissionStatus).toBe("completed");
        expect(admitted.members.map(({ status }) => status)).toEqual([
          "completed",
          "completed",
          "failed",
        ]);
        expect(await signal("startup-peak")).toBe(2);
        expect(await service.assignGroup(group)).toEqual(admitted);
        expect(
          await service.waitGroup({
            groupId: group.operationId,
            timeoutMs: 7000,
          }),
        ).toMatchObject({ timedOut: false });
        const collected = await service.collectGroup({
          groupId: group.operationId,
        });
        expect(collected.members).toMatchObject([
          { result: { report: expect.stringContaining("first group member") } },
          {
            result: { report: expect.stringContaining("second group member") },
          },
          {
            admission: { status: "failed", error: { code: "workspace_scope" } },
            result: null,
          },
        ]);

        const [sender, recipient] = admitted.members;
        if (
          !sender?.assignmentId ||
          !sender.attemptId ||
          !recipient?.assignmentId ||
          !recipient.attemptId ||
          !recipient.childConversationId
        ) {
          throw new Error("The peer assignment bindings were unavailable.");
        }
        const peerKey = {
          groupId: group.operationId,
          operationId: "peer-handoff",
        };
        expect(await agentTool(sender.assignmentId, "list_task_peers")).toEqual(
          {
            result: {
              peers: [
                {
                  task_id: recipient.assignmentId,
                  attempt_id: recipient.attemptId,
                },
              ],
            },
          },
        );
        const published = await agentTool(
          sender.assignmentId,
          "send_task_peer_message",
          {
            recipient_task_id: recipient.assignmentId,
            recipient_attempt_id: recipient.attemptId,
            operation_id: "carrier-review",
            text: "The report is ready to review in Carrier.",
          },
        );
        expect(published).toMatchObject({
          result: {
            status: "published",
            carrier_message_id: expect.any(Number),
          },
        });
        expect(await agentTool(unreportedId, "list_task_peers")).toMatchObject({
          error: { code: "unauthorized" },
        });
        const peer = {
          ...peerKey,
          senderAssignmentId: sender.assignmentId,
          senderAttemptId: sender.attemptId,
          recipientAssignmentId: recipient.assignmentId,
          recipientAttemptId: recipient.attemptId,
          text: "The first draft is ready to review.",
        };
        await expect(
          service.sendPeerMessage({
            ...peer,
            recipientAttemptId: "wrong-attempt",
          }),
        ).rejects.toMatchObject({ code: "conflict" });
        await expect(
          service.sendPeerMessage({
            ...peer,
            recipientAssignmentId: unreportedId,
          }),
        ).rejects.toMatchObject({ code: "not_found" });
        const otherScope = await DelegationService.open({
          ...options,
          authority: "other-project",
        });
        try {
          await expect(otherScope.sendPeerMessage(peer)).rejects.toMatchObject({
            code: "not_found",
          });
          await expect(
            otherScope.inspectPeerMessage(peerKey),
          ).rejects.toMatchObject({ code: "not_found" });
        } finally {
          otherScope.close();
        }
        const recipientConversationId = recipient.childConversationId;
        const recipientTurn = recipient.turnId;
        if (!recipientTurn)
          throw new Error("The recipient has no assigned turn.");
        await expect
          .poll(() => owner.result(recipientConversationId, recipientTurn))
          .toMatchObject({ status: "completed" });
        const busyRecipient = await owner.send({
          conversationId: recipient.childConversationId,
          operationId: "busy-peer",
          text: "queue-demo",
        });
        expect(busyRecipient).toMatchObject({ status: "completed" });
        await signal("drop-followup-reply");
        const lostPeer = await service.sendPeerMessage(peer);
        expect(lostPeer).toMatchObject({ status: "uncertain" });
        const queuedPeer = await service.inspectPeerMessage(peerKey);
        expect(queuedPeer).toMatchObject({
          status: "accepted",
          queueState: "queued",
          recipientTurnId: null,
          queueId: expect.any(String),
        });
        await signal("restart");
        expect(
          await agentTool(recipient.assignmentId, "read_task_peer_messages"),
        ).toMatchObject({
          result: {
            messages: [
              {
                sender_task_id: sender.assignmentId,
                sender_attempt_id: sender.attemptId,
                carrier_message_id: published.result.carrier_message_id,
                text: "The report is ready to review in Carrier.",
              },
            ],
          },
        });
        await expect
          .poll(() => service.inspectPeerMessage(peerKey), { timeout: 6000 })
          .toMatchObject({
            status: "completed",
            recipientTurnId: expect.any(String),
          });
        const deliveredPeer = await service.sendPeerMessage(peer);
        expect(deliveredPeer).toMatchObject({
          status: "completed",
          queueId: queuedPeer.queueId,
          senderAssignmentId: sender.assignmentId,
          senderAttemptId: sender.attemptId,
          recipientAssignmentId: recipient.assignmentId,
          recipientAttemptId: recipient.attemptId,
          recipientConversationId: recipient.childConversationId,
        });
        expect(
          JSON.parse(
            execFileSync(process.execPath, [cli, "peer-message"], {
              env: { ...process.env, ...env },
              input: JSON.stringify(peerKey),
              encoding: "utf8",
              timeout: 5000,
            }),
          ),
        ).toEqual(deliveredPeer);
        expect(deliveredPeer.recipientTurnId).not.toBe(
          (busyRecipient.result as { result: { turn_id: string } }).result
            .turn_id,
        );
        await expect(
          service.sendPeerMessage({
            ...peer,
            text: "Changed body",
          }),
        ).rejects.toMatchObject({ code: "conflict" });
        await expect(
          service.sendPeerMessage({
            ...peer,
            operationId: "wrong-reply-direction",
            replyToOperationId: peer.operationId,
          }),
        ).rejects.toMatchObject({ code: "conflict" });
        const reversed = await service.sendPeerMessage({
          ...peer,
          operationId: "peer-reply",
          replyToOperationId: peer.operationId,
          senderAssignmentId: peer.recipientAssignmentId,
          senderAttemptId: peer.recipientAttemptId,
          recipientAssignmentId: peer.senderAssignmentId,
          recipientAttemptId: peer.senderAttemptId,
          text: "I will review the first draft.",
        });
        expect(reversed).toMatchObject({
          replyToOperationId: peer.operationId,
          recipientConversationId: sender.childConversationId,
        });
        await expect
          .poll(() =>
            service.inspectPeerMessage({
              groupId: peer.groupId,
              operationId: reversed.operationId,
            }),
          )
          .toMatchObject({
            status: "completed",
            recipientTurnId: expect.any(String),
          });
        const peerEvents = (await owner.events(
          recipient.childConversationId,
          0,
        )) as {
          events: Array<{
            kind: string;
            turn_id: string;
            payload?: { text?: string };
          }>;
        };
        expect(
          peerEvents.events.filter(
            ({ kind, payload }) =>
              kind === "message.input" && payload?.text?.includes(peer.text),
          ),
        ).toMatchObject([{ turn_id: deliveredPeer.recipientTurnId }]);
        await expect(
          service.result(peer.recipientAssignmentId),
        ).resolves.toMatchObject({
          result: collected.members[1]?.result,
        });

        const parent = await ConversationService.open(options);
        try {
          await expect(
            service.notifyParent(unreportedId),
          ).rejects.toMatchObject({ code: "report_not_ready" });
          const busy = await parent.send({
            conversationId: parentConversationId,
            operationId: "busy-parent",
            text: "queue-demo",
          });
          expect(busy).toMatchObject({
            status: "accepted",
            turnId: expect.any(String),
          });
          await signal("drop-followup-reply");
          const interrupted = await service.notifyParent(assignmentId);
          expect(interrupted).toMatchObject({
            status: "uncertain",
            parentConversationId,
            attemptId,
            carrierMessageId: accepted.result.carrierMessageId,
          });
          const queued = await service.parentNotification(assignmentId);
          expect(queued).toMatchObject({
            notificationId: interrupted.notificationId,
            status: "accepted",
            queueState: "queued",
            queueId: expect.any(String),
            parentTurnId: null,
          });
          await signal("restart");
          await expect
            .poll(() => service.parentNotification(assignmentId), {
              timeout: 6000,
            })
            .toMatchObject({
              status: "completed",
              parentTurnId: expect.any(String),
            });
          const delivered = await service.notifyParent(assignmentId);
          expect(delivered).toMatchObject({
            status: "completed",
            queueId: queued?.queueId,
          });
          expect(delivered.parentTurnId).not.toBe(busy.turnId);
          if (!delivered.parentTurnId)
            throw new Error("The parent turn receipt was unavailable.");
          await expect
            .poll(
              () =>
                parent.result(
                  parentConversationId,
                  delivered.parentTurnId ?? "",
                ),
              { timeout: 5000 },
            )
            .toMatchObject({ status: "completed" });
          expect(await service.result(assignmentId)).toEqual({
            ...accepted,
            result: { ...accepted.result, acknowledged: true },
          });

          const automatic = await service.assign({
            ...assignment,
            operationId: "automatic-notification",
            objective: "Produce a report for automatic notification.",
            notifyParent: true,
          });
          const automaticId = automatic.assignmentId;
          if (!automaticId)
            throw new Error(
              "The automatic notification assignment was unavailable.",
            );
          const watcher = spawn(
            process.execPath,
            [cli, "watch-parent-notifications"],
            {
              env: { ...process.env, ...env },
              stdio: ["ignore", "ignore", "inherit"],
            },
          );
          const watcherClosed = new Promise<number | null>(
            (resolve, reject) => {
              watcher.once("close", resolve);
              watcher.once("error", reject);
            },
          );
          try {
            await expect
              .poll(() => service.parentNotification(automaticId), {
                timeout: 7000,
              })
              .toMatchObject({
                status: "completed",
                parentConversationId,
                parentTurnId: expect.any(String),
              });
          } finally {
            watcher.kill("SIGTERM");
            const killWatcher = setTimeout(() => watcher.kill("SIGKILL"), 5000);
            try {
              expect(await watcherClosed).toBe(0);
            } finally {
              clearTimeout(killWatcher);
            }
          }
          const page = (await parent.events(parentConversationId)) as {
            events: Array<{ kind: string; payload?: { text?: string } }>;
          };
          const received = page.events.filter(
            ({ kind, payload }) =>
              kind === "message.input" &&
              payload?.text?.startsWith("Delegation report ready."),
          );
          expect(received).toHaveLength(2);
          expect(received.map(({ payload }) => payload?.text)).toEqual([
            expect.stringContaining(assignmentId),
            expect.stringContaining(automaticId),
          ]);

          const stopping = await service.assignGroup({
            operationId: "cancel-group",
            assignments: [
              { ...target, objective: "hold" },
              { ...target, objective: "hold" },
            ],
          });
          const [member, sibling] = stopping.members;
          if (
            !member?.assignmentId ||
            !member.attemptId ||
            !member.turnId ||
            !sibling?.assignmentId
          ) {
            throw new Error(
              "The cancellation fixture did not admit both assignments.",
            );
          }
          const cancellation = {
            operationId: "cancel-one-member",
            assignmentId: member.assignmentId,
            attemptId: member.attemptId,
          };
          const reassign = {
            ...target,
            ...cancellation,
            operationId: "replace-cancelled",
            objective: "no-report",
          };
          await expect(service.reassign(reassign)).rejects.toMatchObject({
            code: "assignment_not_settled",
          });
          await expect(
            service.reassign({ ...reassign, attemptId: "wrong-attempt" }),
          ).rejects.toMatchObject({
            code: "conflict",
          });
          await expect(
            service.cancelAssignment({
              ...cancellation,
              attemptId: "wrong-attempt",
            }),
          ).rejects.toMatchObject({ code: "conflict" });
          const foreign = await DelegationService.open({
            ...options,
            authority: "other-project",
          });
          try {
            await expect(
              foreign.cancelAssignment(cancellation),
            ).rejects.toMatchObject({ code: "not_found" });
            await expect(
              foreign.inspectCancellation(cancellation.operationId),
            ).rejects.toMatchObject({ code: "not_found" });
            await expect(foreign.reassign(reassign)).rejects.toMatchObject({
              code: "not_found",
            });
          } finally {
            foreign.close();
          }
          await signal("drop-reply");
          const lostCancellation = await service.cancelAssignment(cancellation);
          expect(lostCancellation).toMatchObject({
            status: "uncertain",
          });
          await signal("restart");
          await expect
            .poll(() => service.inspectCancellation(cancellation.operationId), {
              timeout: 6000,
            })
            .toMatchObject({
              status: "completed",
              assignmentStatus: "cancelled",
              cancellationRequested: true,
              executionOutcome: "cancelled",
              turnId: member.turnId,
            });
          const recoveredCancellation = await service.inspectCancellation(
            cancellation.operationId,
          );
          expect(await service.cancelAssignment(cancellation)).toEqual(
            recoveredCancellation,
          );
          expect(await service.inspect(sibling.assignmentId)).toMatchObject({
            status: "running",
          });

          const launchedBeforeReplacement = await signal(
            "drop-delegation-reply",
          );
          const intents = [
            reassign,
            { ...reassign, operationId: "competing-replacement" },
          ];
          const contenders = await Promise.allSettled(
            intents.map((intent) => service.reassign(intent)),
          );
          const winner = contenders.findIndex(
            (result) => result.status === "fulfilled",
          );
          const winningIntent = intents[winner];
          if (!winningIntent)
            throw new Error("No replacement admission won the race.");
          expect(contenders.map((result) => result.status).sort()).toEqual([
            "fulfilled",
            "rejected",
          ]);
          expect(
            contenders.find((result) => result.status === "rejected"),
          ).toMatchObject({
            reason: { code: "conflict" },
          });
          expect(contenders[winner]).toMatchObject({
            value: { status: "uncertain" },
          });
          expect(await signal("restart")).toBe(launchedBeforeReplacement + 1);
          const replacement = await service.reassign(winningIntent);
          expect(replacement).toMatchObject({
            status: "completed",
            previousAssignmentId: member.assignmentId,
            previousAttemptId: member.attemptId,
            parentConversationId: member.parentConversationId,
          });
          const replacementId = replacement.assignmentId;
          const replacementAttempt = replacement.attemptId;
          if (
            !replacementId ||
            !replacementAttempt ||
            !replacement.childConversationId ||
            !replacement.turnId
          )
            throw new Error(
              "The replacement did not bind its exact assignment and turn.",
            );
          expect(replacementId).not.toBe(member.assignmentId);
          expect(replacementAttempt).not.toBe(member.attemptId);
          expect(replacement.childConversationId).not.toBe(
            member.childConversationId,
          );
          expect(await service.reassign(winningIntent)).toEqual(replacement);
          await expect(
            service.reassign({ ...winningIntent, objective: "Changed work." }),
          ).rejects.toMatchObject({ code: "conflict" });
          expect(await service.lineage(member.assignmentId)).toMatchObject({
            previous: null,
            replacement: {
              assignmentId: replacementId,
              attemptId: replacementAttempt,
            },
          });
          expect(await service.lineage(replacementId)).toMatchObject({
            previous: {
              assignmentId: member.assignmentId,
              attemptId: member.attemptId,
            },
            replacement: null,
          });
          expect(
            await agentTool(member.assignmentId, "submit_task_result", {
              outcome: "completed",
              report: "Late report",
              operation_id: "late-cancelled-member",
            }),
          ).toMatchObject({ result: { status: "published" } });
          expect(await service.result(member.assignmentId)).toMatchObject({
            status: "cancelled",
            result: null,
          });
          expect(await service.result(replacementId)).toMatchObject({
            result: null,
          });
          expect(
            await service.events({ assignmentId: member.assignmentId }),
          ).toMatchObject({ events: [] });

          const report = await agentTool(replacementId, "submit_task_result", {
            outcome: "completed",
            report: "Replacement result",
            operation_id: "replacement-report",
          });
          expect(await service.result(replacementId)).toMatchObject({
            result: {
              report: "Replacement result",
              carrierMessageId: report.result.carrier_message_id,
            },
          });
          const newConversation = replacement.childConversationId;
          const newTurn = replacement.turnId;
          await expect
            .poll(() => owner.result(newConversation, newTurn))
            .toMatchObject({ status: "completed" });
          const thirdIntent = {
            ...target,
            assignmentId: replacementId,
            attemptId: replacementAttempt,
            operationId: "replacement-predispatch-recovery",
            objective: "Finish the linked work.",
          };
          const beforeDisconnect = await signal("disconnect-before-delegation");
          expect(await service.reassign(thirdIntent)).toMatchObject({
            status: "uncertain",
          });
          expect(await signal("launch-count")).toBe(beforeDisconnect);
          expect(
            await service.inspectOperation(thirdIntent.operationId),
          ).toMatchObject({ status: "uncertain" });
          expect(await service.reassign(thirdIntent)).toMatchObject({
            status: "completed",
            previousAssignmentId: replacementId,
            previousAttemptId: replacementAttempt,
          });
          expect(await signal("launch-count")).toBe(beforeDisconnect + 1);

          expect(
            await agentTool(sibling.assignmentId, "submit_task_result", {
              outcome: "completed",
              report: "The sibling reported before ending its turn",
              operation_id: "still-running",
            }),
          ).toMatchObject({ result: { status: "published" } });
          expect(await service.result(sibling.assignmentId)).toMatchObject({
            status: "completed",
          });
          if (!sibling.attemptId)
            throw new Error("The sibling attempt is missing.");
          await expect(
            service.reassign({
              ...target,
              assignmentId: sibling.assignmentId,
              attemptId: sibling.attemptId,
              operationId: "replace-still-running",
              objective: "Wait for the sibling to settle.",
            }),
          ).rejects.toMatchObject({ code: "assignment_not_settled" });

          expect(
            await service.cancelAssignment({
              operationId: "cancel-after-report",
              assignmentId,
              attemptId,
            }),
          ).toMatchObject({
            status: "completed",
            assignmentStatus: "completed",
            cancellationRequested: false,
            carrierMessageId: accepted.result.carrierMessageId,
          });
          const oldConversation = unreported.childConversationId;
          if (!oldConversation || !unreported.attemptId)
            throw new Error(
              "The completed unreported assignment has no conversation.",
            );
          const later = await owner.send({
            conversationId: oldConversation,
            operationId: "later-child-turn",
            text: "hold",
          });
          expect(later).toMatchObject({ status: "completed" });
          const laterTurnId = (later.result as { result: { turn_id: string } })
            .result.turn_id;
          expect(
            await service.cancelAssignment({
              operationId: "cancel-original-turn",
              assignmentId: unreportedId,
              attemptId: unreported.attemptId,
            }),
          ).toMatchObject({
            status: "completed",
            assignmentStatus: "cancelled",
            turnId: unreported.turnId,
            executionOutcome: "completed",
          });
          expect(await owner.inspect(oldConversation)).toMatchObject({
            active_turn: { turn_id: laterTurnId },
          });
          const cliCancellation = execFileSync(
            process.execPath,
            [cli, "cancellation"],
            {
              env: { ...process.env, ...env },
              input: JSON.stringify({ operationId: cancellation.operationId }),
              encoding: "utf8",
              timeout: 5000,
            },
          );
          expect(JSON.parse(cliCancellation)).toEqual(recoveredCancellation);

          const source = "original-owner-delegation";
          const direct = await owner.delegateConversation({
            ...target,
            cwd: workspace,
            operationId: source,
            objective: "hold",
          });
          expect(direct.status).toBe("completed");
          const directTask = direct.result as {
            task_id: string;
            attempt_id: string;
            execution_id: string;
            turn_id: string;
          };
          const adoption = {
            operationId: "adopt-live-assignment",
            sourceOperationId: source,
            assignmentId: directTask.task_id,
            attemptId: directTask.attempt_id,
          };
          await expect(
            service.inspect(adoption.assignmentId),
          ).rejects.toMatchObject({ code: "not_found" });
          await expect(
            service.adopt({ ...adoption, attemptId: "wrong-attempt" }),
          ).rejects.toMatchObject({ code: "not_found" });
          await expect(
            service.adopt({ ...adoption, sourceOperationId: "wrong-origin" }),
          ).rejects.toMatchObject({ code: "not_found" });
          const narrowWorkspace = await mkdtemp(
            join(workspace, "adoption-workspace-"),
          );
          const narrow = await DelegationService.open({
            ...options,
            workspace: narrowWorkspace,
          });
          try {
            await expect(narrow.adopt(adoption)).rejects.toMatchObject({
              code: "workspace_scope",
            });
          } finally {
            narrow.close();
          }
          const launches = await signal("launch-count");
          const bound = await service.adopt(adoption);
          expect(bound).toMatchObject({
            status: "completed",
            assignmentId: directTask.task_id,
            attemptId: directTask.attempt_id,
            childConversationId: directTask.execution_id,
            turnId: directTask.turn_id,
            parentConversationId: null,
          });
          expect(await service.adopt(adoption)).toEqual(bound);
          expect(await service.inspect(adoption.assignmentId)).toMatchObject({
            status: "running",
          });
          const anotherAuthority = await DelegationService.open({
            ...options,
            authority: "another-adoption-scope",
          });
          try {
            await expect(
              anotherAuthority.adopt(adoption),
            ).rejects.toMatchObject({ code: "conflict" });
            await expect(
              anotherAuthority.result(adoption.assignmentId),
            ).rejects.toMatchObject({ code: "not_found" });
          } finally {
            anotherAuthority.close();
          }
          expect(await signal("launch-count")).toBe(launches);

          const retainedSource = "owner-delegation-before-cutover";
          const retained = await owner.delegateConversation({
            ...target,
            cwd: workspace,
            operationId: retainedSource,
            objective: "no-report",
          });
          expect(retained.status).toBe("completed");
          const retainedTask = retained.result as typeof directTask;
          await signal("pause-acknowledgments");
          const publishedBeforeAdoption = await agentTool(
            retainedTask.task_id,
            "submit_task_result",
            {
              outcome: "completed",
              report: "Accepted before adoption",
              operation_id: "old-report",
            },
          );
          const messageId = publishedBeforeAdoption.result.carrier_message_id;
          await expect
            .poll(() => owner.inspectDelegation(retainedTask.task_id))
            .toMatchObject({
              status: "completed",
              result: { report: "Accepted before adoption" },
              carrier_receipt: { message_id: messageId, acknowledged: false },
            });
          const countBeforeAdoption = await signal("restart");
          const historical = JSON.parse(
            execFileSync(process.execPath, [cli, "adopt"], {
              env: { ...process.env, ...env },
              encoding: "utf8",
              timeout: 5000,
              input: JSON.stringify({
                operationId: "adopt-reported-assignment",
                sourceOperationId: retainedSource,
                assignmentId: retainedTask.task_id,
                attemptId: retainedTask.attempt_id,
              }),
            }),
          );
          expect(historical).toMatchObject({
            status: "completed",
            assignmentId: retainedTask.task_id,
            attemptId: retainedTask.attempt_id,
            childConversationId: retainedTask.execution_id,
            turnId: retainedTask.turn_id,
          });
          expect(await service.result(retainedTask.task_id)).toMatchObject({
            result: {
              report: "Accepted before adoption",
              carrierMessageId: messageId,
              acknowledged: false,
            },
          });
          expect(await signal("resume-acknowledgments")).toBe(
            countBeforeAdoption,
          );
          expect(await signal("restart")).toBe(countBeforeAdoption);
          await expect
            .poll(() => service.result(retainedTask.task_id))
            .toMatchObject({
              result: {
                report: "Accepted before adoption",
                carrierMessageId: messageId,
                acknowledged: true,
              },
            });
          expect(
            await service.events({ assignmentId: retainedTask.task_id }),
          ).toMatchObject({
            events: [
              {
                attemptId: retainedTask.attempt_id,
                carrierMessageId: messageId,
              },
            ],
          });
          expect(
            await service.inspectOperation(historical.operationId),
          ).toEqual(historical);
        } finally {
          parent.close();
        }
      } finally {
        service.close();
      }

      const client = new Client({
        name: "delegation-fixture",
        version: "1.0.0",
      });
      try {
        const entry = fileURLToPath(
          new URL("../packages/mcps/dist/index.js", import.meta.url),
        );
        await client.connect(
          new StdioClientTransport({
            command: process.execPath,
            args: [entry],
            env,
          }),
        );
        expect(
          (await client.listTools()).tools.map(({ name }) => name),
        ).toEqual(
          expect.arrayContaining([
            "delegate_conversation_task",
            "send_delegation_peer_message",
            "inspect_delegation_peer_message",
            "cancel_delegated_task",
            "inspect_delegation_cancellation",
            "reassign_delegated_task",
            "get_delegation_lineage",
          ]),
        );
        expect(
          await client.callTool({
            name: "inspect_delegation_cancellation",
            arguments: { operationId: "cancel-one-member" },
          }),
        ).toMatchObject({
          structuredContent: {
            status: "completed",
            assignmentStatus: "cancelled",
          },
        });
        expect(
          await client.callTool({
            name: "inspect_delegation_peer_message",
            arguments: {
              groupId: "parallel-reports",
              operationId: "peer-handoff",
            },
          }),
        ).toMatchObject({
          structuredContent: {
            status: "completed",
            recipientTurnId: expect.any(String),
          },
        });
        expect(
          await client.callTool({
            name: "get_delegated_task_result",
            arguments: { assignmentId },
          }),
        ).toMatchObject({
          structuredContent: {
            assignmentId,
            attemptId,
            result: { acknowledged: true },
          },
        });
        expect(
          await client.callTool({
            name: "inspect_parent_notification",
            arguments: { assignmentId },
          }),
        ).toMatchObject({
          structuredContent: {
            assignmentId,
            parentConversationId,
            status: "completed",
            parentTurnId: expect.any(String),
          },
        });
        expect(
          await client.callTool({
            name: "collect_delegation_group",
            arguments: { groupId: "parallel-reports", offset: 2 },
          }),
        ).toMatchObject({
          structuredContent: {
            groupId: "parallel-reports",
            nextOffset: null,
            members: [{ result: null, admission: { status: "failed" } }],
          },
        });
      } finally {
        await client.close();
      }
    } finally {
      child.stdin.end();
      const kill = setTimeout(() => child.kill("SIGTERM"), 5000);
      try {
        expect(await closed).toBe(0);
      } finally {
        clearTimeout(kill);
        await rm(stateDirectory, { recursive: true, force: true });
      }
    }
  },
  40000,
);
