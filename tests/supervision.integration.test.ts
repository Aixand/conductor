import { execFileSync, fork, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import {
  type ConversationOperation,
  ConversationService,
} from "../packages/orchestration/conversation/dist/index.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import {
  type EvaluationActor,
  SupervisionError,
  SupervisionService,
} from "../packages/orchestration/supervision/dist/index.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const skipManager = !python || !suite || process.platform === "win32";

async function withManager(
  run: (fixture: {
    descriptor: string;
    workspace: string;
    state: string;
    command: (name: string) => Promise<number>;
  }) => Promise<void>,
) {
  if (!python || !suite) throw new Error("Configure the Suite fixture");
  const state = await mkdtemp(join(tmpdir(), "supervision-owner-"));
  const fixture = fileURLToPath(
    new URL("./fixtures/manager-host.py", import.meta.url),
  );
  const child = spawn(python, ["-B", fixture, suite]);
  const exited = once(child, "exit");
  child.stderr.resume();
  const lines = createInterface({ input: child.stdout })[
    Symbol.asyncIterator
  ]();
  async function next() {
    const line = await lines.next();
    if (line.done)
      throw new Error("The Manager fixture stopped before responding");
    return JSON.parse(line.value);
  }
  async function command(name: string) {
    child.stdin.write(`${name}\n`);
    const reply = await next();
    expect(reply.command).toBe(name);
    return reply.launches;
  }
  try {
    const { descriptor, workspace } = await next();
    await run({ descriptor, workspace, state, command });
  } finally {
    child.stdin.end();
    await exited;
    await rm(state, { recursive: true, force: true });
  }
}

it.skipIf(skipManager)(
  "reopens the monitor and Manager host against the same accepted supervisor turn",
  () =>
    withManager(async ({ descriptor, workspace, state, command }) => {
      let close: (() => void) | undefined;
      function closeServices() {
        const current = close;
        close = undefined;
        current?.();
      }
      try {
        const { scope } = await openWorkspaceScope(workspace);
        let withheld = "";
        const reopen = async () => {
          const conversations = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor, 5_000),
            workspace,
            stateDirectory: state,
          });
          const supervision = new SupervisionService({
            directory: state,
            scope: `supervision:${hash(scope)}`,
            conversations: {
              inspect: conversations.inspect.bind(conversations),
              inspectOperation:
                conversations.inspectOperation.bind(conversations),
              history: conversations.history.bind(conversations),
              start: conversations.start.bind(conversations),
              send: conversations.send.bind(conversations),
              control: conversations.control.bind(conversations),
              result: (conversationId, turnId) => {
                if (conversationId === withheld)
                  throw new SupervisionError(
                    "not_found",
                    "The fixture has not released this result yet.",
                  );
                return conversations.result(conversationId, turnId);
              },
            },
          });
          close = () => {
            supervision.close();
            conversations.close();
          };
          return { conversations, supervision };
        };
        let { conversations, supervision } = await reopen();
        const launch = {
          provider: "codex",
          environmentId: "fixture-env",
          cwd: ".",
        } as const;
        const target = (
          await conversations.start({ ...launch, operationId: "target" })
        ).conversationId;
        const supervisor = (
          await conversations.start({ ...launch, operationId: "supervisor" })
        ).conversationId;
        if (!target || !supervisor)
          throw new Error(
            "The fixture should provide both exact conversations",
          );
        withheld = supervisor;
        const { turnId: observed } = await conversations.send({
          operationId: "observed",
          conversationId: target,
          text: "Observed report",
        });
        if (!observed)
          throw new Error(
            "The fixture should provide the accepted target turn",
          );
        await expect
          .poll(() => conversations.result(target, observed))
          .toMatchObject({ final_text: "Observed report" });
        const { monitor } = await supervision.create({
          key: "monitor",
          mandate: {
            title: "Review accepted output",
            instruction: "Check the evidence",
            supervisor: { conversationId: supervisor },
            watches: [
              {
                kind: "conversation_turn",
                conversationId: target,
                turnId: observed,
              },
            ],
          },
        });
        await command("drop-send-reply");
        await supervision.tick();
        const sending = supervision.inspect(monitor.id).evaluation;
        expect(sending).toMatchObject({ phase: "sending", turnId: null });
        closeServices();
        expect(await command("restart")).toBe(2);
        ({ conversations, supervision } = await reopen());
        await supervision.tick();
        const recovered = supervision.inspect(monitor.id).evaluation;
        expect(recovered).toMatchObject({
          id: sending?.id,
          phase: "active",
          conversationId: supervisor,
        });
        if (!recovered?.turnId)
          throw new Error(
            "The retained owner operation should resolve to the original turn",
          );
        const evidenceId = supervision
          .activity(monitor.id)
          .items.find((event) => event.kind === "observed")?.data.evidenceId;
        if (typeof evidenceId !== "string")
          throw new Error("The original observation should remain available");
        supervision.checkpoint(
          {
            monitorId: monitor.id,
            evaluationId: recovered.id,
            conversationId: supervisor,
            turnId: recovered.turnId,
          },
          {
            state: "completed",
            progress: "Verified the original observed report",
            memory: "done",
            evidence: [evidenceId],
          },
        );
        await supervision.tick();
        expect(supervision.inspect(monitor.id).monitor.state).toBe("running");
        withheld = "";
        const exact = recovered.turnId;
        await expect
          .poll(() => conversations.result(supervisor, exact))
          .toMatchObject({ turn_id: exact, status: "completed" });
        await supervision.tick();
        expect(supervision.inspect(monitor.id).monitor).toMatchObject({
          state: "completed",
          evaluations: 1,
        });
        expect(supervision.evidence(monitor.id, evidenceId).data).toMatchObject(
          {
            turn_id: observed,
          },
        );
        const { monitor: recurring } = await supervision.create({
          key: "follow-conversation",
          mandate: {
            title: "Follow new results",
            instruction: "Review each new result",
            supervisor: { conversationId: supervisor },
            watches: [{ kind: "conversation_history", conversationId: target }],
          },
        });
        await supervision.tick();
        expect(supervision.inspect(recurring.id).evaluation).toBeNull();
        const newReport = await conversations.send({
          operationId: "later-report",
          conversationId: target,
          text: "Another observed report",
        });
        if (!newReport.turnId) throw new Error("Expected a new accepted turn");
        const newTurn = newReport.turnId;
        await expect
          .poll(() => conversations.result(target, newTurn))
          .toMatchObject({ final_text: "Another observed report" });
        closeServices();
        ({ conversations, supervision } = await reopen());
        await supervision.tick();
        const newEvidence = supervision
          .activity(recurring.id)
          .items.filter((event) => event.kind === "observed");
        expect(newEvidence).toHaveLength(1);
        expect(
          supervision.evidence(
            recurring.id,
            String(newEvidence[0]?.data.evidenceId),
          ).data,
        ).toMatchObject({
          turnId: newTurn,
          result: { final_text: "Another observed report" },
        });
        await supervision.tick();
        expect(
          supervision
            .activity(recurring.id)
            .items.filter((event) => event.kind === "observed"),
        ).toHaveLength(1);
        const question = await conversations.send({
          operationId: "target-question",
          conversationId: target,
          text: "question",
        });
        if (!question.turnId) throw new Error("Expected an active target turn");
        await expect
          .poll(() => conversations.inspect(target))
          .toMatchObject({
            requests: [expect.objectContaining({ turn_id: question.turnId })],
          });
        await supervision.tick();
        const attention = supervision
          .activity(recurring.id)
          .items.find(
            ({ kind, data }) =>
              kind === "observed" && data.status === "needs_input",
          );
        expect(attention).toBeDefined();
        expect(
          supervision.evidence(recurring.id, String(attention?.data.evidenceId))
            .data,
        ).toMatchObject({
          conversationId: target,
          turnId: question.turnId,
          requestId: expect.any(String),
        });
        await conversations.control({
          action: "interrupt",
          operationId: "stop-target-question",
          conversationId: target,
          turnId: question.turnId,
        });
        expect(await command("launch-count")).toBe(2);
        const cli = fileURLToPath(
          new URL(
            "../packages/orchestration/supervision/dist/cli.js",
            import.meta.url,
          ),
        );
        const inspected = execFileSync(process.execPath, [cli, "inspect"], {
          input: JSON.stringify({ monitorId: monitor.id }),
          encoding: "utf8",
          timeout: 5_000,
          env: {
            ...process.env,
            CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
            CONDUCTOR_STATE_DIR: state,
            CONDUCTOR_WORKSPACE: workspace,
          },
        });
        expect(JSON.parse(inspected)).toMatchObject({
          monitor: { id: monitor.id, state: "completed", evaluations: 1 },
        });
      } finally {
        closeServices();
      }
    }),
  55_000,
);

const crashFixture = fileURLToPath(
  new URL("./fixtures/supervision-crash.mjs", import.meta.url),
);
type CrashInput = {
  descriptor: string;
  workspace: string;
  directory: string;
  scope: string;
  monitorId: string;
  supervisor: string;
} & (
  | { stage: "wakeup"; probeTurn: string }
  | { stage: "turn" }
  | {
      stage: "action";
      actor: EvaluationActor;
      followUp: { key: string; conversationId: string; text: string };
    }
);
type CrashSnapshot = {
  evaluation: { id: string; phase: string; turnId: string | null } | null;
  evaluations: number;
  evidence: string[];
  actionId?: string;
  receipt: ConversationOperation | null;
};

async function crashAt(input: CrashInput): Promise<CrashSnapshot> {
  const child = fork(crashFixture, [], { execArgv: [] });
  const exited = once(child, "exit");
  try {
    const waiting = once(child, "message", {
      signal: AbortSignal.timeout(15_000),
    });
    child.send(input);
    const snapshot = await Promise.race([
      waiting.then(([message]) => message as CrashSnapshot),
      exited.then(([code, signal]) => {
        throw new Error(
          `Conductor exited before the crash point (${code ?? signal})`,
        );
      }),
    ]);
    child.kill("SIGKILL");
    expect(await exited).toEqual([null, "SIGKILL"]);
    return snapshot;
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await exited;
    }
  }
}

it.skipIf(skipManager).each(["wakeup", "turn", "action"] as const)(
  "recovers from a Conductor process kill after a durable %s",
  (stage) =>
    withManager(async ({ descriptor, workspace, state }) => {
      const { scope: workspaceScope } = await openWorkspaceScope(workspace);
      const scope = `supervision:${hash(workspaceScope)}`;
      const connect = async () =>
        ConversationService.open({
          owner: await ManagerHost.connect(descriptor, 5_000),
          workspace,
          stateDirectory: state,
        });
      let conversations = await connect();
      const launch = {
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
      } as const;
      let supervisor: string | null = null;
      let holdSupervisor = true;
      let recovering = false;
      let resumedSends = 0;
      let probeTurn: string | null = null;
      const open = (owner: ConversationService) =>
        new SupervisionService({
          directory: state,
          scope,
          conversations: {
            inspect: owner.inspect.bind(owner),
            inspectOperation: owner.inspectOperation.bind(owner),
            start: owner.start.bind(owner),
            control: owner.control.bind(owner),
            result(conversationId, turnId) {
              if (holdSupervisor && conversationId === supervisor)
                throw new SupervisionError(
                  "not_found",
                  "The fixture turn is still running",
                );
              return owner.result(conversationId, turnId);
            },
            send(request) {
              if (recovering) resumedSends++;
              if (recovering && stage !== "wakeup")
                throw new Error(
                  "Recovery must obtain the accepted receipt without sending again",
                );
              return owner.send(request);
            },
          },
        });
      let service = open(conversations);
      try {
        const target = (
          await conversations.start({ ...launch, operationId: "target" })
        ).conversationId;
        supervisor = (
          await conversations.start({ ...launch, operationId: "supervisor" })
        ).conversationId;
        if (!target || !supervisor)
          throw new Error("Expected exact conversations");
        const observed = (
          await conversations.send({
            operationId: "report",
            conversationId: target,
            text: "Accepted report",
          })
        ).turnId;
        if (!observed) throw new Error("Expected the accepted report turn");
        await expect
          .poll(() => conversations.result(target, observed))
          .toMatchObject({ final_text: "Accepted report" });

        if (stage === "wakeup") {
          // A second watch stops the scan between the first commit and evaluation admission.
          probeTurn = (
            await conversations.send({
              operationId: "pending",
              conversationId: target,
              text: "question",
            })
          ).turnId;
          if (!probeTurn) throw new Error("Expected the pending target turn");
          await expect
            .poll(() => conversations.inspect(target))
            .toMatchObject({
              requests: [expect.objectContaining({ turn_id: probeTurn })],
            });
        }
        const watch = (turnId: string) =>
          ({
            kind: "conversation_turn",
            conversationId: target,
            turnId,
          }) as const;
        const { monitor } = await service.create({
          key: "monitor",
          mandate: {
            title: "Review an accepted report",
            instruction: "Check the evidence",
            supervisor: { conversationId: supervisor },
            watches: probeTurn
              ? [watch(observed), watch(probeTurn)]
              : [watch(observed)],
            followUpTargets: [target],
          },
        });
        const context = {
          descriptor,
          workspace,
          directory: state,
          scope,
          monitorId: monitor.id,
          supervisor,
        };
        const followUp = {
          key: "follow-up",
          conversationId: target,
          text: "Confirm the report",
        };
        let trigger: CrashInput;
        switch (stage) {
          case "wakeup":
            if (!probeTurn)
              throw new Error("The wakeup barrier needs a second watch");
            trigger = { ...context, stage, probeTurn };
            break;
          case "turn":
            trigger = { ...context, stage };
            break;
          case "action": {
            await service.tick();
            const evaluation = service.inspect(monitor.id).evaluation;
            if (!evaluation?.turnId)
              throw new Error("Expected an active evaluation");
            trigger = {
              ...context,
              stage,
              followUp,
              actor: {
                monitorId: monitor.id,
                evaluationId: evaluation.id,
                conversationId: supervisor,
                turnId: evaluation.turnId,
              },
            };
            break;
          }
        }
        service.close();
        conversations.close();
        const before = await crashAt(trigger);
        expect(before.evidence).toHaveLength(1);
        const [initialEvidence] = before.evidence;
        if (!initialEvidence)
          throw new Error("Expected the committed wakeup evidence");
        recovering = true;
        conversations = await connect();
        service = open(conversations);
        const saved = service.inspect(monitor.id).evaluation;
        if (before.evaluation) expect(saved).toMatchObject(before.evaluation);
        else expect(saved).toBeNull();
        expect(service.inspect(monitor.id).monitor.evaluations).toBe(
          stage === "wakeup" ? 0 : 1,
        );
        expect(before.evaluations).toBe(stage === "wakeup" ? 0 : 1);
        expect(
          service.evidence(monitor.id, initialEvidence).data,
        ).toMatchObject({ turn_id: observed, final_text: "Accepted report" });
        if (stage === "action") {
          if (!before.actionId)
            throw new Error("Expected the pinned action identity");
          expect(
            service.action(monitor.id, before.actionId).receipt,
          ).toBeNull();
        }

        await service.tick();
        const recovered = service.inspect(monitor.id).evaluation;
        if (!recovered?.turnId)
          throw new Error("Expected the recovered supervisor turn");
        const actor = {
          monitorId: monitor.id,
          evaluationId: recovered.id,
          conversationId: supervisor,
          turnId: recovered.turnId,
        };
        if (before.evaluation) expect(recovered.id).toBe(before.evaluation.id);
        if (stage === "turn") {
          expect(before.evaluation).toMatchObject({
            phase: "sending",
            turnId: null,
          });
          expect(actor.turnId).toBe(before.receipt?.turnId);
        }
        if (stage === "action" && before.actionId) {
          expect(before.evaluation).toMatchObject({
            phase: "active",
            turnId: actor.turnId,
          });
          expect(service.action(monitor.id, before.actionId).receipt).toEqual(
            before.receipt,
          );
          const action = await service.followUp(actor, followUp);
          expect(action.id).toBe(before.actionId);
          expect(action.receipt).toEqual(before.receipt);
          const followed = before.receipt?.turnId;
          if (!followed)
            throw new Error("Expected the retained follow-up turn");
          await expect
            .poll(() => conversations.result(target, followed))
            .toMatchObject({ final_text: "Confirm the report" });
        }
        await service.watch(actor, [watch(observed), watch(observed)]);
        await service.tick();
        await service.tick();
        const evidence = service
          .activity(monitor.id)
          .items.filter(({ kind }) => kind === "observed")
          .map(({ data }) => String(data.evidenceId));
        expect(evidence).toHaveLength(stage === "action" ? 2 : 1);
        expect(evidence[0]).toBe(initialEvidence);
        if (probeTurn) {
          const probe = service
            .inspect(monitor.id)
            .watches.find(
              ({ target }) =>
                target.kind === "conversation_turn" &&
                target.turnId === probeTurn,
            );
          if (!probe?.active)
            throw new Error("Expected the unconsumed probe watch");
          service.unwatch(actor, [probe.id]);
        }
        const checkpointState = stage === "action" ? "waiting" : "completed";
        service.checkpoint(actor, {
          state: checkpointState,
          progress: "Evidence reviewed",
          memory: "",
          evidence,
        });
        holdSupervisor = false;
        await expect
          .poll(() => conversations.result(actor.conversationId, actor.turnId))
          .toMatchObject({ turn_id: actor.turnId, status: "completed" });
        await service.tick();
        expect(service.inspect(monitor.id).monitor).toMatchObject({
          state: checkpointState,
          progress: "Evidence reviewed",
          evaluations: 1,
        });
        expect(
          service.evaluation(monitor.id, actor.evaluationId),
        ).toMatchObject({
          phase: "settled",
          outcome: "completed",
          turnId: actor.turnId,
          checkpoint: { state: checkpointState, evidence },
        });
        expect(resumedSends).toBe(stage === "wakeup" ? 1 : 0);
      } finally {
        service.close();
        conversations.close();
      }
    }),
  55_000,
);
