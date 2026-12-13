import { once } from "node:events";
import { ManagerHost } from "../../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../../packages/orchestration/conversation/dist/index.js";
import {
  SupervisionError,
  SupervisionService,
} from "../../packages/orchestration/supervision/dist/index.js";

const [input] = await once(process, "message");
const { descriptor, workspace, directory, scope, monitorId, supervisor } =
  input;
const conversations = await ConversationService.open({
  owner: await ManagerHost.connect(descriptor, 5_000),
  workspace,
  stateDirectory: directory,
});

async function suspend(receipt) {
  const { monitor, evaluation } = service.inspect(monitorId);
  const events = service.activity(monitorId).items;
  const evidence = events
    .filter(({ kind }) => kind === "observed")
    .map(({ data }) => data.evidenceId);
  process.channel.ref();
  process.send({
    evaluation: evaluation && {
      id: evaluation.id,
      phase: evaluation.phase,
      turnId: evaluation.turnId,
    },
    evaluations: monitor.evaluations,
    evidence,
    actionId: events.find(({ kind }) => kind === "action_recorded")?.data
      .actionId,
    receipt,
  });
  await once(process, "disconnect");
  throw new Error("The crash fixture disconnected before being killed");
}

const service = new SupervisionService({
  directory,
  scope,
  conversations: {
    inspect: conversations.inspect.bind(conversations),
    inspectOperation: conversations.inspectOperation.bind(conversations),
    start: conversations.start.bind(conversations),
    control: conversations.control.bind(conversations),
    async result(conversationId, turnId) {
      if (input.stage === "wakeup" && turnId === input.probeTurn)
        await suspend(null);
      if (conversationId === supervisor)
        throw new SupervisionError("not_found", "Supervisor is still running");
      return conversations.result(conversationId, turnId);
    },
    async send(request) {
      if (input.stage === "wakeup")
        throw new Error("The evaluation should not dispatch before the crash");
      const receipt = await conversations.send(request);
      if (
        !receipt.turnId ||
        !["accepted", "completed"].includes(receipt.status)
      )
        throw new Error("Expected the exact accepted Manager turn");
      await suspend(receipt);
      return receipt;
    },
  },
});

try {
  if (input.stage === "action")
    await service.followUp(input.actor, input.followUp);
  else await service.tick();
  throw new Error("Supervision finished without reaching the crash point");
} finally {
  service.close();
  conversations.close();
}
