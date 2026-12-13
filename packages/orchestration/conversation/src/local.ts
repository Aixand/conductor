import { delimiter } from "node:path";
import { ConnectConversationOwner, connectRelay } from "@conductor/connect";
import { ManagerHost, suiteRelayDescriptor } from "@conductor/manager-suite";
import { ConversationError, ConversationService } from "./index.js";

function setting(name: string) {
  const value = process.env[name];
  if (!value) throw new ConversationError("configuration", `Set ${name}.`);
  return value;
}

export async function openLocalConversationService() {
  const relay = process.env.CONDUCTOR_CONNECT_FD;
  const owner = relay
    ? new ConnectConversationOwner(
        JSON.parse(setting("CONDUCTOR_CONNECT_ROUTE")),
        connectRelay(suiteRelayDescriptor.parse(relay)),
      )
    : await ManagerHost.connect(setting("CONDUCTOR_MANAGER_DESCRIPTOR"));
  return ConversationService.open({
    owner,
    workspace: setting("CONDUCTOR_WORKSPACE"),
    stateDirectory: setting("CONDUCTOR_STATE_DIR"),
    authority: process.env.CONDUCTOR_AUTHORITY,
    resourceRoots:
      process.env.CONDUCTOR_RESOURCE_ROOTS?.split(delimiter).filter(Boolean),
  });
}
